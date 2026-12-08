package io.kestra.plugin.grpc;

import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Consume a server-streaming gRPC method",
    description = """
        Sends one request message and collects up to `maxMessages` response messages, then cancels the stream. \
        Messages are returned inline (`fetchType: FETCH`) or written to internal storage (`fetchType: STORE`). \
        A stream may never end on its own, so setting `options.deadline` is recommended. \
        Reaching the deadline after at least one message ends the stream normally: the messages received so far are returned with `statusCode` set to `DEADLINE_EXCEEDED`. A deadline with no message received is a failure handled by `failOnError`. \
        The task-level `timeout` also applies."""
)
@Plugin(
    examples = {
        @Example(
            title = "Collect the first 10 messages of a server stream.",
            full = true,
            code = """
                id: grpc_watch
                namespace: company.team

                tasks:
                  - id: watch
                    type: io.kestra.plugin.grpc.ServerStreaming
                    host: grpc.example.com
                    service: grpc.health.v1.Health
                    method: Watch
                    maxMessages: 10
                    options:
                      deadline: PT30S
                    message:
                      service: my.package.MyService
                """
        ),
        @Example(
            title = "Store a large stream in internal storage and read it from a later task.",
            full = true,
            code = """
                id: grpc_stream_to_storage
                namespace: company.team

                tasks:
                  - id: stream
                    type: io.kestra.plugin.grpc.ServerStreaming
                    host: localhost
                    port: 50051
                    plaintext: true
                    service: my.package.EventService
                    method: Subscribe
                    fetchType: STORE
                    maxMessages: 100000
                    headers:
                      authorization: "Bearer {{ secret('GRPC_TOKEN') }}"
                    options:
                      deadline: PT5M

                  - id: log_uri
                    type: io.kestra.plugin.core.log.Log
                    message: "Stored {{ outputs.stream.count }} messages in {{ outputs.stream.uri }}"
                """
        )
    }
)
public class ServerStreaming extends AbstractGrpc implements RunnableTask<ServerStreaming.Output> {
    static final int MAX_MESSAGES_LIMIT = 10_000_000;
    // FETCH keeps every message in memory, so it gets a much lower cap than STORE.
    static final int MAX_FETCH_MESSAGES_LIMIT = 10_000;

    @Schema(
        title = "Maximum number of messages",
        description = """
            Stop and cancel the stream once this many messages were received. \
            The stream also ends when the server completes it. Between 1 and 10000000 with `fetchType: STORE`, \
            and at most 10000 with `fetchType: FETCH` because messages are held in memory. Defaults to `100`."""
    )
    @Builder.Default
    @PluginProperty(group = "reliability")
    private Property<Integer> maxMessages = Property.ofValue(100);

    @Schema(
        title = "Output mode",
        description = """
            `FETCH` returns the messages in the `messages` output. \
            `STORE` writes the messages to an internal storage file returned in `uri`, one record per message in Kestra Ion format, \
            which is the right choice for large streams. \
            Only `FETCH` and `STORE` are supported, other `FetchType` values fail the task. Defaults to `FETCH`."""
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<FetchType> fetchType = Property.ofValue(FetchType.FETCH);

    @Override
    public void kill() {
        cancelActiveCall();
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rFetchType = runContext.render(fetchType).as(FetchType.class).orElse(FetchType.FETCH);
        if (rFetchType != FetchType.FETCH && rFetchType != FetchType.STORE) {
            throw new IllegalArgumentException("'fetchType' must be FETCH or STORE, got " + rFetchType);
        }
        var rMaxMessages = runContext.render(maxMessages).as(Integer.class).orElse(100);
        // Bean validation can't check a Property<Integer>, so the bound is enforced after rendering.
        if (rMaxMessages < 1 || rMaxMessages > MAX_MESSAGES_LIMIT) {
            throw new IllegalArgumentException("'maxMessages' must be between 1 and " + MAX_MESSAGES_LIMIT + ", got " + rMaxMessages);
        }

        if (rFetchType == FetchType.FETCH && rMaxMessages > MAX_FETCH_MESSAGES_LIMIT) {
            throw new IllegalArgumentException("'maxMessages' is limited to " + MAX_FETCH_MESSAGES_LIMIT
                + " with 'fetchType: FETCH' because messages are kept in memory, got " + rMaxMessages + ". Use 'fetchType: STORE' for larger streams");
        }

        var channel = openChannel(runContext);
        try {
            var call = prepare(runContext, channel, MethodDescriptor.MethodType.SERVER_STREAMING);
            var messages = new ArrayList<Map<String, Object>>();
            var file = rFetchType == FetchType.STORE ? runContext.workingDir().createTempFile(".ion").toFile() : null;
            var count = 0;
            var status = Status.OK;

            try (var out = file == null ? null : new BufferedOutputStream(new FileOutputStream(file))) {
                var stream = ClientCalls.blockingServerStreamingCall(call.channel(), call.method(), call.callOptions(), call.request());
                while (count < rMaxMessages && stream.hasNext()) {
                    var message = toMap(call, stream.next());
                    if (out == null) {
                        messages.add(message);
                    } else {
                        FileSerde.write(out, message);
                    }
                    count++;
                }
                if (count >= rMaxMessages) {
                    channel.shutdownNow();
                }
            } catch (StatusRuntimeException e) {
                // The deadline is the intended way to bound an open stream, so what was received is kept.
                // With no message at all it is a plain failure, left to failOnError.
                if (e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED && count > 0) {
                    status = e.getStatus();
                    runContext.logger().info("Stream {} reached its deadline after {} message(s)", call.uri(), count);
                } else {
                    status = handleFailure(runContext, call, e);
                }
            } catch (Exception e) {
                // Stop the open call so closeChannel does not wait on it.
                channel.shutdownNow();
                throw e;
            }

            var uri = file == null ? null : runContext.storage().putFile(file);
            runContext.logger().info("Received {} message(s) from {}", count, call.uri());

            return Output.builder()
                .messages(file == null ? messages : null)
                .uri(uri)
                .count(count)
                .statusCode(status.getCode().name())
                .trailers(trailersOf(call))
                .build();
        } finally {
            closeChannel(channel);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Received messages",
            description = "Messages as maps using the proto JSON mapping. Only set when `fetchType` is `FETCH`."
        )
        private final List<Map<String, Object>> messages;

        @Schema(
            title = "Stored messages file",
            description = "Internal storage URI of the file holding one message per line. Only set when `fetchType` is `STORE`."
        )
        private final URI uri;

        @Schema(
            title = "Message count",
            description = "Number of messages received before the stream ended or was cancelled."
        )
        private final Integer count;

        @Schema(
            title = "Status code name",
            description = "gRPC status code name at the end of the stream: `OK`, or `DEADLINE_EXCEEDED` when the deadline ended a stream that had already received messages. Other statuses fail the task unless `failOnError` is `false`."
        )
        private final String statusCode;

        @Schema(
            title = "Trailers",
            description = "Trailing metadata sent by the server when the stream ended. Empty when the stream was cancelled early."
        )
        private final Map<String, String> trailers;
    }
}
