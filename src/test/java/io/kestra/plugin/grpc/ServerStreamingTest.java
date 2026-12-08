package io.kestra.plugin.grpc;

import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.health.v1.HealthProto;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.models.validations.ModelValidator;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.grpc.model.GrpcOptions;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ServerStreamingTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private ModelValidator modelValidator;

    // Guards against bean validation annotations on Property fields, which fail flow save with HV000030.
    @Test
    void validatesWithPropertyFields() {
        var task = ServerStreaming.builder()
            .id(IdUtils.create())
            .type(ServerStreaming.class.getName())
            .host(Property.ofValue("localhost"))
            .service(Property.ofValue("grpc.health.v1.Health"))
            .method(Property.ofValue("Watch"))
            .maxMessages(Property.ofValue(10))
            .options(GrpcOptions.builder().deadline(Property.ofValue(Duration.ofSeconds(5))).build())
            .build();

        assertThat(modelValidator.isValid(task).isPresent(), is(false));
    }

    @Test
    void rejectsMaxMessagesOutOfBounds() {
        for (var invalid : new int[]{0, -1, ServerStreaming.MAX_MESSAGES_LIMIT + 1}) {
            var task = ServerStreaming.builder()
                .id(IdUtils.create())
                .type(ServerStreaming.class.getName())
                .host(Property.ofValue("localhost"))
                .service(Property.ofValue("grpc.health.v1.Health"))
                .method(Property.ofValue("Watch"))
                .maxMessages(Property.ofValue(invalid))
                .build();

            var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));
            assertThat(e.getMessage(), containsString("'maxMessages' must be between 1 and"));
        }
    }

    @Test
    void rejectsLargeMaxMessagesWithFetch() {
        var task = ServerStreaming.builder()
            .id(IdUtils.create())
            .type(ServerStreaming.class.getName())
            .host(Property.ofValue("localhost"))
            .service(Property.ofValue("grpc.health.v1.Health"))
            .method(Property.ofValue("Watch"))
            .maxMessages(Property.ofValue(ServerStreaming.MAX_FETCH_MESSAGES_LIMIT + 1))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));
        assertThat(e.getMessage(), containsString("fetchType: STORE"));
    }

    private ServerStreaming.ServerStreamingBuilder<?, ?> watch(GrpcTestServer server) {
        return ServerStreaming.builder()
            .id(IdUtils.create())
            .type(ServerStreaming.class.getName())
            .host(Property.ofValue("localhost"))
            .port(Property.ofValue(server.port()))
            .plaintext(Property.ofValue(true))
            .service(Property.ofValue("grpc.health.v1.Health"))
            .method(Property.ofValue("Watch"))
            .message(Property.ofValue(Map.of("service", "")))
            .options(GrpcOptions.builder().deadline(Property.ofValue(Duration.ofSeconds(20))).build());
    }

    // Watch only emits on status change, so flip the status until the task has what it needs.
    private <T> T whileFlipping(GrpcTestServer server, ThrowingSupplier<T> action) throws Exception {
        var running = new AtomicBoolean(true);
        var executor = Executors.newSingleThreadExecutor();
        executor.submit(() -> {
            var serving = false;
            while (running.get()) {
                server.health().setStatus("", serving ? ServingStatus.SERVING : ServingStatus.NOT_SERVING);
                serving = !serving;
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    return;
                }
            }
        });
        try {
            return action.get();
        } finally {
            running.set(false);
            executor.shutdownNow();
        }
    }

    private interface ThrowingSupplier<T> {
        T get() throws Exception;
    }

    @Test
    void fetchMessages() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = watch(server).maxMessages(Property.ofValue(3)).build();

            var output = whileFlipping(server, () -> task.run(runContextFactory.of()));

            assertThat(output.getCount(), is(3));
            assertThat(output.getMessages(), hasSize(3));
            assertThat(output.getMessages().getFirst().get("status") instanceof String, is(true));
            assertThat(output.getStatusCode(), is("OK"));
            assertThat(output.getUri(), nullValue());
        }
    }

    @Test
    void storeMessages() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var runContext = runContextFactory.of();
            var task = watch(server).maxMessages(Property.ofValue(2)).fetchType(Property.ofValue(FetchType.STORE)).build();

            var output = whileFlipping(server, () -> task.run(runContext));

            assertThat(output.getMessages(), nullValue());
            assertThat(output.getCount(), is(2));
            assertThat(output.getUri(), notNullValue());

            var stored = new ArrayList<Object>();
            try (var in = runContext.storage().getFile(URI.create(output.getUri().toString()))) {
                FileSerde.read(in, stored::add);
            }
            assertThat(stored, hasSize(2));
            assertThat(((Map<?, ?>) stored.getFirst()).get("status") instanceof String, is(true));
        }
    }

    @Test
    void deadlineEndsOpenStream() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = watch(server)
                .options(GrpcOptions.builder().deadline(Property.ofValue(Duration.ofSeconds(1))).build())
                .failOnError(Property.ofValue(false))
                .build();

            var output = task.run(runContextFactory.of());

            assertThat(output.getCount(), is(1));
            assertThat(output.getStatusCode(), is("DEADLINE_EXCEEDED"));
        }
    }

    @Test
    void deadlineKeepsReceivedMessagesWithDefaults() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = watch(server)
                .options(GrpcOptions.builder().deadline(Property.ofValue(Duration.ofSeconds(1))).build())
                .build();

            var output = task.run(runContextFactory.of());

            assertThat(output.getCount(), is(1));
            assertThat(output.getMessages(), hasSize(1));
            assertThat(output.getStatusCode(), is("DEADLINE_EXCEEDED"));
        }
    }

    @Test
    void deadlineWithoutMessageFailsByDefault() throws Exception {
        try (var server = GrpcTestServer.slow(1500)) {
            var runContext = runContextFactory.of();
            var task = silentWatch(server, runContext).build();

            var exception = assertThrows(IllegalStateException.class, () -> task.run(runContext));

            assertThat(exception.getMessage(), containsString("DEADLINE_EXCEEDED"));
        }
    }

    @Test
    void deadlineWithoutMessageReturnsStatusWhenFailOnErrorIsFalse() throws Exception {
        try (var server = GrpcTestServer.slow(1500)) {
            var runContext = runContextFactory.of();
            var output = silentWatch(server, runContext).failOnError(Property.ofValue(false)).build().run(runContext);

            assertThat(output.getCount(), is(0));
            assertThat(output.getStatusCode(), is("DEADLINE_EXCEEDED"));
        }
    }

    // The slow server accepts the call late, so no message arrives before the deadline.
    private ServerStreaming.ServerStreamingBuilder<?, ?> silentWatch(GrpcTestServer server, RunContext runContext) throws Exception {
        var descriptor = Files.createTempFile("health", ".binpb");
        Files.write(descriptor, FileDescriptorSet.newBuilder()
            .addFile(HealthProto.getDescriptor().toProto()).build().toByteArray());
        return watch(server)
            .protoDescriptor(Property.ofValue(runContext.storage().putFile(descriptor.toFile()).toString()))
            .options(GrpcOptions.builder().deadline(Property.ofValue(Duration.ofMillis(300))).build());
    }

    @Test
    void unaryMethodIsRejected() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = watch(server).method(Property.ofValue("Check")).build();

            var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString("UNARY"));
        }
    }
}
