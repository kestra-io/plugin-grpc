package io.kestra.plugin.grpc;

import io.grpc.MethodDescriptor;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.common.EncryptedString;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.util.Map;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Call a unary gRPC method",
    description = """
        Sends one request message and returns the single response message as JSON. \
        The schema comes from server reflection, or from a descriptor set given in `protoDescriptor`. \
        Client-streaming and bidirectional methods are not supported."""
)
@Plugin(
    examples = {
        @Example(
            title = "Call a unary method using server reflection.",
            full = true,
            code = """
                id: grpc_health_check
                namespace: company.team

                tasks:
                  - id: check
                    type: io.kestra.plugin.grpc.Request
                    host: grpc.example.com
                    port: 443
                    service: grpc.health.v1.Health
                    method: Check
                    message:
                      service: my.package.MyService
                """
        ),
        @Example(
            title = "Call a method with a compiled proto descriptor, a bearer token and a plaintext connection.",
            full = true,
            code = """
                id: grpc_with_descriptor
                namespace: company.team

                inputs:
                  - id: descriptor
                    type: FILE

                tasks:
                  - id: get_user
                    type: io.kestra.plugin.grpc.Request
                    host: localhost
                    port: 50051
                    plaintext: true
                    service: my.package.UserService
                    method: GetUser
                    protoDescriptor: "{{ inputs.descriptor }}"
                    headers:
                      authorization: "Bearer {{ secret('GRPC_TOKEN') }}"
                    message:
                      id: 42
                """
        ),
        @Example(
            title = "Call a service secured with mutual TLS and keep the response encrypted.",
            full = true,
            code = """
                id: grpc_mtls
                namespace: company.team

                tasks:
                  - id: get_secret_data
                    type: io.kestra.plugin.grpc.Request
                    host: secure.example.com
                    service: my.package.VaultService
                    method: GetSecret
                    encryptBody: true
                    options:
                      deadline: PT10S
                      tlsCertificate: "{{ secret('GRPC_CA_CERT') }}"
                      clientCertificate: "{{ secret('GRPC_CLIENT_CERT') }}"
                      clientKey: "{{ secret('GRPC_CLIENT_KEY') }}"
                    message:
                      name: api-key
                """
        ),
        @Example(
            title = "Do not fail the task when the server returns an error status.",
            full = true,
            code = """
                id: grpc_tolerate_errors
                namespace: company.team

                tasks:
                  - id: check
                    type: io.kestra.plugin.grpc.Request
                    host: grpc.example.com
                    service: grpc.health.v1.Health
                    method: Check
                    failOnError: false
                    message:
                      service: unknown.Service
                """
        )
    }
)
public class Request extends AbstractGrpc implements RunnableTask<Request.Output> {
    @Schema(
        title = "Encrypt the response body",
        description = """
            Return the response in `encryptedBody` instead of `body`, so it is not readable in the execution outputs. \
            Defaults to `false`."""
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> encryptBody = Property.ofValue(false);

    @Override
    public void kill() {
        cancelActiveCall();
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        var channel = openChannel(runContext);
        try {
            var call = prepare(runContext, channel, MethodDescriptor.MethodType.UNARY);
            try {
                var response = ClientCalls.blockingUnaryCall(call.channel(), call.method(), call.callOptions(), call.request());
                var body = toMap(call, response);
                var rEncryptBody = runContext.render(encryptBody).as(Boolean.class).orElse(false);

                var output = Output.builder()
                    .uri(call.uri())
                    .statusCode("OK")
                    .statusValue(0)
                    .trailers(trailersOf(call));
                if (rEncryptBody) {
                    output.encryptedBody(EncryptedString.from(
                        JacksonMapper.ofJson().writeValueAsString(body), runContext));
                } else {
                    output.body(body);
                }
                return output.build();
            } catch (StatusRuntimeException e) {
                var status = handleFailure(runContext, call, e);
                return Output.builder()
                    .uri(call.uri())
                    .statusCode(status.getCode().name())
                    .statusValue(status.getCode().value())
                    .trailers(trailersOf(call))
                    .build();
            }
        } finally {
            closeChannel(channel);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Call URI",
            description = "Target of the call, formatted as `grpc://host:port/service/method`."
        )
        private final String uri;

        @Schema(
            title = "Status code name",
            description = "gRPC status code name, such as `OK` or `NOT_FOUND`."
        )
        private final String statusCode;

        @Schema(
            title = "Status code number",
            description = "Numeric value of the gRPC status code, `0` for `OK`."
        )
        private final Integer statusValue;

        @Schema(
            title = "Response body",
            description = "Response message as a map using the proto JSON mapping. Empty when the call failed or `encryptBody` is `true`."
        )
        private final Map<String, Object> body;

        @Schema(
            title = "Encrypted response body",
            description = "Response message serialized as JSON and encrypted. Only set when `encryptBody` is `true`."
        )
        private final EncryptedString encryptedBody;

        @Schema(
            title = "Trailers",
            description = "Trailing metadata sent by the server at the end of the call."
        )
        private final Map<String, String> trailers;
    }
}
