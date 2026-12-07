package io.kestra.plugin.grpc;

import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import io.grpc.health.v1.HealthProto;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.grpc.model.GrpcOptions;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class RequestTest {
    private static final String HEALTH = "grpc.health.v1.Health";

    @Inject
    private RunContextFactory runContextFactory;

    private Request.RequestBuilder<?, ?> check(GrpcTestServer server) {
        return Request.builder()
            .id(IdUtils.create())
            .type(Request.class.getName())
            .host(Property.ofValue("localhost"))
            .port(Property.ofValue(server.port()))
            .plaintext(Property.ofValue(true))
            .service(Property.ofValue(HEALTH))
            .method(Property.ofValue("Check"))
            .message(Property.ofValue(Map.of("service", "")));
    }

    @Test
    void unaryThroughReflection() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server).build();
            var runContext = runContextFactory.of();

            var output = task.run(runContext);

            assertThat(output.getStatusCode(), is("OK"));
            assertThat(output.getStatusValue(), is(0));
            assertThat(output.getBody(), hasEntry("status", "SERVING"));
            assertThat(output.getUri(), is("grpc://localhost:" + server.port() + "/" + HEALTH + "/Check"));
            assertThat(output.getEncryptedBody(), nullValue());
        }
    }

    @Test
    void unaryFallsBackToReflectionV1Alpha() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1ALPHA)) {
            var output = check(server).build().run(runContextFactory.of());

            assertThat(output.getBody(), hasEntry("status", "SERVING"));
        }
    }

    @Test
    void unaryThroughProtoDescriptor() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.NONE)) {
            var runContext = runContextFactory.of();
            var descriptor = Files.createTempFile("health", ".binpb");
            Files.write(descriptor, FileDescriptorSet.newBuilder().addFile(HealthProto.getDescriptor().toProto()).build().toByteArray());
            var uri = runContext.storage().putFile(descriptor.toFile());

            var output = check(server).protoDescriptor(Property.ofValue(uri.toString())).build().run(runContext);

            assertThat(output.getBody(), hasEntry("status", "SERVING"));
        }
    }

    @Test
    void reflectionDisabledSuggestsProtoDescriptor() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.NONE)) {
            var exception = assertThrows(IllegalStateException.class, () -> check(server).build().run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString("protoDescriptor"));
        }
    }

    @Test
    void notFoundFailsByDefault() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server).message(Property.ofValue(Map.of("service", "unknown"))).build();

            var exception = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString("NOT_FOUND"));
        }
    }

    @Test
    void notFoundWithoutFailOnError() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server)
                .message(Property.ofValue(Map.of("service", "unknown")))
                .failOnError(Property.ofValue(false))
                .build();

            var output = task.run(runContextFactory.of());

            assertThat(output.getStatusCode(), is("NOT_FOUND"));
            assertThat(output.getStatusValue(), is(5));
            assertThat(output.getBody(), nullValue());
            assertThat(output.getTrailers(), notNullValue());
        }
    }

    @Test
    void sendsHeaders() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server).headers(Property.ofValue(Map.of("Authorization", "Bearer token-123"))).build();

            task.run(runContextFactory.of());

            assertThat(server.authorizations().contains("Bearer token-123"), is(true));
        }
    }

    @Test
    void encryptsBody() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var runContext = runContextFactory.of();

            var output = check(server).encryptBody(Property.ofValue(true)).build().run(runContext);

            assertThat(output.getBody(), nullValue());
            assertThat(output.getEncryptedBody(), notNullValue());
            var decrypted = runContext.decrypt(output.getEncryptedBody().getValue());
            assertThat(JacksonMapper.toMap(decrypted), hasEntry("status", "SERVING"));
        }
    }

    @Test
    void tls() throws Exception {
        try (var server = GrpcTestServer.tls(false)) {
            var task = check(server)
                .plaintext(Property.ofValue(false))
                .options(GrpcOptions.builder().tlsCertificate(Property.ofValue(GrpcTestServer.resourceAsString("certs/ca.pem"))).build())
                .build();

            var output = task.run(runContextFactory.of());

            assertThat(output.getBody(), hasEntry("status", "SERVING"));
        }
    }

    @Test
    void mutualTls() throws Exception {
        try (var server = GrpcTestServer.tls(true)) {
            var task = check(server)
                .plaintext(Property.ofValue(false))
                .options(GrpcOptions.builder()
                    .tlsCertificate(Property.ofValue(GrpcTestServer.resourceAsString("certs/ca.pem")))
                    .clientCertificate(Property.ofValue(GrpcTestServer.resourceAsString("certs/client.pem")))
                    .clientKey(Property.ofValue(GrpcTestServer.resourceAsString("certs/client.key")))
                    .build())
                .build();

            var output = task.run(runContextFactory.of());

            assertThat(output.getBody(), hasEntry("status", "SERVING"));
        }
    }

    @Test
    void mutualTlsRejectsMissingClientCertificate() throws Exception {
        try (var server = GrpcTestServer.tls(true)) {
            var task = check(server)
                .plaintext(Property.ofValue(false))
                .options(GrpcOptions.builder().tlsCertificate(Property.ofValue(GrpcTestServer.resourceAsString("certs/ca.pem"))).build())
                .build();

            assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));
        }
    }

    @Test
    void deadlineExceeded() throws Exception {
        try (var server = GrpcTestServer.slow(1500)) {
            var runContext = runContextFactory.of();
            var descriptor = Files.createTempFile("health", ".binpb");
            Files.write(descriptor, FileDescriptorSet.newBuilder().addFile(HealthProto.getDescriptor().toProto()).build().toByteArray());
            var task = check(server)
                .protoDescriptor(Property.ofValue(runContext.storage().putFile(descriptor.toFile()).toString()))
                .options(GrpcOptions.builder().deadline(Property.ofValue(Duration.ofMillis(200))).build())
                .failOnError(Property.ofValue(false))
                .build();

            var output = task.run(runContext);

            assertThat(output.getStatusCode(), is("DEADLINE_EXCEEDED"));
        }
    }

    @Test
    void plaintextWithTlsOptionIsRejected() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server)
                .options(GrpcOptions.builder().tlsCertificate(Property.ofValue("pem")).build())
                .build();

            var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString("plaintext"));
        }
    }

    @Test
    void clientCertificateWithoutKeyIsRejected() throws Exception {
        try (var server = GrpcTestServer.tls(false)) {
            var task = check(server)
                .plaintext(Property.ofValue(false))
                .options(GrpcOptions.builder().clientCertificate(Property.ofValue("pem")).build())
                .build();

            var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString("clientKey"));
        }
    }

    @Test
    void unknownMethodListsAvailableMethods() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server).method(Property.ofValue("Nope")).build();

            var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString("Check"));
            assertThat(exception.getMessage(), containsString("Watch"));
        }
    }

    @Test
    void unknownServiceListsAvailableServices() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server).service(Property.ofValue("does.not.Exist")).build();

            var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString(HEALTH));
        }
    }

    @Test
    void streamingMethodIsRejected() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server).method(Property.ofValue("Watch")).build();

            var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString("SERVER_STREAMING"));
        }
    }

    @Test
    void invalidMessageFieldIsReported() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var task = check(server).message(Property.ofValue(Map.of("bogus", "x"))).build();

            var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

            assertThat(exception.getMessage(), containsString("bogus"));
        }
    }

    @Test
    void defaultValuedFieldsArePrinted() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            // UNKNOWN is the enum default (0), which proto JSON omits unless default values are requested
            server.health().setStatus("", io.grpc.health.v1.HealthCheckResponse.ServingStatus.UNKNOWN);

            var output = check(server).build().run(runContextFactory.of());

            assertThat(output.getBody(), hasEntry("status", "UNKNOWN"));
        }
    }

    @Test
    void rendersExpressionsInPropertiesAndMessage() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            server.health().setStatus("my.Service", io.grpc.health.v1.HealthCheckResponse.ServingStatus.NOT_SERVING);
            var task = check(server)
                .host(Property.ofExpression("{{ vars.host }}"))
                .service(Property.ofExpression("{{ vars.service }}"))
                // a flow YAML map reaches the task as a templated string, which is what ofExpression reproduces
                .message(Property.ofExpression("{\"service\": \"{{ vars.target }}\"}"))
                .build();

            var output = task.run(runContextFactory.of(Map.of(
                "vars", Map.of("host", "localhost", "service", HEALTH, "target", "my.Service"))));

            assertThat(output.getUri(), is("grpc://localhost:" + server.port() + "/" + HEALTH + "/Check"));
            assertThat(output.getBody(), hasEntry("status", "NOT_SERVING"));
        }
    }

    @Test
    void nonPositiveOptionsAreRejected() throws Exception {
        try (var server = GrpcTestServer.plaintext(GrpcTestServer.Reflection.V1)) {
            var size = check(server).options(GrpcOptions.builder().maxInboundMessageSize(Property.ofValue(0)).build()).build();
            var sizeError = assertThrows(IllegalArgumentException.class, () -> size.run(runContextFactory.of()));
            assertThat(sizeError.getMessage(), containsString("maxInboundMessageSize"));

            var keepAlive = check(server).options(GrpcOptions.builder().keepAliveTime(Property.ofValue(Duration.ZERO)).build()).build();
            var keepAliveError = assertThrows(IllegalArgumentException.class, () -> keepAlive.run(runContextFactory.of()));
            assertThat(keepAliveError.getMessage(), containsString("keepAliveTime"));

            var deadline = check(server).options(GrpcOptions.builder().deadline(Property.ofValue(Duration.ofSeconds(-1))).build()).build();
            var deadlineError = assertThrows(IllegalArgumentException.class, () -> deadline.run(runContextFactory.of()));
            assertThat(deadlineError.getMessage(), containsString("deadline"));
        }
    }
}
