package io.kestra.plugin.grpc;

import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerCredentials;
import io.grpc.ServerInterceptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.TlsServerCredentials;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionService;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

final class GrpcTestServer implements AutoCloseable {
    static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    enum Reflection { V1, V1ALPHA, NONE }

    private final Server server;
    private final HealthStatusManager health = new HealthStatusManager();
    private final List<String> authorizations = new CopyOnWriteArrayList<>();

    private GrpcTestServer(ServerCredentials credentials, Reflection reflection, long delayMillis, List<ServerServiceDefinition> services) throws IOException {
        var builder = Grpc.newServerBuilderForPort(0, credentials)
            .addService(health.getHealthService())
            .intercept(new ServerInterceptor() {
                @Override
                public <Q, S> ServerCall.Listener<Q> interceptCall(ServerCall<Q, S> call, Metadata headers, ServerCallHandler<Q, S> next) {
                    var authorization = headers.get(AUTHORIZATION);
                    if (authorization != null) {
                        authorizations.add(authorization);
                    }
                    if (delayMillis > 0) {
                        try {
                            Thread.sleep(delayMillis);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return next.startCall(call, headers);
                }
            });

        services.forEach(builder::addService);

        switch (reflection) {
            case V1 -> builder.addService(ProtoReflectionServiceV1.newInstance());
            case V1ALPHA -> builder.addService(ProtoReflectionService.newInstance());
            case NONE -> {
            }
        }

        this.server = builder.build().start();
    }

    static GrpcTestServer plaintext(Reflection reflection) throws IOException {
        return new GrpcTestServer(InsecureServerCredentials.create(), reflection, 0, List.of());
    }

    static GrpcTestServer withServices(Reflection reflection, ServerServiceDefinition... services) throws IOException {
        return new GrpcTestServer(InsecureServerCredentials.create(), reflection, 0, List.of(services));
    }

    static GrpcTestServer slow(long delayMillis) throws IOException {
        return new GrpcTestServer(InsecureServerCredentials.create(), Reflection.V1, delayMillis, List.of());
    }

    static GrpcTestServer tls(boolean requireClientCertificate) throws IOException {
        var credentials = TlsServerCredentials.newBuilder()
            .keyManager(stream(TestCertificates.INSTANCE.serverPem()), stream(TestCertificates.INSTANCE.serverKeyPem()));
        if (requireClientCertificate) {
            credentials.trustManager(stream(TestCertificates.INSTANCE.caPem())).clientAuth(TlsServerCredentials.ClientAuth.REQUIRE);
        }
        return new GrpcTestServer(credentials.build(), Reflection.V1, 0, List.of());
    }

    private static InputStream stream(String pem) {
        return new ByteArrayInputStream(pem.getBytes(StandardCharsets.UTF_8));
    }

    int port() {
        return server.getPort();
    }

    HealthStatusManager health() {
        return health;
    }

    List<String> authorizations() {
        return authorizations;
    }

    @Override
    public void close() throws InterruptedException {
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
}
