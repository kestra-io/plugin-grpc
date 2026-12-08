package io.kestra.plugin.grpc.model;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;

import java.time.Duration;

@Builder
@Getter
@Jacksonized
@Schema(
    title = "Advanced gRPC channel and call options",
    description = "Tune deadlines, keepalive, message size and TLS certificates for the connection."
)
public class GrpcOptions {
    @Schema(
        title = "Call deadline",
        description = """
            Maximum time allowed for a call, including its whole stream for server streaming RPCs. \
            When it expires the call ends with the `DEADLINE_EXCEEDED` status. Also bounds server reflection lookups. \
            No deadline is applied when unset, so setting one is recommended for streams that may never end."""
    )
    @PluginProperty(group = "reliability")
    private Property<Duration> deadline;

    @Schema(
        title = "Keepalive ping interval",
        description = "Time between HTTP/2 keepalive pings sent on an idle connection. Keepalive is disabled when unset."
    )
    @PluginProperty(group = "advanced")
    private Property<Duration> keepAliveTime;

    @Schema(
        title = "Keepalive ping timeout",
        description = "Time to wait for a keepalive ping acknowledgement before closing the connection."
    )
    @PluginProperty(group = "advanced")
    private Property<Duration> keepAliveTimeout;

    @Schema(
        title = "Send keepalive pings without active calls",
        description = "Whether keepalive pings are sent even when no call is in progress. Defaults to `false`."
    )
    @PluginProperty(group = "advanced")
    private Property<Boolean> keepAliveWithoutCalls;

    @Schema(
        title = "Maximum inbound message size",
        description = """
            Largest message accepted from the server, in bytes. Must be a positive number, otherwise the task fails. \
            Defaults to the gRPC default of 4194304 (4 MiB). \
            Raise it when a call fails with `RESOURCE_EXHAUSTED`."""
    )
    @PluginProperty(group = "advanced")
    private Property<Integer> maxInboundMessageSize;

    @Schema(
        title = "Server CA certificate (PEM)",
        description = "PEM-encoded certificate(s) used to verify the server. Defaults to the JVM trust store."
    )
    @PluginProperty(group = "connection")
    private Property<String> tlsCertificate;

    @Schema(
        title = "Client certificate for mTLS (PEM)",
        description = "PEM-encoded client certificate chain. Requires `clientKey`."
    )
    @PluginProperty(group = "connection")
    private Property<String> clientCertificate;

    @Schema(
        title = "Client private key for mTLS (PEM)",
        description = "PEM-encoded PKCS#8 private key matching `clientCertificate`."
    )
    @PluginProperty(group = "connection", secret = true)
    private Property<String> clientKey;
}
