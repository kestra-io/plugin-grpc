package io.kestra.plugin.grpc;

import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ChannelCredentials;
import io.grpc.ClientInterceptors;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.MetadataUtils;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.grpc.model.GrpcOptions;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractGrpc extends Task {
    @Schema(
        title = "Server host",
        description = "Hostname or IP address of the gRPC server."
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> host;

    @Schema(
        title = "Server port",
        description = "Port of the gRPC server. Defaults to `443`."
    )
    @Builder.Default
    @PluginProperty(group = "main")
    protected Property<Integer> port = Property.ofValue(443);

    @Schema(
        title = "Fully qualified service name",
        description = "Service to call, including its proto package, for example `grpc.health.v1.Health`."
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> service;

    @Schema(
        title = "Method name",
        description = "Name of the RPC method to call on the service, for example `Check`."
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> method;

    @Schema(
        title = "Request message",
        description = """
            Request body as a map of the proto message fields, using the proto JSON mapping \
            (for example `{"service": "my.Service"}`). Defaults to an empty message. \
            A `google.protobuf.Any` field needs its `@type`, and the packed type must be known: \
            with server reflection only types defined in the request or response files and their imports \
            are supported, use `protoDescriptor` for any other type."""
    )
    @Builder.Default
    @PluginProperty(group = "main")
    protected Property<Map<String, Object>> message = Property.ofValue(Map.of());

    @Schema(
        title = "Use plaintext connection",
        description = "Connect without TLS. Cannot be combined with the TLS certificate options. Defaults to `false`."
    )
    @Builder.Default
    @PluginProperty(group = "connection")
    protected Property<Boolean> plaintext = Property.ofValue(false);

    @Schema(
        title = "Request headers",
        description = "Metadata sent with every call, such as `authorization: Bearer <token>`. Header names are case-insensitive."
    )
    @PluginProperty(group = "connection")
    protected Property<Map<String, String>> headers;

    @Schema(
        title = "Advanced options",
        description = "Deadline, keepalive, maximum message size and TLS certificate overrides."
    )
    @PluginProperty(group = "connection")
    protected GrpcOptions options;

    @Schema(
        title = "Proto descriptor file",
        description = """
            Internal storage URI of a compiled descriptor set (`.binpb`) describing the service. \
            When set, server reflection is not used. Build it with \
            `protoc --descriptor_set_out=service.binpb --include_imports service.proto`. \
            Every message type in the set can be used inside an `Any` field. With server reflection, \
            only the types in the files of the request and response messages (and their imports) can."""
    )
    @PluginProperty(group = "advanced", internalStorageURI = true)
    protected Property<String> protoDescriptor;

    @Schema(
        title = "Fail on non-OK status",
        description = """
            Fail the task when the call ends with a status other than `OK`. \
            When `false`, the task succeeds and exposes the status code and trailers instead. Defaults to `true`."""
    )
    @Builder.Default
    @PluginProperty(group = "reliability")
    protected Property<Boolean> failOnError = Property.ofValue(true);

    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    private final AtomicReference<ManagedChannel> activeChannel = new AtomicReference<>();

    protected void cancelActiveCall() {
        Optional.ofNullable(activeChannel.get()).ifPresent(ManagedChannel::shutdownNow);
    }

    protected record Prepared(
        Channel channel,
        MethodDescriptor<DynamicMessage, DynamicMessage> method,
        DynamicMessage request,
        CallOptions callOptions,
        AtomicReference<Metadata> trailers,
        String uri,
        boolean failOnError,
        JsonFormat.Printer printer
    ) {
    }

    protected ManagedChannel openChannel(RunContext runContext) throws Exception {
        var rHost = runContext.render(host).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("'host' is required"));
        var rPort = runContext.render(port).as(Integer.class).orElse(443);
        var rPlaintext = runContext.render(plaintext).as(Boolean.class).orElse(false);

        var rTlsCertificate = renderOption(runContext, options == null ? null : options.getTlsCertificate());
        var rClientCertificate = renderOption(runContext, options == null ? null : options.getClientCertificate());
        var rClientKey = renderOption(runContext, options == null ? null : options.getClientKey());

        if (rClientCertificate.isPresent() != rClientKey.isPresent()) {
            throw new IllegalArgumentException("'options.clientCertificate' and 'options.clientKey' must be set together for mTLS");
        }

        ChannelCredentials credentials;
        if (rPlaintext) {
            if (rTlsCertificate.isPresent() || rClientCertificate.isPresent()) {
                throw new IllegalArgumentException("TLS options cannot be used with 'plaintext: true'. Remove them or set 'plaintext: false'");
            }
            credentials = InsecureChannelCredentials.create();
        } else {
            var tls = TlsChannelCredentials.newBuilder();
            if (rTlsCertificate.isPresent()) {
                tls.trustManager(pem(rTlsCertificate.get()));
            }
            if (rClientCertificate.isPresent()) {
                tls.keyManager(pem(rClientCertificate.get()), pem(rClientKey.get()));
            }
            credentials = tls.build();
        }

        var builder = Grpc.newChannelBuilderForAddress(rHost, rPort, credentials);

        var rHeaders = runContext.render(headers).asMap(String.class, String.class);
        if (!rHeaders.isEmpty()) {
            var metadata = new Metadata();
            rHeaders.forEach((name, value) -> metadata.put(Metadata.Key.of(name, Metadata.ASCII_STRING_MARSHALLER), value));
            builder.intercept(MetadataUtils.newAttachHeadersInterceptor(metadata));
        }

        if (options != null) {
            runContext.render(options.getKeepAliveTime()).as(Duration.class)
                .ifPresent(value -> builder.keepAliveTime(positive("options.keepAliveTime", value), TimeUnit.MILLISECONDS));
            runContext.render(options.getKeepAliveTimeout()).as(Duration.class)
                .ifPresent(value -> builder.keepAliveTimeout(positive("options.keepAliveTimeout", value), TimeUnit.MILLISECONDS));
            runContext.render(options.getKeepAliveWithoutCalls()).as(Boolean.class)
                .ifPresent(builder::keepAliveWithoutCalls);
            runContext.render(options.getMaxInboundMessageSize()).as(Integer.class)
                .ifPresent(value -> {
                    if (value <= 0) {
                        throw new IllegalArgumentException("'options.maxInboundMessageSize' must be a positive number of bytes, got " + value);
                    }
                    builder.maxInboundMessageSize(value);
                });
        }

        var channel = builder.build();
        activeChannel.set(channel);
        return channel;
    }

    private static long positive(String name, Duration value) {
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException("'" + name + "' must be a positive duration, got " + value);
        }
        return value.toMillis();
    }

    protected void closeChannel(ManagedChannel channel) {
        activeChannel.compareAndSet(channel, null);
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    protected Prepared prepare(RunContext runContext, ManagedChannel channel, MethodDescriptor.MethodType expectedType) throws Exception {
        var rService = runContext.render(service).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("'service' is required"));
        var rMethod = runContext.render(method).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("'method' is required"));
        var rDeadline = options == null ? Optional.<Duration>empty() : runContext.render(options.getDeadline()).as(Duration.class);
        rDeadline.ifPresent(value -> positive("options.deadline", value));

        var resolved = resolveMethod(runContext, channel, rService, rMethod, rDeadline.orElse(DescriptorResolver.DEFAULT_REFLECTION_TIMEOUT));
        var protoMethod = resolved.method();
        var actualType = methodType(protoMethod);
        if (actualType != expectedType) {
            throw new IllegalArgumentException(
                "Method '" + rService + "/" + rMethod + "' is " + actualType + " but this task only supports " + expectedType + " calls");
        }

        var grpcMethod = MethodDescriptor.<DynamicMessage, DynamicMessage>newBuilder()
            .setType(actualType)
            .setFullMethodName(MethodDescriptor.generateFullMethodName(rService, protoMethod.getName()))
            .setRequestMarshaller(ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(protoMethod.getInputType())))
            .setResponseMarshaller(ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(protoMethod.getOutputType())))
            .build();

        var trailers = new AtomicReference<Metadata>();
        var callChannel = ClientInterceptors.intercept(
            channel,
            MetadataUtils.newCaptureMetadataInterceptor(new AtomicReference<>(), trailers)
        );

        var callOptions = rDeadline
            .map(value -> CallOptions.DEFAULT.withDeadlineAfter(value.toMillis(), TimeUnit.MILLISECONDS))
            .orElse(CallOptions.DEFAULT);

        // Any fields can only be (un)packed with the message types of the resolved schema.
        var typeRegistry = JsonFormat.TypeRegistry.newBuilder()
            .add(protoMethod.getInputType())
            .add(protoMethod.getOutputType())
            .add(resolved.messageTypes())
            .build();
        // Default values are included so a zero or empty field is not silently dropped from the output.
        var printer = JsonFormat.printer().usingTypeRegistry(typeRegistry).preservingProtoFieldNames().includingDefaultValueFields();

        var rPort = runContext.render(port).as(Integer.class).orElse(443);
        var uri = "grpc://" + runContext.render(host).as(String.class).orElse("") + ":" + rPort + "/" + rService + "/" + rMethod;

        return new Prepared(
            callChannel,
            grpcMethod,
            buildRequest(runContext, protoMethod, typeRegistry),
            callOptions,
            trailers,
            uri,
            runContext.render(failOnError).as(Boolean.class).orElse(true),
            printer
        );
    }

    protected Status handleFailure(RunContext runContext, Prepared call, StatusRuntimeException exception) {
        var status = exception.getStatus();
        if (call.failOnError()) {
            throw new IllegalStateException(
                "gRPC call " + call.uri() + " failed with status " + status.getCode()
                    + (status.getDescription() == null ? "" : ": " + status.getDescription()) + hint(status), exception);
        }
        runContext.logger().warn("gRPC call {} ended with status {}: {}", call.uri(), status.getCode(), status.getDescription());
        return status;
    }

    protected Map<String, Object> toMap(Prepared call, DynamicMessage message) throws Exception {
        var json = call.printer().print(message);
        return JacksonMapper.toMap(json);
    }

    protected Map<String, String> trailersOf(Prepared call) {
        var result = new LinkedHashMap<String, String>();
        var trailers = call.trailers().get();
        if (trailers == null) {
            return result;
        }
        for (var key : trailers.keys()) {
            if (key.endsWith(Metadata.BINARY_HEADER_SUFFIX)) {
                continue;
            }
            var values = trailers.getAll(Metadata.Key.of(key, Metadata.ASCII_STRING_MARSHALLER));
            if (values != null) {
                result.put(key, String.join(",", values));
            }
        }
        return result;
    }

    private record ResolvedMethod(Descriptors.MethodDescriptor method, List<Descriptors.Descriptor> messageTypes) {
    }

    private ResolvedMethod resolveMethod(
        RunContext runContext,
        Channel channel,
        String rService,
        String rMethod,
        Duration reflectionTimeout
    ) throws Exception {
        var rDescriptor = runContext.render(protoDescriptor).as(String.class);
        if (rDescriptor.isPresent()) {
            try (var in = runContext.storage().getFile(URI.create(rDescriptor.get()))) {
                var schema = DescriptorResolver.fromDescriptorSet(in, rService);
                return new ResolvedMethod(DescriptorResolver.findMethod(schema.service(), rMethod), schema.messageTypes());
            }
        }
        var serviceDescriptor = DescriptorResolver.fromReflection(channel, rService, reflectionTimeout);
        return new ResolvedMethod(DescriptorResolver.findMethod(serviceDescriptor, rMethod), List.of());
    }

    private DynamicMessage buildRequest(
        RunContext runContext,
        Descriptors.MethodDescriptor protoMethod,
        JsonFormat.TypeRegistry typeRegistry
    ) throws Exception {
        var json = JacksonMapper.ofJson().writeValueAsString(runContext.render(message).asMap(String.class, Object.class));
        var builder = DynamicMessage.newBuilder(protoMethod.getInputType());
        try {
            JsonFormat.parser().usingTypeRegistry(typeRegistry).merge(json, builder);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException(
                "Invalid 'message' for " + protoMethod.getInputType().getFullName() + ": " + e.getMessage(), e);
        }
        return builder.build();
    }

    private static MethodDescriptor.MethodType methodType(Descriptors.MethodDescriptor method) {
        if (method.isClientStreaming()) {
            return method.isServerStreaming() ? MethodDescriptor.MethodType.BIDI_STREAMING : MethodDescriptor.MethodType.CLIENT_STREAMING;
        }
        return method.isServerStreaming() ? MethodDescriptor.MethodType.SERVER_STREAMING : MethodDescriptor.MethodType.UNARY;
    }

    private static String hint(Status status) {
        return switch (status.getCode()) {
            case RESOURCE_EXHAUSTED -> ". If the response is too large, raise 'options.maxInboundMessageSize'";
            case DEADLINE_EXCEEDED -> ". Raise 'options.deadline' or check that the server is responsive";
            case UNAVAILABLE -> ". Check 'host', 'port' and the TLS settings ('plaintext', 'options')";
            case UNAUTHENTICATED, PERMISSION_DENIED -> ". Check the credentials sent in 'headers'";
            default -> "";
        };
    }

    private static Optional<String> renderOption(RunContext runContext, Property<String> property) throws Exception {
        return property == null ? Optional.empty() : runContext.render(property).as(String.class);
    }

    private static ByteArrayInputStream pem(String value) {
        return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
    }
}
