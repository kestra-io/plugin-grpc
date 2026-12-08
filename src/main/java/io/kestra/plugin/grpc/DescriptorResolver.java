package io.kestra.plugin.grpc;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

final class DescriptorResolver {
    static final Duration DEFAULT_REFLECTION_TIMEOUT = Duration.ofSeconds(30);

    private DescriptorResolver() {
    }

    /**
     * The service plus one message type per file of the descriptor set, so types packed into an
     * {@code Any} can be resolved even when the service file does not import them.
     */
    record Schema(ServiceDescriptor service, List<Descriptors.Descriptor> messageTypes) {
    }

    static Schema fromDescriptorSet(InputStream descriptorSet, String service) throws IOException {
        var protos = new LinkedHashMap<String, FileDescriptorProto>();
        for (var file : FileDescriptorSet.parseFrom(descriptorSet).getFileList()) {
            protos.put(file.getName(), file);
        }

        var built = new HashMap<String, FileDescriptor>();
        var serviceDescriptor = findService(protos, service, built);

        // Registering any message of a file registers the whole file, so one per file is enough.
        var messageTypes = new ArrayList<Descriptors.Descriptor>();
        for (var name : protos.keySet()) {
            try {
                var file = build(name, protos, built, new LinkedHashSet<>());
                if (!file.getMessageTypes().isEmpty()) {
                    messageTypes.add(file.getMessageTypes().get(0));
                }
            } catch (IllegalStateException ignored) {
                // A file unrelated to the service may be incomplete, it only matters for Any resolution.
            }
        }
        return new Schema(serviceDescriptor, messageTypes);
    }

    static ServiceDescriptor fromReflection(Channel channel, String service, Duration timeout) {
        try {
            return resolve(new ReflectorV1(channel, timeout), service);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.UNIMPLEMENTED) {
                throw reflectionFailure(service, e);
            }
        }

        try {
            return resolve(new ReflectorV1Alpha(channel, timeout), service);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.UNIMPLEMENTED) {
                throw new IllegalStateException(
                    "The server does not expose gRPC reflection. Set 'protoDescriptor' to a descriptor set file "
                        + "built with 'protoc --descriptor_set_out=<file>.binpb --include_imports'.", e);
            }
            throw reflectionFailure(service, e);
        }
    }

    static Descriptors.MethodDescriptor findMethod(ServiceDescriptor service, String method) {
        var found = service.findMethodByName(method);
        if (found == null) {
            var available = service.getMethods().stream().map(Descriptors.MethodDescriptor::getName).toList();
            throw new IllegalArgumentException(
                "Method '" + method + "' not found on service '" + service.getFullName() + "'. Available methods: " + available);
        }
        return found;
    }

    private static IllegalStateException reflectionFailure(String service, StatusRuntimeException e) {
        return new IllegalStateException(
            "Server reflection failed for service '" + service + "' with status " + e.getStatus().getCode()
                + ". Check the host, port and TLS settings, or set 'protoDescriptor' to skip reflection.", e);
    }

    private static ServiceDescriptor resolve(Reflector reflector, String service) {
        var protos = new LinkedHashMap<String, FileDescriptorProto>();
        var pending = new ArrayDeque<FileDescriptorProto>();

        var initial = reflector.fileContainingSymbol(service).orElseThrow(() -> new IllegalArgumentException(
            "Service '" + service + "' not found on the server. Available services: " + reflector.listServices()));
        for (var proto : parse(initial)) {
            if (protos.putIfAbsent(proto.getName(), proto) == null) {
                pending.add(proto);
            }
        }

        while (!pending.isEmpty()) {
            for (var dependency : pending.poll().getDependencyList()) {
                if (protos.containsKey(dependency)) {
                    continue;
                }
                for (var proto : parse(reflector.fileByFilename(dependency).orElse(List.of()))) {
                    if (protos.putIfAbsent(proto.getName(), proto) == null) {
                        pending.add(proto);
                    }
                }
            }
        }

        return findService(protos, service, new HashMap<>());
    }

    private static List<FileDescriptorProto> parse(List<ByteString> files) {
        return files.stream().map(bytes -> {
            try {
                return FileDescriptorProto.parseFrom(bytes);
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException("The server returned an invalid file descriptor: " + e.getMessage(), e);
            }
        }).toList();
    }

    private static ServiceDescriptor findService(Map<String, FileDescriptorProto> protos, String service, Map<String, FileDescriptor> built) {
        var available = new ArrayList<String>();

        for (var proto : protos.values()) {
            var prefix = proto.getPackage().isEmpty() ? "" : proto.getPackage() + ".";
            for (var declared : proto.getServiceList()) {
                var fullName = prefix + declared.getName();
                if (fullName.equals(service)) {
                    return build(proto.getName(), protos, built, new LinkedHashSet<>()).findServiceByName(declared.getName());
                }
                available.add(fullName);
            }
        }

        throw new IllegalArgumentException("Service '" + service + "' not found. Available services: " + available);
    }

    private static FileDescriptor build(String name, Map<String, FileDescriptorProto> protos, Map<String, FileDescriptor> built, Set<String> visiting) {
        var existing = built.get(name);
        if (existing != null) {
            return existing;
        }

        var proto = protos.get(name);
        if (proto == null) {
            throw new IllegalStateException(
                "Missing proto file '" + name + "' required by the schema. Regenerate the descriptor set with "
                    + "'protoc --include_imports', or check that the server reflection exposes its dependencies.");
        }

        if (!visiting.add(name)) {
            throw new IllegalStateException("Cyclic proto import detected: " + String.join(" -> ", visiting) + " -> " + name);
        }

        try {
            var dependencies = new FileDescriptor[proto.getDependencyCount()];
            for (var i = 0; i < dependencies.length; i++) {
                dependencies[i] = build(proto.getDependency(i), protos, built, visiting);
            }
            var file = FileDescriptor.buildFrom(proto, dependencies);
            built.put(name, file);
            visiting.remove(name);
            return file;
        } catch (Descriptors.DescriptorValidationException e) {
            throw new IllegalStateException("Invalid proto file '" + name + "': " + e.getMessage(), e);
        }
    }

    private static <Q, S> S exchange(
        Function<StreamObserver<S>, StreamObserver<Q>> opener,
        Q request,
        Duration timeout
    ) {
        var response = new CompletableFuture<S>();
        var requests = opener.apply(new StreamObserver<>() {
            @Override
            public void onNext(S value) {
                response.complete(value);
            }

            @Override
            public void onError(Throwable t) {
                response.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                response.completeExceptionally(new IllegalStateException("Reflection stream closed without a response"));
            }
        });

        try {
            requests.onNext(request);
            return response.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException(e.getCause());
        } catch (TimeoutException e) {
            throw new IllegalStateException(
                "Timed out after " + timeout + " waiting for server reflection. Raise 'options.deadline' or set 'protoDescriptor'.", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for server reflection", e);
        } finally {
            try {
                if (response.isDone()) {
                    requests.onCompleted();
                } else {
                    requests.onError(Status.CANCELLED.asRuntimeException());
                }
            } catch (RuntimeException ignored) {
                // the stream is already closed
            }
        }
    }

    private interface Reflector {
        Optional<List<ByteString>> fileContainingSymbol(String symbol);

        Optional<List<ByteString>> fileByFilename(String filename);

        List<String> listServices();
    }

    private record ReflectorV1(Channel channel, Duration timeout) implements Reflector {
        @Override
        public Optional<List<ByteString>> fileContainingSymbol(String symbol) {
            return files(call(io.grpc.reflection.v1.ServerReflectionRequest.newBuilder().setFileContainingSymbol(symbol).build()));
        }

        @Override
        public Optional<List<ByteString>> fileByFilename(String filename) {
            return files(call(io.grpc.reflection.v1.ServerReflectionRequest.newBuilder().setFileByFilename(filename).build()));
        }

        @Override
        public List<String> listServices() {
            try {
                return call(io.grpc.reflection.v1.ServerReflectionRequest.newBuilder().setListServices("*").build())
                    .getListServicesResponse().getServiceList().stream()
                    .map(io.grpc.reflection.v1.ServiceResponse::getName)
                    .toList();
            } catch (RuntimeException e) {
                return List.of();
            }
        }

        private io.grpc.reflection.v1.ServerReflectionResponse call(io.grpc.reflection.v1.ServerReflectionRequest request) {
            return exchange(io.grpc.reflection.v1.ServerReflectionGrpc.newStub(channel)::serverReflectionInfo, request, timeout);
        }

        private static Optional<List<ByteString>> files(io.grpc.reflection.v1.ServerReflectionResponse response) {
            return response.hasFileDescriptorResponse()
                ? Optional.of(response.getFileDescriptorResponse().getFileDescriptorProtoList())
                : Optional.empty();
        }
    }

    private record ReflectorV1Alpha(Channel channel, Duration timeout) implements Reflector {
        @Override
        public Optional<List<ByteString>> fileContainingSymbol(String symbol) {
            return files(call(io.grpc.reflection.v1alpha.ServerReflectionRequest.newBuilder().setFileContainingSymbol(symbol).build()));
        }

        @Override
        public Optional<List<ByteString>> fileByFilename(String filename) {
            return files(call(io.grpc.reflection.v1alpha.ServerReflectionRequest.newBuilder().setFileByFilename(filename).build()));
        }

        @Override
        public List<String> listServices() {
            try {
                return call(io.grpc.reflection.v1alpha.ServerReflectionRequest.newBuilder().setListServices("*").build())
                    .getListServicesResponse().getServiceList().stream()
                    .map(io.grpc.reflection.v1alpha.ServiceResponse::getName)
                    .toList();
            } catch (RuntimeException e) {
                return List.of();
            }
        }

        private io.grpc.reflection.v1alpha.ServerReflectionResponse call(io.grpc.reflection.v1alpha.ServerReflectionRequest request) {
            return exchange(io.grpc.reflection.v1alpha.ServerReflectionGrpc.newStub(channel)::serverReflectionInfo, request, timeout);
        }

        private static Optional<List<ByteString>> files(io.grpc.reflection.v1alpha.ServerReflectionResponse response) {
            return response.hasFileDescriptorResponse()
                ? Optional.of(response.getFileDescriptorResponse().getFileDescriptorProtoList())
                : Optional.empty();
        }
    }
}
