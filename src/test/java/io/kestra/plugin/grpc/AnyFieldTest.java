package io.kestra.plugin.grpc;

import com.google.protobuf.AnyProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.instanceOf;

@KestraTest
class AnyFieldTest {
    private static final String TYPE_URL = "type.googleapis.com/test.any.Inner";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void requestAndResponseWithAnyField() throws Exception {
        var echoProto = FileDescriptorProto.newBuilder()
            .setName("echo.proto")
            .setPackage("test.any")
            .setSyntax("proto3")
            .addDependency("google/protobuf/any.proto")
            .addMessageType(DescriptorProto.newBuilder().setName("Inner")
                .addField(FieldDescriptorProto.newBuilder().setName("name").setNumber(1)
                    .setType(FieldDescriptorProto.Type.TYPE_STRING).setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)))
            .addMessageType(DescriptorProto.newBuilder().setName("Envelope")
                .addField(FieldDescriptorProto.newBuilder().setName("payload").setNumber(1)
                    .setType(FieldDescriptorProto.Type.TYPE_MESSAGE).setTypeName(".google.protobuf.Any")
                    .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)))
            .addService(ServiceDescriptorProto.newBuilder().setName("Echo")
                .addMethod(MethodDescriptorProto.newBuilder().setName("Echo")
                    .setInputType(".test.any.Envelope").setOutputType(".test.any.Envelope")))
            .build();
        var echoFile = FileDescriptor.buildFrom(echoProto, new FileDescriptor[]{AnyProto.getDescriptor()});
        var envelope = echoFile.findMessageTypeByName("Envelope");

        var marshaller = ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(envelope));
        var method = MethodDescriptor.<DynamicMessage, DynamicMessage>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName("test.any.Echo/Echo")
            .setRequestMarshaller(marshaller)
            .setResponseMarshaller(marshaller)
            .build();
        var service = ServerServiceDefinition.builder("test.any.Echo")
            .addMethod(method, ServerCalls.asyncUnaryCall((request, observer) -> {
                observer.onNext(request);
                observer.onCompleted();
            }))
            .build();

        try (var server = GrpcTestServer.withServices(GrpcTestServer.Reflection.NONE, service)) {
            var runContext = runContextFactory.of();
            var descriptor = Files.createTempFile("echo", ".binpb");
            Files.write(descriptor, FileDescriptorSet.newBuilder()
                .addFile(AnyProto.getDescriptor().toProto())
                .addFile(echoProto)
                .build().toByteArray());

            var output = Request.builder()
                .id(IdUtils.create())
                .type(Request.class.getName())
                .host(Property.ofValue("localhost"))
                .port(Property.ofValue(server.port()))
                .plaintext(Property.ofValue(true))
                .service(Property.ofValue("test.any.Echo"))
                .method(Property.ofValue("Echo"))
                .protoDescriptor(Property.ofValue(runContext.storage().putFile(descriptor.toFile()).toString()))
                .message(Property.ofValue(Map.of("payload", Map.of("@type", TYPE_URL, "name", "kestra"))))
                .build()
                .run(runContext);

            assertThat(output.getStatusCode(), is("OK"));
            assertThat(output.getBody().get("payload"), instanceOf(Map.class));
            var payload = (Map<?, ?>) output.getBody().get("payload");
            assertThat(payload, hasEntry("@type", TYPE_URL));
            assertThat(payload, hasEntry("name", "kestra"));
        }
    }

    // The packed type lives in a file the service neither defines nor imports.
    @Test
    void anyHoldingTypeFromNonImportedFile() throws Exception {
        var otherProto = FileDescriptorProto.newBuilder()
            .setName("other.proto")
            .setPackage("test.other")
            .setSyntax("proto3")
            .addMessageType(DescriptorProto.newBuilder().setName("Detail")
                .addField(FieldDescriptorProto.newBuilder().setName("reason").setNumber(1)
                    .setType(FieldDescriptorProto.Type.TYPE_STRING).setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)))
            .build();
        var echoProto = FileDescriptorProto.newBuilder()
            .setName("echo.proto")
            .setPackage("test.any")
            .setSyntax("proto3")
            .addDependency("google/protobuf/any.proto")
            .addMessageType(DescriptorProto.newBuilder().setName("Envelope")
                .addField(FieldDescriptorProto.newBuilder().setName("payload").setNumber(1)
                    .setType(FieldDescriptorProto.Type.TYPE_MESSAGE).setTypeName(".google.protobuf.Any")
                    .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)))
            .addService(ServiceDescriptorProto.newBuilder().setName("Echo")
                .addMethod(MethodDescriptorProto.newBuilder().setName("Echo")
                    .setInputType(".test.any.Envelope").setOutputType(".test.any.Envelope")))
            .build();
        var echoFile = FileDescriptor.buildFrom(echoProto, new FileDescriptor[]{AnyProto.getDescriptor()});
        var envelope = echoFile.findMessageTypeByName("Envelope");

        var marshaller = ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(envelope));
        var method = MethodDescriptor.<DynamicMessage, DynamicMessage>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName("test.any.Echo/Echo")
            .setRequestMarshaller(marshaller)
            .setResponseMarshaller(marshaller)
            .build();
        var service = ServerServiceDefinition.builder("test.any.Echo")
            .addMethod(method, ServerCalls.asyncUnaryCall((request, observer) -> {
                observer.onNext(request);
                observer.onCompleted();
            }))
            .build();
        var typeUrl = "type.googleapis.com/test.other.Detail";

        try (var server = GrpcTestServer.withServices(GrpcTestServer.Reflection.NONE, service)) {
            var runContext = runContextFactory.of();
            var descriptor = Files.createTempFile("echo", ".binpb");
            Files.write(descriptor, FileDescriptorSet.newBuilder()
                .addFile(AnyProto.getDescriptor().toProto())
                .addFile(otherProto)
                .addFile(echoProto)
                .build().toByteArray());

            var output = Request.builder()
                .id(IdUtils.create())
                .type(Request.class.getName())
                .host(Property.ofValue("localhost"))
                .port(Property.ofValue(server.port()))
                .plaintext(Property.ofValue(true))
                .service(Property.ofValue("test.any.Echo"))
                .method(Property.ofValue("Echo"))
                .protoDescriptor(Property.ofValue(runContext.storage().putFile(descriptor.toFile()).toString()))
                .message(Property.ofValue(Map.of("payload", Map.of("@type", typeUrl, "reason", "quota"))))
                .build()
                .run(runContext);

            assertThat(output.getStatusCode(), is("OK"));
            var payload = (Map<?, ?>) output.getBody().get("payload");
            assertThat(payload, hasEntry("@type", typeUrl));
            assertThat(payload, hasEntry("reason", "quota"));
        }
    }
}
