package io.kestra.plugin.grpc;

import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DescriptorResolverTest {
    @Test
    void cyclicImportsFailWithClearError() {
        var set = FileDescriptorSet.newBuilder()
            .addFile(FileDescriptorProto.newBuilder().setName("a.proto").setPackage("cycle").addDependency("b.proto")
                .addService(ServiceDescriptorProto.newBuilder().setName("Svc")))
            .addFile(FileDescriptorProto.newBuilder().setName("b.proto").addDependency("a.proto"))
            .build();

        var e = assertThrows(IllegalStateException.class,
            () -> DescriptorResolver.fromDescriptorSet(new ByteArrayInputStream(set.toByteArray()), "cycle.Svc"));

        assertThat(e.getMessage(), containsString("Cyclic proto import"));
        assertThat(e.getMessage(), containsString("a.proto -> b.proto -> a.proto"));
    }
}
