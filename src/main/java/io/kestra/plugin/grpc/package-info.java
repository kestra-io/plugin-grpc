@PluginSubGroup(
    title = "gRPC",
    description = """
        Call gRPC services from Kestra flows.

        Run unary and server-streaming RPCs against any gRPC server over plaintext, TLS or mTLS. \
        The service schema is discovered through server reflection, or loaded from a compiled \
        protobuf descriptor set stored in Kestra internal storage.""",
    categories = PluginSubGroup.PluginCategory.INFRASTRUCTURE
)
package io.kestra.plugin.grpc;

import io.kestra.core.models.annotations.PluginSubGroup;
