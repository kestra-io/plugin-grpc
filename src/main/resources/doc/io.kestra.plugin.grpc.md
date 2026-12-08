# How to use the gRPC plugin

Call [gRPC](https://grpc.io) services from Kestra flows with unary and server-streaming RPCs.

## Authentication

Connection properties are shared by every task:

- `host` (required) and `port` (default `443`).
- `plaintext`: set to `true` to connect without TLS, for example to a local server. It cannot be combined with TLS options.
- `headers`: metadata sent on every call. Use it for bearer tokens, for example `authorization: "Bearer {{ secret('GRPC_TOKEN') }}"`.
- `options.tlsCertificate`: PEM CA certificate used to verify the server (defaults to the JVM trust store).
- `options.clientCertificate` and `options.clientKey`: PEM client certificate and PKCS#8 private key for mTLS. They must be set together.

Store tokens and keys as [secrets](https://kestra.io/docs/concepts/secret) and share the connection settings with [plugin defaults](https://kestra.io/docs/workflow-components/plugin-defaults).

## Schema discovery

The task needs the service schema to build the request and decode the response:

- By default it uses server reflection (`grpc.reflection.v1`, falling back to `v1alpha`). The server must expose the reflection service.
- Set `protoDescriptor` to the internal storage URI of a descriptor set to skip reflection. Build it with `protoc --descriptor_set_out=service.binpb --include_imports service.proto`. Without `--include_imports` the task fails with a missing proto file error.
- `Any` fields: with `protoDescriptor`, every message type in the set can be packed or unpacked. With reflection, only types defined in the files of the request and response messages (and their imports) are known, so an `Any` holding a type from another file fails with `Cannot find type for url`. Use `protoDescriptor` in that case.

`service` is the fully qualified name, including the proto package (for example `grpc.health.v1.Health`). `message` uses the proto JSON mapping: field names, `int64` as strings, enums by name.

## Tasks

- `Request`: unary RPC. Required: `host`, `service`, `method`. Optional: `message`, `port`, `plaintext`, `headers`, `options`, `protoDescriptor`, `failOnError`, `encryptBody`. Outputs: `body`, `statusCode`, `statusValue`, `trailers`, `uri`, `encryptedBody`.
- `ServerStreaming`: server-streaming RPC. Same properties as `Request` plus `maxMessages` (default `100`) and `fetchType`. `FETCH` returns `messages`, `STORE` writes one message per line to internal storage and returns `uri`. Outputs: `messages` or `uri`, `count`, `statusCode`, `trailers`.

Gotchas:

- `failOnError` defaults to `true`: any status other than `OK` fails the task. Set it to `false` to read `statusCode` and `trailers` instead.
- A stream may never end on its own. Set `maxMessages` or `options.deadline`.
- Client-streaming and bidirectional methods are not supported.
- If a response exceeds `options.maxInboundMessageSize` (default 4 MiB) the call fails with `RESOURCE_EXHAUSTED`.
