# Kestra gRPC Plugin

## What

- Provides plugin components under `io.kestra.plugin.grpc`.
- Includes the `Request` (unary) and `ServerStreaming` tasks.

## Why

- Teams can call gRPC services from flows without writing client code or generating stubs.
- The schema comes from server reflection or a `.binpb` descriptor set stored in internal storage.
- Supports plaintext, TLS and mTLS, headers for auth, deadlines, keepalive and message size limits.

## How

### Architecture

Single-module plugin. Source packages under `io.kestra.plugin`:

- `grpc`

Infrastructure dependencies (Docker Compose services):

- `app`

### Key Plugin Classes

- `io.kestra.plugin.grpc.AbstractGrpc`: shared connection and call properties, channel and request building.
- `io.kestra.plugin.grpc.Request`: unary RPC.
- `io.kestra.plugin.grpc.ServerStreaming`: server-streaming RPC (`fetchType` FETCH or STORE).
- `io.kestra.plugin.grpc.DescriptorResolver`: reflection (v1 then v1alpha) and descriptor set loading.
- `io.kestra.plugin.grpc.model.GrpcOptions`: deadline, keepalive, message size and TLS options.

### Project Structure

```
plugin-grpc/
├── src/main/java/io/kestra/plugin/grpc/
├── src/test/java/io/kestra/plugin/grpc/
├── build.gradle
└── README.md
```

## Local rules

- Base the wording on the implemented packages and classes, not on template README text.

## References

- https://kestra.io/docs/plugin-developer-guide
- https://kestra.io/docs/plugin-developer-guide/contribution-guidelines
