# Listeners

Every node serves plain HTTP on 9200 and transport on 9300. The `edge` block adds the node's other listeners, each on a port of its own, and exposes them on both pool Services under the port names `https`, `h2c`, `grpc` and `h3`.

```yaml
spec:
  edge:
    tls: {port: 9443, secretRef: {name: edge-tls}, clientCASecretRef: {name: edge-ca}}
    h2c: {port: 9280}
    grpc: {port: 9290}
    h3: {port: 9443}
```

| Listener | Serves | Needs |
|---|---|---|
| `tls` | HTTPS with HTTP/1.1 and HTTP/2 | a `kubernetes.io/tls` Secret with `tls.crt` and `tls.key` |
| `tls.clientCASecretRef` | requires client certificates signed by the CA | a Secret with `ca.crt` |
| `h2c` | clear-text HTTP/2 | nothing |
| `grpc` | the OpenSearch gRPC API; over TLS with the `tls` certificate when `tls` is set, clear-text HTTP/2 otherwise | nothing |
| `h3` | HTTP/3 over QUIC (UDP) with the `tls` certificate | `tls` |

Ports are 1024 to 65535. TCP ports must differ from each other and from 9200 and 9300. `h3` is UDP, so it may share its number with the TLS port, as above.

Checked on k3s with RustFS (provisional): HTTPS answered over HTTP/2 (401 without credentials when security is on), h2c and gRPC health over TLS worked, and the HTTP/3 UDP socket was bound.

## Memory

The edge reserves its stream buffers from the node's request-body pool at start, and the node exits if they do not fit. gRPC reserves about `edge_max_streams` x `edge_grpc_max_message` x 4 on top. With gRPC and HTTP/3 on default limits the edge asked for 184 MiB; a 1Gi memory request left the pool 154 MiB, so the node exited, and 2Gi booted. Either request about 2Gi per Pod or lower `serverless.node.edge_max_streams` and `serverless.node.edge_grpc_max_message` in `nodeSettings`. If you get it wrong, the [status](status.md) quotes the node's refusal.

## Certificates

Changing `secretRef` or `clientCASecretRef` to another Secret name rolls the Pods. To replace a certificate, create a new Secret and point the field at it.

Back to [Configure an instance](../configure.md).
