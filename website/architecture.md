# Architecture

```mermaid
flowchart LR
    Op[oss-operator] -->|Pods, Services, PDBs, ConfigMaps| K8s[Kubernetes API]
    Op -->|PUT _cluster/settings| Ingest
    Clients --> IngestSvc[ingest Service] --> Ingest[ingest Pods]
    Clients --> SearchSvc[search Service] --> Search[search Pods]
    Ingest --> S3[(S3-compatible bucket)]
    Search --> S3
    Ingest <-->|transport| Search
```

- **One reconcile step at a time.** Each pass makes at most one Pod change:
  remove a finished Pod, fill a zone below its replicas, surge a new-revision
  Pod, retire an old one once the floor allows, or scale down. Settings are
  persisted only on passes that change no Pod.
- **Revisions.** A hash of the rendered `opensearch.yml`, the image, the pinned
  Secret UIDs and the Pod shape. A Pod at an old revision is replaced after its
  successor has been ready for `minReadySeconds`.
- **Drain.** A Pod's preStop hook calls the node's drain route through
  `oss-rust-drain`, so the node hands off before it stops.
- **Nodes own nothing.** Every durable byte is in the bucket under the
  instance's UID; losing a Pod or a zone costs a cold start, not data.

The full design, with the decisions and their reviews:
[Rust-only operator](docs/design/rust-only.md).
