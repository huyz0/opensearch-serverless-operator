# Diagnose

`kubectl -n <ns> get oss <name> -o yaml` shows the conditions:

- `Ready` and `Progressing` name the step a rollout waits on, for example
  `WaitingForDrain` or `WaitingForPodToSettle`, and the Pod.
- A Pod that keeps restarting is named with its exit code and, for a node
  refusal, the node's own line, such as a memory pool too small for the edge.
- `ClusterSettingsApplied` reports the last settings PUT; a failure retries
  every 30 seconds.
- `Degraded` is true while a zone has fewer ready Pods than `minServing`.
- `InvalidSpec` and `CredentialsUnavailable` say what to fix in the spec or
  its Secrets.

Node logs: `kubectl -n <ns> logs <pod>`.
