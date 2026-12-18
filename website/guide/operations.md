# Diagnose

`kubectl -n <ns> get oss <name> -o yaml` shows the conditions:

- `Progressing`'s reason is the step a rollout is on, such as
  `WaitWaitingForDrain`, `WaitWaitingForPodToSettle` or `WaitingForPods`;
  its message and `Ready`'s (reason `Progressing`) name the Pod.
- A Pod that keeps restarting is named with its exit code and, for a node
  refusal, the node's own line, such as a memory pool too small for the edge.
- `ClusterSettingsApplied` reports the last settings PUT; a failure retries
  every 30 seconds.
- `Degraded` is true while a zone has fewer ready Pods than `minServing`.
- `Ready` with reason `InvalidSpec` or `CredentialsUnavailable` says what to
  fix in the spec or its Secrets.

Node logs: `kubectl -n <ns> logs <pod>`.
