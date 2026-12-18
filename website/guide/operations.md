# Diagnose

`kubectl -n <ns> get oss <name> -o yaml` shows the conditions:

- `Progressing`'s reason is the step a rollout is on, such as
  `WaitWaitingForDrain`, `WaitWaitingForPodToSettle` or `WaitingForPods`;
  its message and `Ready`'s (reason `Progressing`) name the Pod.
- A Pod that keeps restarting is named with its exit code and, for a node
  refusal, the node's own line, such as a memory pool too small for the edge.
- A Pod that cannot start says why: no node it can be scheduled on (for
  example its zone has none left), an image that does not pull, or a Secret
  or key that is missing.

How the operator rides out failures:

- A node process that stops answering for two minutes is restarted by its
  liveness probe; a slow boot gets ten minutes from the startup probe.
- A Pod on a node that stops reporting is evicted after one minute and
  replaced in its zone. A Pod still shown as terminating a minute past its
  deadline, on a node that died, no longer holds rollouts.
- A zone with no node left reports `Degraded`; the other zones keep serving
  and still roll.
- Deleted Services, PDBs, ConfigMaps and node Pods are recreated, and the
  operator itself keeps no state but the instance's status.
- The node image must carry a helper with the `live` command: upgrade the
  node image before the operator.
- `ClusterSettingsApplied` reports the last settings PUT; a failure retries
  every 30 seconds.
- `Degraded` is true while a zone has fewer ready Pods than `minServing`.
- `Ready` with reason `InvalidSpec` or `CredentialsUnavailable` says what to
  fix in the spec or its Secrets.

Node logs: `kubectl -n <ns> logs <pod>`.
