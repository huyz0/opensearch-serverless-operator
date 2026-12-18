# Failure handling

The operator is built to ride out the failures a fleet sees, without a person stepping in. Each row is a failure, what happens, and the test that proves it. The `e2e` scenarios run on a two-zone kind cluster with Chaos Mesh, with a writer running and every acknowledged write checked at the end; the named tests are unit or envtest tests in `internal/rust`.

| Failure | What happens | Proof |
|---|---|---|
| Pod or container killed | The kubelet restarts a killed container; the operator recreates a deleted Pod | e2e 1-3 |
| Node process frozen or silent | `oss-rust-drain live` fails for 2 minutes (12 x 10 s) and the container is restarted with a 10 s grace, since a silent node cannot drain | e2e 4, `TestANodeThatStopsAnsweringIsRestarted` |
| Owned objects or the operator deleted | Recreated on the next pass; an edited Service selector is put back | e2e 5, `TestReconcileRecreatesWhatSomeoneDeleted` |
| Operator killed mid-rollout | The plan is recomputed from the Pods and the revision; the roll finishes | e2e 6, `TestReconcileRollsPastAPodLostWithItsNodeAcrossAnOperatorRestart` |
| Store unreachable, peers partitioned | No restarts: liveness passes on any answer, 503 included. Writes resume when the store returns | e2e 7-8 |
| Kubernetes node lost or frozen | Its Pods are evicted after 60 s and replaced in their zone. A Pod still terminating a minute past its deadline no longer holds a drain or a roll | e2e 9-10, `TestPlanWaitsForADrainUntilAMinutePastItsDeadline` |
| Zone lost | The zone is skipped (its outdated unready Pods retired) while the other zones roll, with no create and delete churn in the dead zone; `Degraded` names it | e2e 11, `TestReconcileRollsTheLiveZoneWhileAnotherHasNoNode`, `TestPlanSettlesADeadZoneWithoutChurn` |
| Pod cannot start (image, Secret, scheduling) | The status gives the reason, cleaned and capped at 300 bytes | `TestCrashingReportsWhyAPodCannotStart` |

A partitioned but alive writer next to its replacement (two writers on one log) is fenced by conditional create in the node.

## Not yet covered

- The node answers `/_serverless/ready` from its REST worker pool, so a saturated pool looks the same as a hang.
- A slow store (latency rather than loss), CPU and memory stress, and an operator plus node image upgrade under load are not scenarios yet.

Back to [Operations](../operations.md).
