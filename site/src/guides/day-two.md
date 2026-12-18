# Upgrade, scale, rotate and delete

Most changes are one edit to the spec, and the operator does the rest one safe step at a time. This page gives the order to follow where order matters.

## Upgrade the node

Set `spec.image` to the new digest. The fleet rolls as described in [Revisions and rollouts](../learn/rollouts.md): writers one at a time, then every search zone side by side.

## Upgrade the operator and the node together

Upgrade the node image first, then the operator. The operator's startup and liveness probes run `oss-rust-drain live`, and a helper from before that command existed fails both: new Pods would never become Ready. The rollout would wait and the old Pods would keep serving, but nothing would progress. Build the helper (`cmd/rust-drain`) from the same commit as the operator.

To upgrade the operator itself, set the Deployment's image. It keeps no state but the instance status, so it picks up any rollout where the last one left it. A new operator that changes the Pod it renders makes a new revision, so expect one rollout of every instance after an operator upgrade.

## Scale

Change a zone's `replicas`. Scaling up creates Pods one per pass. Scaling down removes the newest surplus Pod in a zone, one at a time, and only while the zone stays at or above `minServing`; drain and hand-back move its shards. Adding a zone adds its Pods; removing one from the spec retires its Pods one at a time.

## Change settings

- An operational knob: edit `clusterSettings`. Nothing restarts.
- A node setting, a file, a listener, security or plugins: the fleet rolls.

## Rotate Secrets

Always rotate by name: create a new immutable Secret and point the spec at it. This applies to the store credentials, the admin Secret and the edge certificates. Replacing an immutable Secret under the same name can hand new Pods the old data from the kubelet's cache. See [Security](security.md#rotate-the-admin-password).

## Delete

`kubectl delete oss <name>` removes the Pods, Services, disruption budgets, ConfigMaps and, with Kubernetes membership, the node ServiceAccount, Role and RoleBinding. It never touches the bucket or your Secrets. The data stays under `<instance-uid>/` in the bucket until you remove it.

Back to [Operations](../operations.md).
