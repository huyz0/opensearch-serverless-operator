# Upgrade, scale, rotate and delete

Most changes are one edit to the spec, and the operator does the rest one safe step at a time. This page gives the order to follow where order matters.

## Upgrade the node

Set `spec.image` to the new digest. The fleet rolls as described in [Revisions and rollouts](../learn/rollouts.md): writers one at a time, then every search zone side by side.

## Upgrade the operator and the node together

Upgrade the node image first, then the operator. The operator's startup and liveness probes run `oss-rust-drain live`, and a helper from before that command existed fails both: new Pods would never become Ready. The rollout would wait and the old Pods would keep serving, but nothing would progress. Build the helper (`cmd/rust-drain`) from the same commit as the operator.

To upgrade the operator itself from a release, apply the new release's `install.yaml`, which updates the CRD, the operator's Role and the Deployment's image together (an operator started without the permissions it needs, such as `networkpolicies`, cannot sync its cache and reconciles nothing); with your own images, apply the CRD from `config/generated-v1alpha2/` first, then set the Deployment's image. It keeps no state but the instance status, so it picks up any rollout where the last one left it. A new operator that changes the Pod it renders makes a new revision, so expect one rollout of every instance after an operator upgrade.

## Roll back

Rolling back has not been tested. Treat a node upgrade as forward-only unless its release notes say otherwise, and test each upgrade on a non-production instance that shares nothing with production.

- **The node.** Setting `spec.image` back to the previous digest rolls the fleet the same way an upgrade does. It is safe only if the newer node has not yet written anything the older one cannot read. A node refuses a blob of a format version it does not know, and at least one node change (the security journal migration) cannot be undone, so the older node may refuse to open shards the newer one wrote. Roll back soon, to the image you just left, and never across several releases.
- **The operator.** Applying the previous release's `install.yaml` puts back its Deployment and CRD. The operator keeps no state, but an older operator may render a different Pod and roll every instance once. An older CRD prunes the fields it does not know from stored instances, so remove any new field you used before you roll the operator back.
- **A setting.** Put the old value back in `clusterSettings` (nothing restarts) or `nodeSettings` (the pool rolls).

## Scale

Change a zone's `replicas`. Scaling up creates Pods one per pass. Scaling down removes the newest surplus Pod in a zone, one at a time, and only while the zone stays at or above `minServing`; drain and hand-back move its shards. Adding a zone adds its Pods; removing one from the spec retires its Pods one at a time.

## Change settings

- An operational knob: edit `clusterSettings`. Nothing restarts.
- A node setting, a file, a listener, security or plugins: the fleet rolls.

## Rotate Secrets

Always rotate by name: create a new immutable Secret and point the spec at it. This applies to the store credentials, the admin Secret and the edge certificates. Replacing an immutable Secret under the same name can hand new Pods the old data from the kubelet's cache. See [Security](security.md#rotate-the-admin-password).

## Delete

`kubectl delete oss <name>` removes the Pods, Services, disruption budgets, ConfigMaps and, with Kubernetes membership, the node ServiceAccount, Role and RoleBinding. It never touches the bucket or your Secrets. The data stays under `<instance-uid>/` in the bucket until you remove it.

An instance created again starts with an empty prefix unless you set `store.s3.prefix` to the old one. Deleting the namespace deletes the instance too. See [Protect the data](data-safety.md#bring-a-deleted-instance-back) for how to bring it back and how to guard against deletes.

Back to [Operations](../operations.md).
