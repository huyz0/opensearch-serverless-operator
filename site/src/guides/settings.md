# Node and cluster settings

The node has two kinds of settings, and the operator keeps them apart. Node settings are read from `opensearch.yml` at start, so changing one rolls the Pods. Cluster settings are persisted in the bucket through `PUT _cluster/settings` and take effect without a restart. Every operational knob of the Rust node is a cluster setting; node settings are for node-local values.

```yaml
spec:
  nodeSettings:
    serverless.node.edge_threads: "3"
  search:
    nodeSettings:
      serverless.node.edge_max_streams: "256"
  clusterSettings:
    serverless.store.get_hedge.enabled: true
```

## Node settings

`nodeSettings` on the instance apply to every node; a pool's `nodeSettings` are layered over them. Values are strings. The operator renders the result into a ConfigMap per pool and revision, mounts it, and starts the node with `OPENSEARCH_PATH_CONF` pointing at it.

Refused by the API server:

- keys the operator sets itself: `node.name`, `cluster.name`, `node.attr.zone`, the host and port keys, `serverless.node.roles`, the addresses, store keys, memory and page cache, the plugin and security admin keys, the edge addresses and certificates, and anything under `path.` or `force.`
- cluster and index settings: any `serverless.*` key outside `serverless.node.`, and any `index.*` key. The node refuses to boot with cluster and index settings in its file, so the API server points you to `clusterSettings`. The three node-local `serverless.membership.k8s.*` keys are refused too; the operator owns membership.
- a key set both in `nodeSettings` and in `secretSettings`

Refused by the operator as `InvalidSpec`: a `serverless.node.*` key the node does not know (checked against the node settings table of the node version the operator was built with), a key that is both a value and a group (`foo` with `foo.bar`), an unclosed `${`, or a `${VAR}` the Pod does not define. Other keys pass through, and the node logs any it ignores.

A value can name a Pod environment variable as `${VAR}`. Whoever can edit the instance can already mount any Secret of the namespace, so this adds no access.

## Secret settings

A node setting whose value is a secret goes in `secretSettings` as a Secret key reference:

```yaml
spec:
  secretSettings:
    serverless.node.security_ldap_bind_password: {secretRef: {name: ldap}, key: password}
```

The value reaches the node as an environment variable and appears in the rendered file only as `${SECRET_SETTING_<n>}`.

## Files

`files` mounts a Secret or a ConfigMap read-only at `/etc/oss-files/<name>`, for settings that take a path such as an LDAP CA, SAML metadata or a keytab:

```yaml
spec:
  files:
    - {name: ldap-ca, secretRef: {name: ldap-ca}}
  nodeSettings:
    serverless.node.security_ldap_ca_file: /etc/oss-files/ldap-ca/ca.crt
```

## Cluster settings

`clusterSettings` values are JSON: a string, number, boolean or list. The operator:

- sends `PUT _cluster/settings` (persistent) through the ingest Service once the first ingest Pod is ready, and again only when `clusterSettings` change (it keeps a hash in `status.clusterSettings`);
- records each key it is about to set as owned before the PUT, and resets an owned key the spec no longer names to `null`. Keys it never owned are left alone;
- uses the admin credentials when security is on;
- on failure reports `ClusterSettingsApplied=False` with the reason and retries every 30 s. Pods keep serving, and `Ready` reflects the Pods only.

It never polls. A setting changed through the API directly stays until `clusterSettings` change again, since each PUT is a cluster-state write to the store. Objects are refused (the node would flatten them into keys the operator does not own), and so are `serverless.membership.*` keys, which follow `spec.membership`. The node accepts unknown keys, so a misspelled key is persisted as written: check the key against the node's documentation.

Back to [Configure an instance](../configure.md).
