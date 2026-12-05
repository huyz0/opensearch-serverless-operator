# Java and Rust runtime selection

Rust is the default example for **new isolated development installs**. Use
`config/operator-dev/instance.example.yaml`; its `S3Secret` storage profile
selects Rust even if `spec.runtimeEngine` is omitted. Specify `runtimeEngine: Java`
or use the [Java example](../../config/operator-dev/instance.java.example.yaml)
for Java. An existing resource with no engine and legacy storage remains Java
and retains its Pod revision. The API server rejects an effective engine
change in either direction, including an indirect change via storage credentials.

## Rust image and instance

1. Build the Rust code at a known revision for the target Linux CPU and libc
   using the repository's build instructions. The binary must include search,
   ingest, and coordination support (at minimum the `reader,writer,coordinator`
   features) and native signal shutdown.
2. Stage the binary as `runtime/staged-rust/oss-node`. From this repository,
   build with `docker build -f runtime/Dockerfile.rust --build-arg
   RUST_BASE=<digest-pinned-compatible-runtime-base> -t <your-runtime-tag> .`.
   The base must supply the binary's shared libraries and trusted CA roots.
   Publish it to your registry and use the immutable digest. The image combines
   `/usr/local/bin/oss-node` with the small `oss-rust-drain` lifecycle helper.
3. Use an **isolated IPv4 development namespace and a dedicated new S3 bucket**
   or dedicated credentials restricted to the new instance's prefix. Do not
   point this at an existing Java instance's store. Keep both HTTP 9200 and peer
   transport 9300 on trusted private networks; the Rust development profile is
   plaintext in-cluster and has no managed application authentication. Do not
   expose it with a public Service or Ingress. The example includes an ingress
   policy that requires a policy-enforcing CNI. Wire authorized test clients
   with the `rust-dev-client=true` Pod label. The S3 endpoint may be HTTP only for a
   disposable emulator; prefer HTTPS for any real S3 credentials.
4. Put `access-key-id` and `secret-access-key` in an **immutable**, same-namespace
   Secret. Reference it with `storage.credentials.type: S3Secret` and
   `s3SecretRef.name`. Use an explicit HTTP(S) endpoint without a path and
   `pathStyleAccess: true`. The operator pins the Secret UID before Pod creation
   and rechecks it before releasing the placement gate. Pods reference the
   keys without storing their values in specs, status, or rendered arguments.
5. Build and install this operator as in the [development install](../../config/operator-dev/README.md),
   and add `--development-rust-image=<exact-runtime-image-and-digest>` to the
   operator arguments. Keep its gated creation and release flags. Apply the
   default example with your image, bucket, endpoint and real topology zone.
   Java instances remain eligible under their existing flags and image digests.

The operator starts native `search` and `ingest` pools using the same
instance-UID-scoped Rust store prefix. It uses the native HTTP readiness
endpoint and POST drain before SIGTERM, within a 95-second grace period. The
native memory pool receives 75% of the requested Pod memory (minimum request
768 MiB). The rest is headroom, not an application heap limit.

## Verify on a disposable cluster

Apply the updated CRD and manager, then the Rust example. Wait for one Ready
Pod and endpoint per configured role. The role Services are
`rust-catalog-search` and `rust-catalog-index`. Use private port-forwards to
both, create a one-shard index and write a unique document through ingest,
refresh it, then find it through search. Replace one Pod and confirm both
endpoints recover and the same document can be read. Check logs for rejected
requests or deadline failures. Repeat the existing Java smoke separately on
its own bucket; never use mixed-engine writers.

The Rust path intentionally rejects Java-specific JVM settings, warm-on-join
settings, managed TLS/security, workload-identity/keystore credentials,
plugins, sidecars, emergency capacity and rollout fields. Cross-engine
migration, mixed fleets, production Kubernetes/cloud qualification, and
Java-equivalent runtime operations are not part of this initial adapter.
