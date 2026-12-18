# Plugins

The node loads plugins in three tiers: native libraries (C ABI), WASM modules and gRPC services. `pluginPolicy` is the node's policy for all of them; `plugins` lists the images that carry native libraries. WASM modules come from the store and gRPC plugins name an endpoint, so they need only the policy.

```yaml
spec:
  plugins:
    - {name: echo, image: registry.example/echo-plugin@sha256:<64 hex digits>}
  pluginPolicy:
    plugins:
      - id: echolib
        tier: native
        library: /etc/oss-plugins/echo/libecho.so
        sha256: <sha256 of the library>
```

## How native libraries arrive

1. A first init container from the node image puts the static `oss-rust-drain` helper in a shared volume.
2. One init container per plugin runs that helper inside the plugin image as `copy /plugin /out`. The plugin image needs no tools, and none of its own code runs.
3. The copy takes regular files only, world-readable, refuses symlinks, caps each plugin at 512 MiB, and renames each file into place so a restarted init container succeeds.
4. The node mounts each plugin read-only at `/etc/oss-plugins/<name>/` and checks every library's `sha256` or signature itself before loading it.

So a plugin image keeps its files, world-readable, under `/plugin/`, and is referenced by digest.

## What the operator checks

Only what the node would refuse at start or what only the spec can tell: the policy is at most 256 KiB, has the `{"plugins": [...]}` shape and at most 64 entries with unique ids, each native library lies under a listed plugin's directory and has a `sha256` or a signer, every listed image is used, and the policy holds no `${` (the node would expand it from the Pod's environment, which holds credentials). Anything else is reported as `InvalidSpec`.

A policy change rolls the Pods, because the node never replaces a loaded library. The image needs the node's `plugins-native` feature for native plugins.

Checked on k3s with RustFS (provisional): the echo test library from the node repository loaded as a ready native plugin.

Back to [Configure an instance](../configure.md).
