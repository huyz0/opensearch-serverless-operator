# Install and run an instance

You need a cluster whose nodes carry `topology.kubernetes.io/zone` labels, an
`oss-node` image (see [Node image](../runtime/README.md)), an operator image
built from the repository `Dockerfile`, and an S3-compatible bucket.

1. Install the CRD and the operator into `oss-system`:

    ```sh
    kubectl apply -f config/generated-v1alpha2/
    kubectl apply -k config/rust
    kubectl -n oss-system set image deploy/oss-operator operator=<registry>/oss-operator@sha256:...
    ```

2. Create the store credentials as an immutable Secret:

    ```sh
    kubectl -n oss-system create secret generic s3 \
      --from-literal=access-key-id=... --from-literal=secret-access-key=...
    kubectl -n oss-system patch secret s3 -p '{"immutable":true}'
    ```

3. Edit [the example instance](../config/rust/instance.example.yaml) for your
   image, bucket and zones, then apply it.

4. Wait for `Ready`:

    ```sh
    kubectl -n oss-system get oss demo -w
    ```

5. Write through the ingest Service and search through the search Service:

    ```sh
    curl -XPUT http://demo-ingest.oss-system.svc:9200/docs/_doc/1 -H 'content-type: application/json' -d '{"a":"hello"}'
    curl 'http://demo-search.oss-system.svc:9200/docs/_search?q=a:hello'
    ```
