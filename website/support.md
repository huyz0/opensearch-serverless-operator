# Support and evidence

Use the secure development profile in a disposable environment. Check the
exact Kubernetes version, Java image, storage, and traffic profile before
using a result to make a deployment decision.

| Area | Verified scope | Pending qualification |
| --- | --- | --- |
| Runtime and store | Linux AMD64 Java development image, Kubernetes 1.32 Kind, local S3-compatible storage, separate client roles | Production runtime versions, stores, and architectures |
| Traffic | Authenticated selector-based and weighted Envoy rollouts with compatible development fleets | Secure cross-image rollout and AWS ALB target behavior |
| Availability | Local zone loss, operator handoff, Envoy replica loss, and fresh-cluster reattachment after source shutdown | Real cloud AZ failure, autoscaling, repairs, and forced upgrades |
| Security | Verified HTTPS, managed Basic Auth, and tested certificate rotation paths | General authorization policy reload and provider revocation bounds |
| OCI plugins | Synthetic plugin and private-registry development tests | Per-artifact qualification for production plugins |
| Cloud | Provider example design and Kubernetes scheduling contracts | Live EKS/Karpenter, AWS S3/IAM/ALB, and GKE/GCP |

## Verification record

The repository records tested versions, fixtures, failures, and the limits
of each test. Look up your scenario there before selecting a profile.

[Verification log](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/implementation/verification.md) ·
[Release qualification gates](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/implementation/production.md#m10--cloud-and-release-qualification)
