# EdgeCore TaskManager capability

`edgecore.taskManager.enable` is an EdgeCore configuration value. It is not a
field in the Kubernetes `Node` object and cannot be inferred reliably from the
Kubelet version. The default value is `false`.

## Capability source

EdgeCore writes the effective value to the node label
`kubeedge.io/taskmanager-enabled` during Kubelet node registration.

| Label value | Cloud interpretation |
| --- | --- |
| `true` | TaskManager is enabled and node jobs may be dispatched |
| `false` | TaskManager is disabled and node jobs must not be dispatched |
| missing or any other value | Unknown. Do not treat it as enabled for a new rollout |

CloudCore readiness and the existence of the node-job CRDs only establish that
the cloud-side controller is available. They do not establish that a specific
EdgeCore process has TaskManager enabled. A version allowlist is also not a
substitute because the setting is configurable per node.

## Upgrade policy for existing nodes

1. Read the node label from the informer or API.
2. Dispatch a node job only after the label is `true`.
3. For a node with `false`, enable TaskManager through the normal EdgeCore
   configuration rollout, restart EdgeCore, and wait for the label to become
   `true`.
4. For a node with a missing label, keep the node out of the automated job
   batch. Bootstrap the capability label through a controlled EdgeCore config
   rollout or a separately approved one-time probe. Do not infer it from the
   Node version.

This makes the capability decision explicit and prevents a cloud controller
from sending `ImagePrePullJob`, `ConfigUpdateJob`, or `NodeUpgradeJob` to an
EdgeCore process that cannot consume node-task messages.
