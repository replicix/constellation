# Deploy Constellation as a Kubernetes CSI driver

Give Kubernetes workloads `PersistentVolume`s backed by Constellation on S3:
install the `constellation-csi` Helm chart, pick a layout per
`StorageClass`, and provision volumes from it. The driver is
`constellation.csi.replicix.com`: a controller `Deployment` (provisioning,
expansion, snapshots, trash purge) and a node plugin `DaemonSet` (the
FUSE mounts). Both start **engine pods**, one `constellation serve`
process per pool filesystem per node, which serve every volume of that
pool on that node. The design is plan 37
(`docs/plans/v1/done/37-kubernetes-csi.md`). The chart's own
reference is `deploy/helm/constellation-csi/README.md` (privilege split,
credentials, control-socket identity).

## Before you start

- Kubernetes **1.30 or later** (the chart's ValidatingAdmissionPolicies;
  `controller.podAccessPolicy=false` and `node.podAccessPolicy=false` for
  older clusters, which makes the plugins' ServiceAccounts root-equivalent).
- Nodes with `/dev/fuse` and a container runtime that lets a privileged pod
  open it. Only the node plugin is privileged. Engine pods and the
  controller are not.
- An S3 bucket (or an S3-compatible endpoint) and credentials for it.
  Constellation does not create buckets.
- For snapshots and clones: the snapshot CRDs and the cluster-wide
  `snapshot-controller` (external-snapshotter v8.6.0), installed once per
  cluster. `tests/csi/snapshot-crds.sh` installs both.

## 1. Build the image and the chart

One image carries the driver (`constellation-csi --controller` / `--node`)
and the `constellation` engine binary the engine pods run:

```bash
make csi-image-dist CSI_IMAGE=registry.example.com/constellation-csi:0.1.0
make csi-chart
```

`csi-image` builds the static musl image; `csi-image-dist` also saves it to
`target/dist/csi/<image>.tar.gz` (`docker load -i` it on an air-gapped
host). `csi-chart` lints and checks the chart (`tests/csi/chart-check.sh`)
and packages it to `target/dist/csi/constellation-csi-<version>.tgz`.
Neither pushes anything. Publishing is in
[Releasing](development/RELEASING.md#kubernetes-csi-image-and-chart).

## 2. Install

The node plugin is privileged, so its namespace must admit privileged pods
(PodSecurity is per namespace):

```bash
kubectl create namespace constellation-csi
kubectl label namespace constellation-csi pod-security.kubernetes.io/enforce=privileged
helm upgrade --install constellation-csi target/dist/csi/constellation-csi-0.1.0.tgz \
    -n constellation-csi \
    --set image.repository=registry.example.com/constellation-csi --set image.tag=0.1.0 \
    -f my-values.yaml
kubectl get csidriver constellation.csi.replicix.com
```

`values.yaml` documents every setting: sidecar versions, the engine pods'
resources and idle TTL, the handover timeouts, the purge worker's budgets
and the classes the chart creates. Numbers may be given with `--set`, in a
values file or through `helm upgrade --reuse-values`; the chart renders
each as an integer, and refuses a fractional one.

The credentials Secret must live in the **release namespace**:
external-provisioner reads it with the controller's ServiceAccount, which
may read Secrets only there.

```bash
kubectl -n constellation-csi create secret generic constellation-s3-creds \
    --from-literal=aws_access_key_id=... --from-literal=aws_secret_access_key=... \
    --from-literal=e2e_passphrase=...      # only for an e2e: "true" class
```

## 3. Choose a layout

Every `StorageClass` is one isolation unit. It is either one **pool** (all
its volumes are subtrees `/volumes/<pv>` of one shared Constellation
filesystem, optionally sharded) or **dedicated** (each volume is a
filesystem of its own).

| | `layout: pool` (default) | `layout: dedicated` |
|---|---|---|
| Snapshots and clones | Metadata-only, between any two volumes of the pool (same shard) | Snapshots of the volume itself. No clone or restore into another volume (that would be a full copy, which the driver refuses) |
| Idle cost per node | One engine pod and one metadata tailer per (pool, node), however many volumes | One engine pod per volume per node |
| Cache, dedup | One cache and one dedup domain per pool | None shared |
| Isolation | One E2E key, one commit chain, one GC domain for the whole pool; the engine pod can reach every volume of the pool | Its own filesystem, key and failure domain |
| Deleting a volume | `DeleteVolume` moves it to `/.trash/`; the purge worker empties it (`purge.*` values) | Refused (`FAILED_PRECONDITION`): the driver never drops a whole filesystem. Use `reclaimPolicy: Retain` and remove the prefix by hand |

**The `StorageClass` is the trust boundary.** Subtree confinement keeps a
volume's mount inside its directory, but it is not a security boundary
between tenants: a pool's engine pod holds the whole pool. Give tenants that
must not share a failure or trust domain their own class, with their own
bucket prefix and credentials (or `layout: dedicated`). Separate PVCs alone
are not enough.

## 4. StorageClass examples

These are plan 37 §6's examples, adjusted to what the driver checks: Secrets
in the release namespace, and `Retain` for dedicated volumes. Unknown
parameters are refused (`INVALID_ARGUMENT` naming the key). The driver
ignores `mountOptions`.

```yaml
# Example 1: a pool StorageClass (the common case), unsharded.
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: constellation-rwx
provisioner: constellation.csi.replicix.com
parameters:
  bucket: "constellation-csi-pool"          # required
  # Default "constellation-csi" for every class: two classes in one bucket
  # must set distinct prefixes, or they share one pool.
  prefix: "constellation-csi/constellation-rwx"
  # endpoint: "https://s3.us-west-2.amazonaws.com"
  # region: "us-west-2"
  layout: "pool"
  shards: "1"
  # Filesystem-creation defaults, applied when the pool is created.
  chunkSize: "4MiB"
  e2e: "true"
  writeMode: "strict"
  engineProfile: "server"                   # the only supported value
  csi.storage.k8s.io/provisioner-secret-name: "constellation-s3-creds"
  csi.storage.k8s.io/provisioner-secret-namespace: "constellation-csi"
  csi.storage.k8s.io/node-stage-secret-name: "constellation-s3-creds"
  csi.storage.k8s.io/node-stage-secret-namespace: "constellation-csi"
  # The same Secret again: a plugin restart followed by an engine crash
  # then heals at the next publish (chart README, "Credentials").
  csi.storage.k8s.io/node-publish-secret-name: "constellation-s3-creds"
  csi.storage.k8s.io/node-publish-secret-namespace: "constellation-csi"
  csi.storage.k8s.io/controller-expand-secret-name: "constellation-s3-creds"
  csi.storage.k8s.io/controller-expand-secret-namespace: "constellation-csi"
reclaimPolicy: Delete
allowVolumeExpansion: true
volumeBindingMode: Immediate
---
# Example 2: a sharded pool. Many small, short-lived PVs (a CI system's
# scratch volumes) spread over 4 pool filesystems for metadata throughput.
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: constellation-ci-scratch
provisioner: constellation.csi.replicix.com
parameters:
  bucket: "constellation-csi-pool"
  prefix: "constellation-csi/constellation-ci-scratch"
  layout: "pool"
  shards: "4"
  e2e: "false"
  engineProfile: "server"
  csi.storage.k8s.io/provisioner-secret-name: "constellation-s3-creds"
  csi.storage.k8s.io/provisioner-secret-namespace: "constellation-csi"
  csi.storage.k8s.io/node-stage-secret-name: "constellation-s3-creds"
  csi.storage.k8s.io/node-stage-secret-namespace: "constellation-csi"
reclaimPolicy: Delete
allowVolumeExpansion: true
volumeBindingMode: Immediate
---
# Example 3: dedicated layout. One filesystem per PV at <prefix>/<pv-name>,
# its own E2E key; a tenant's own bucket and credentials.
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: constellation-tenant-a-isolated
provisioner: constellation.csi.replicix.com
parameters:
  bucket: "constellation-csi-tenant-a"
  prefix: "constellation-csi/isolated"
  layout: "dedicated"
  e2e: "true"
  engineProfile: "server"
  csi.storage.k8s.io/provisioner-secret-name: "tenant-a-s3-creds"
  csi.storage.k8s.io/provisioner-secret-namespace: "constellation-csi"
  csi.storage.k8s.io/node-stage-secret-name: "tenant-a-s3-creds"
  csi.storage.k8s.io/node-stage-secret-namespace: "constellation-csi"
reclaimPolicy: Retain          # DeleteVolume of a dedicated volume is refused
allowVolumeExpansion: true
volumeBindingMode: Immediate
---
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshotClass
metadata:
  name: constellation-snapshots
driver: constellation.csi.replicix.com
deletionPolicy: Delete
parameters:
  csi.storage.k8s.io/snapshotter-secret-name: "constellation-s3-creds"
  csi.storage.k8s.io/snapshotter-secret-namespace: "constellation-csi"
```

The chart can create classes for you (`storageClasses`,
`volumeSnapshotClasses` in `values.yaml`, same fields). Access modes: RWO,
RWOP, ROX and **RWX** across nodes. RWX gives close-to-open consistency:
a file closed on one node is seen whole by an `open` on another. It is not
NFS-style cache coherence for a file open on two nodes at once.

## 5. How many shards

Sharding raises **metadata throughput**. It does not raise a volume count
(K0 Track B, plan 37 "K0 results"):

- One pool filesystem sustained **about 1.2–1.4k volume-creation sequences
  per second** (1377/s with 64 `CreateVolume`s in flight, no errors).
- No PV-count limit was found: a pool grown one volume at a time was clean
  through **10,000 volumes**.

So start every class at `shards: "1"`. Use `shards: "N"` (about N times
the rate, at most 64) only for a class whose volume churn (creates,
deletes, clones per second, across the cluster) approaches that rate.
Every shard costs an engine pod and a metadata tailer on each node that
mounts one of its volumes. Decide when you create the class: a volume's
shard is fixed by a hash of its name, `StorageClass` parameters cannot
change, and clones and restores stay in their source's shard (a class with
another shard count is refused for them).

## 6. Check the install

```bash
helm upgrade constellation-csi <chart> -n constellation-csi --reuse-values \
    --set tests.storageClassName=constellation-rwx
helm test constellation-csi -n constellation-csi
```

The test binds a 64 MiB PVC of the class. A pod writes 4 MiB, a checksum
and a directory, and reads them back. A second pod then mounts the volume
afresh, verifies it and empties it. Helm deletes all three once the test
passes; the volume goes to the pool's trash. Without a class
(`tests.storageClassName`, or the first of `storageClasses`) the test
fails and says what to set.

## 7. Snapshots and clones

A `VolumeSnapshot` of a pool volume is a Constellation snapshot of its
subtree, held by `csi:<VolumeSnapshotContent uid>`: retention policies and
pruning never touch it, and `constellation snapshot ls` shows it held by
CSI. Restoring (`dataSource: VolumeSnapshot`) and cloning
(`dataSource: PersistentVolumeClaim`) are metadata-only copies inside the
source's filesystem. They take seconds whatever the size. The new PVC
must use a class of the **same pool and shard count**. Across pools,
shards or into a dedicated class the request fails with
`ProvisioningFailed … InvalidArgument` naming both filesystems and stays
`Pending`: the driver never makes a silent full copy.

## 8. Static provisioning (existing data)

Any existing path inside a pool can be a `PersistentVolume`, typically a
dataset someone copied in by hand (step 9). The `volumeHandle` is
`<pool fs-uuid>/<path>`. The pool's filesystem UUID is in every
dynamically provisioned PV's handle of that class:
`v1/pool/<shard>/<fs-uuid>/volumes/<pv>`. Alternatively, `constellation
status --s3 s3://<bucket>/<prefix>` prints it. `volumeAttributes` locate
the pool, with the class's parameters:

```yaml
apiVersion: v1
kind: PersistentVolume
metadata:
  name: imagenet-dataset
spec:
  capacity: {storage: 500Gi}
  accessModes: [ReadOnlyMany]
  persistentVolumeReclaimPolicy: Retain      # the driver never deletes it
  storageClassName: ""
  csi:
    driver: constellation.csi.replicix.com
    volumeHandle: "4f9c1e2a-…/datasets/imagenet"
    readOnly: true
    volumeAttributes:
      bucket: "constellation-csi-pool"
      prefix: "constellation-csi/constellation-rwx"
      layout: "pool"
    nodeStageSecretRef: {name: constellation-s3-creds, namespace: constellation-csi}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: imagenet, namespace: ml}
spec:
  storageClassName: ""
  volumeName: imagenet-dataset
  accessModes: [ReadOnlyMany]
  resources: {requests: {storage: 500Gi}}
```

No `CreateVolume` happens; a write through a `ReadOnlyMany` mount fails
`EROFS`. A sharded pool's shard `k` is the filesystem at
`<prefix>/shard-<k>`.

## 9. Mounting a pool from outside Kubernetes

A pool is an ordinary Constellation filesystem. People may mount it with
the CLI to inspect a volume, seed a dataset, or copy a volume's contents
out:

```bash
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…   # AWS_ENDPOINT=… for a non-AWS S3
constellation mount pool:/volumes/pvc-1a2b… /mnt/pv \
    --s3 s3://constellation-csi-pool/constellation-csi/constellation-rwx
constellation mount pool:/ /mnt/pool   # the whole pool: /volumes, /datasets, /.trash
```

`pool` is the local name the mount registers. A sharded pool's shard `k`
is `--s3 s3://<bucket>/<prefix>/shard-<k>`. The rules (plan 37 settled
decision 18):

- **The volume's quota applies to you.** Writes under `/volumes/<pv>/`
  count against the same quota the pod sees (`ENOSPC` past it), and the
  pod's `df` shows your bytes.
- **Your writes and the pod's meet at close-to-open.** Each side sees the
  other's files once they are closed, as two nodes do.
- **Do not delete a volume's contents by hand.** Constellation cannot tell
  your `rm -rf /volumes/<pv>` from the application's own deletes, so
  nothing stops it. The node plugin does notice when the volume's
  directory or its record is gone, and reports the volume abnormal
  (`VolumeRemoved`, see Troubleshooting) instead of serving an empty mount
  as healthy. Delete volumes through their PVC.
- **Do not create, rename or remove anything directly under `/volumes` or
  `/.trash`.** The driver owns those: a non-empty directory there without
  its record is never adopted (`CreateVolume` answers `ALREADY_EXISTS`),
  and the purge worker deletes trash entries. Seed data elsewhere
  (`/datasets/...`) and bind it statically.
- **Leave when you are done for good.** The mount is a node of the pool's
  cluster. `constellation leave` (or `constellation export pool`) removes
  it from the roster; an unmount alone keeps the node record for the next
  mount.

## 10. Credentials

Credentials reach an engine pod only as a control call (`fs.unlock`) over
its socket: never in a pod spec, an environment variable, an image or a
hostPath file. They live in its memory. The class parameter
`credentialSource` picks the source:

- `static-ephemeral` (default): the `csi.storage.k8s.io/*-secret-*` Secret,
  resolved per request.
- `refreshing`: the same Secret, also watched (list it under
  `credentials.watchedSecrets`). Every change reaches every running engine
  pod at once, without a remount.
- `aws-default-chain`: no Secret at all. Give the engine pods'
  ServiceAccount `constellation-csi-engine` an IRSA role annotation
  (`engineServiceAccount.annotations`) or an EKS Pod Identity association.
  This is the preferred production setup.

To rotate a key pair, create the new pair, update the Secret, wait until
every engine pod uses it, then revoke the old pair. The chart README's
"Rotating a key pair" has the exact steps and the fields to check.

## 11. Upgrades

- **Engine pods** (a changed `engineProfile` value; for a new engine image follow
  the steps below instead): each node plugin replaces its engine pods one at a time by **handing their
  FUSE sessions over** to the replacement (`node.handoff`, plan 37 §8).
  Writers see a pause, never `ENOTCONN`. K5's gate measured 20 runs under
  a writing, creating and reading load with zero errors. The
  `engineProfile.handoff.*` values bound each step. A pod whose handover
  fails `maxAttempts` times keeps serving (event and annotation
  `constellation.replicix.com/handoff-fallback`), and its volumes move at the next
  republish.
- **Plugin pods** (controller, node DaemonSet): mounts survive a node
  plugin restart. Engine pods hold the FUSE connections, not the plugin.
  `node.maxUnavailable` paces the DaemonSet.
- `helm upgrade --reuse-values` is safe for numeric values.

**Engines of an old and a new version must not run side by side on one pool.** The
chart does not see to that: with a new image it also replaces node plugins and engine
pods one at a time.

The steps below are only for pools that a single release of the chart uses, in one
cluster. **Do not upgrade the engine image for a pool that several clusters or
releases share:** the controller's engine of the other one would go on running the
old version, and there are no steps for that case yet.

The steps have not been tested as a whole:

1. Stop all workloads that use volumes of this driver, on all pools. Stop and unmount
   every mount of these pools outside Kubernetes too. Create, delete, resize or
   snapshot no volume until step 7.
2. Wait until every engine of every pool says `nothing pending` (the command is
   under "Before `helm uninstall`" in the troubleshooting section). If an engine does
   not answer, or its pod is not ready, stop here and do not upgrade: its folder may
   hold changes that are nowhere else. If its `status` begins with "this node cannot
   follow the log", stop too: keep its folder and report it
   ([what it means](../reference/features/durability-and-failover.md#a-node-that-cannot-follow-the-log)).
3. Wait until the engine pods of the nodes have ended. A node plugin ends one that
   has served no volume for `engineProfile.idleTtl` (10 minutes): its engine leaves
   the pool first. With `idleTtl: 0` they stay: cordon the nodes, then the plugins end
   them within a minute or so. Do not delete the pods or their folders on the node by
   hand.
4. Check that none is left: `kubectl -n constellation-csi get pods` shows only the
   engine pods whose name ends in `-controller`, one for each pool. These do not end
   while their pool has volumes.
5. If you cordoned nodes, uncordon them: the new pods could not start otherwise.
6. Run `helm upgrade`, with `purge.interval` above 0 (the default is 5 minutes). The
   controller then replaces its own engine pods in its next passes: the old engine
   leaves the pool, its pod is deleted, and only then does the new one start. Do not
   delete these pods by force.
7. Wait until all node plugins are replaced and every `-controller` engine pod runs
   the new image, then start the workloads. If one stays on the old image, its event
   says why; start nothing on that pool until it is replaced.

**Do not go back to an older version** (`helm rollback`, or an older image tag) once
an engine of the new version has run on the file system, and start no older version
on its bucket, not even with an empty state directory. The older version does not
always refuse, and could apply a change twice. If an engine is refused after an
upgrade, see
[A directory of an older version](operations/restore-a-state-directory.md#a-directory-of-an-older-version).

## 12. SELinux-enforcing nodes

The `CSIDriver` declares `seLinuxMount: false`, and that is the
recommendation for this release:

- One staging mount per (volume, node) is shared by every pod that
  publishes the volume there. With `seLinuxMount: true` kubelet asks for
  each volume to be mounted with the pod's `context=` label, so a second
  pod with a different label cannot use the volume on that node while the
  first runs (unless it opts out with `seLinuxChangePolicy: Recursive`).
  For RWX volumes shared across namespaces, whose pods get different MCS
  labels by default, that is a regression.
- The driver does not apply mount options yet, so declaring `true` would
  make kubelet skip relabeling a mount that carries no context.

On SELinux-enforcing nodes, FUSE mounts are labeled `fusefs_t`, and
`container_t` processes need the `container-selinux` boolean to use them:

```bash
setsebool -P virt_sandbox_use_fusefs on   # on every node
```

That admits every FUSE filesystem on the node to containers, not one
volume. Clusters that need per-volume labels wait for the follow-up
(PROGRESS, plan 37 close-out, F7): honour a class-wide `context=` mount
option at `NodeStageVolume`, verify it on an enforcing node, then declare
`seLinuxMount: true`.

## Troubleshooting

**Find the pods.** Engine pods are `constellation-engine-<unit>-<node>`
(node-owned, serving mounts) and `constellation-engine-<unit>-controller`
(the controller's, for provisioning and purge), labelled with the pool's
`fs-uuid`:

```bash
kubectl -n constellation-csi get pods -o wide
kubectl -n constellation-csi logs <engine-pod>
kubectl -n constellation-csi logs deploy/constellation-csi-controller -c constellation-csi
kubectl -n constellation-csi logs <node-plugin-pod> -c constellation-csi
```

**An engine's live status** (`node.status`: every mounted volume, the
journal backlog, the cache, the lease, P2P, the version):

```bash
kubectl -n constellation-csi exec <engine-pod> -c engine -- \
    constellation status pool --state-dir /var/lib/constellation/state
```

Standard output is the `node.status` JSON (pipe it to `jq`); a human
summary goes to standard error.
The command finds the engine's control socket through the state
directory's `control.path`.

`pending` (also the first line on standard error) says what is not in S3 yet and
would be lost with the engine's state: `nothing pending`, or what and how many
(its own changes and chunks, changes that another node answered to its clients,
copies it holds for other nodes), or `unknown` if that could not be read. The
numbers are in `unshipped`. A number of the report that could not be read is `null`, never 0,
and `held.not_read` has the error.
`spool.journal_backlog` that keeps growing means the engine cannot ship to
S3 (check `spool.last_ship_error`). `spool.conflicts` above 0 means two
writers raced without a lease and is worth reporting.

**Kept changes of an engine** ([what they are](../reference/features/durability-and-failover.md#kept-changes);
while there are any, the pod and its state stay). A file in the pod goes with the pod,
so `--settled` makes none there. Once you have dealt with a change, save it outside the
pod, and not on this file system. Then remove it with the checksum of the file that you
have:

```bash
E="kubectl -n constellation-csi exec <engine-pod> -c engine -- \
    constellation kept-aside pool --state-dir /var/lib/constellation/state"
$E
$E --settled <id>... --to - > kept.tar
tar -tf kept.tar
sync kept.tar
$E --settled <id>... --saved "$(sha256sum < kept.tar | cut -d' ' -f1)"
```

The daemon makes the archive again and removes the changes only if its checksum is the
same. If it is not, the file is not whole or something changed since: write it again.

**Who did what** (the engine's control audit log, one JSON line per call,
naming the caller and the PV it was about):

```bash
kubectl -n constellation-csi exec <engine-pod> -c engine -- \
    tail -n 20 /var/lib/constellation/state/control-audit.jsonl
```

The node plugin appears as `"kind":"service","label":"csi-node-plugin"`,
the controller as `csi-controller`, and `"on_behalf_of":"pvc-…"` names the
volume. A refused credential rotation is there too, with the parameters'
digest withheld.

**A volume's health** (what kubelet would get from `NodeGetVolumeHealth`),
asked of the node plugin on the node that stages it:

```bash
kubectl -n constellation-csi exec <node-plugin-pod> -c constellation-csi -- \
    constellation-csi --endpoint unix:///csi/csi.sock --volume-health <volume-handle>
```

`DATA_LOSS` / `VolumeRemoved` means the volume's directory or record is
gone (step 9).

A controller-owned engine pod keeps its state in an `emptyDir`. An eviction,
a `kubectl drain` or a `kubectl delete pod` does not ask the controller: the
engine gets `SIGTERM` and up to 10 minutes to ship what it holds, and there is
no `preStop` hook or disruption budget for it. If it cannot ship in that time
(object store unreachable, a hard eviction with no grace period, a lost node),
what only it held is lost, and no event says so.

An engine that ends by itself with changes left exits non-zero, and a killed
one counts as failed too: the pod's `restartPolicy: OnFailure` starts the
container again on the same `emptyDir`, and it ships them. If another node was
the main node (the lease holder), its machine lost power or crashed while the pod ran, and
it has been the main node again since, that container can show old contents, and
it is still started again by itself: see [After a power
cut: which node to start first](../reference/features/durability-and-failover.md#after-a-power-cut-which-node-to-start-first).
That restart does not hold
for a pod that is being deleted: its container is not started again, and its
`emptyDir` goes with it. Before you delete a controller's engine pod by hand,
check that the command below says `nothing pending`.

**Before `helm uninstall` or deleting the namespace:** the controller's engine
pods are removed by Kubernetes without leaving their pools, and their
`emptyDir`s go with them. First stop the workloads that use the volumes, then look
at every engine of each pool, the controller's and the nodes':

```bash
kubectl -n constellation-csi exec <controller-engine-pod> -c engine -- \
    constellation status pool --state-dir /var/lib/constellation/state
```

The object store must be reachable, and every engine of the pool must say
`nothing pending`. (`spool` is not enough: it does not show the changes that
another node answered, nor the copies held for other nodes.) The chart has no
hook that does this for you. If the `status` of an engine begins with "this node
cannot follow the log", stop: do not uninstall, keep its folder and report it
([what it means](../reference/features/durability-and-failover.md#a-node-that-cannot-follow-the-log)).

**Upgrading over engines whose leave does not wait** for the copies they hold for
other nodes: their pool's controller pod is kept, and its event says so. Stop the
pool's workloads, check as above, then run the force command the event gives.

**Engines that nobody retires.** Drain a machine before you remove it: its
engines then leave their pools by themselves. An engine's record stays in the
pool's registry, and the controller only reports it, when nothing confirms that
the engine ended and holds nothing:

- the machine of a node's engine was removed without a drain (its disk may hold
  changes that are not in the bucket), or the engine is another cluster's on the
  same pool;
- a controller's engine pod was deleted with `--force`, its machine was cut off or
  lost, or it ended while no controller ran. Such an engine may still run, reach
  the bucket and hold changes that it has not shipped;
- the kubelet does not run under its own name, but as part of a program that also
  runs the control plane. The controller can then not tell who ended a pod, and
  reports every earlier engine.

What a record that stays costs: a pool with one live node does not count as a
single-node pool, so its changes are confirmed through the bucket instead of the
node's own disk. That is slower, and waits while the bucket cannot be reached.

If the machine can come back, let it, and drain it. If the machine, or the
process, is gone for good, retire the engine from any mount of the pool, with the
id the event gives:

```bash
constellation leave <target> --node-id <id>
```

This gives up every change that only that engine held, also those that a program
was told were saved. If the engine still runs, it is refused from then on and
loses what it has not shipped: make sure that its process is dead first.

**Common failures:**

| Symptom | Cause |
|---|---|
| PVC `Pending`, `ProvisioningFailed … forbidden` | The provisioner Secret is not in the release namespace |
| `… InvalidArgument … parameter` | A typo in a class parameter; the message names the key |
| `… InvalidArgument` on a clone or restore | The class names another pool, shard count or layout (step 7) |
| Pod `ContainerCreating`, `MountVolume.MountDevice failed … UNAVAILABLE` | The engine pod is not ready: its image pull, or credentials it has not got. `kubectl describe` the engine pod; with `static-ephemeral`, name the Secret as the node-publish secret too |
| Engine pod waiting, log says the credentials were refused | Wrong key pair or passphrase in the Secret. The pod keeps waiting and never starts on bad credentials |
| `kubectl drain` waits on engine pods | Expected while their volumes are still mounted: the workload pods go first, then the node plugin removes the idle engine pods (`node.drain.*`) |
| A volume stays attached to a node after its pods are gone, the node plugin's and the kubelet's logs say `not unmounted: engine pod … did not confirm that no writes would be lost`, or `unmounted, but engine pod …` | The engine holds writes of a failed `close()` that it cannot publish, or it cannot be asked. Kubelet tries again without a time limit, and each try publishes what it can. See "A volume that is not unstaged" below |
| Node plugin logs `no engine runs on this node identity, and it holds ...` | An engine ended with changes that are not in the bucket (killed during its leave, for example), and its pod is gone. The line names the node number and the counts, on each idle-GC pass. Its state is in place under `<hostRoot>/node-identity/` and nothing is lost: the next pod on that node that uses the volume starts the engine on it, which ships what can be shipped. If none will, keep the folder `<hostRoot>/node-identity/<unit>`, copy all of it to another disk before you remove the node, and [report it](operations/stuck-changes.md). If the line says `it may have left`, the engine ended while it was being retired, and nobody knows yet whether it was. The state then stays in `.leaving-<unit>`: no engine starts on it, and the plugin does not settle it, so it stays there until you act. Do the same: keep the folder, copy it, and report it |
| Node plugin logs `the spent node identity ... is kept` | The retired engine's state dir (under `<hostRoot>/node-identity/`) holds changes that are not in the bucket (also [kept changes](../reference/features/durability-and-failover.md#kept-changes), which nothing ships, and operations [set aside](../reference/features/write-path-hygiene.md), which nothing runs again), or cannot be read. The plugin deletes it only once it reads as holding nothing (looked at again on each idle-GC pass); delete it by hand only if that data may be lost |
| A controller-owned engine pod stays after a delete, annotation `constellation.replicix.com/deletion-blocked` and event `DeletionBlocked` | The pod is deleted only once its engine is confirmed to have left the pool and to hold nothing, and it has not: the leave was refused, timed out or could not be asked, may still be running, or the engine holds changes the bucket does not have, its own or copies for other nodes. The event gives the reason. The controller asks again with back-off (every 10 seconds while a leave may be running; requests for that pool wait or fail meanwhile). Usually the object store has to be reachable again, or an epoch or another node's claim has to end. There is no time limit. To delete the pod and lose what only it holds, run the command the event gives: `kubectl -n <namespace> annotate --overwrite pod <pod> constellation.replicix.com/force-delete=discard-unshipped:<pod uid>/<block id>`. It answers that block only, takes effect at the next look (within 5 minutes), and is withdrawn with the block if a request uses the pod first |
| A controller-owned engine pod restarts, its log says the node `has left the cluster` or `is retired` | The engine left, or was retired, and its container started again. If it says its store holds nothing, the controller replaces the pod at the next request for that pool. Otherwise the pod is kept and requests for the pool fail; the event gives what it holds and the force command above |
| Node plugin warns `the engine pod did not leave the registry` or `cannot ask its engine` | The same for a node's engine pod, whose state is on the node's disk: the pod and its node identity are kept and it is asked again on each idle-GC pass. Fix what the message names. A pod that never answers is removed only if its state reads as holding nothing that is not in the bucket |
| Event `UnvouchedNodes` and annotation `constellation.replicix.com/unvouched-nodes` on a controller-owned engine pod | The pool's registry has engines that are not connected and that nothing here knows to have ended. See "Engines that nobody retires" below |
| Deleted volumes' space comes back late | The purge worker empties `/.trash` every `purge.interval` after `purge.grace`, within `purge.opsPerSecond` / `bytesPerSecond`, then bucket GC reclaims the chunks |

**A volume that is not unstaged.** Go by the reason in the message:

- It names files: usually the object store has to be reachable again, or a quota
  is full. If a file's old content cannot be read, delete, empty or rewrite the
  file, from a pod on the same node (its writes are only there).
- It says `still trying to publish`: wait, the engine is at work on the files it
  names.
- To give these writes up, unmount this one volume in its engine. The next retry
  fails once with the names of the files that lost writes, the one after it
  unstages the volume:

  ```bash
  kubectl -n constellation-csi exec <engine-pod> -c engine -- \
      constellation umount pool:/volumes/<pv> --force \
      --state-dir /var/lib/constellation/state
  ```
- The engine pod does not answer: restart it (`kubectl delete pod`; its container
  is killed after 10 minutes at most). Writes of failed closes do not outlive the
  engine, so they are lost; what was published is on the node's disk and ships
  later. The mount is dead then, and the next retry goes on.
- The engine pod is gone for good, but the mount still looks served: its process
  still runs on the node, or the mount hangs. On the node, end the process, or run
  `umount -l <staging path>` (the path is in the kubelet's log). The next retry
  goes on, and the same writes are lost.

- It begins with `unmounted, but`: the engine still publishes the last writes, is
  being upgraded, or does not answer. Wait; if it does not answer, restart its pod
  as above.
- The pod hangs in `Terminating`: make sure that its process is dead on the node,
  then `kubectl delete pod --force`.

A volume whose engine pod is gone, and whose mount is dead, needs nobody: it is
unstaged at the second try.

The unstage does not pass over a loss, except for a volume that the plugin has no
record of (its state directory was lost): it unmounts that one, and its log says
that no engine was asked. If a volume lost writes all the same (its
mount had died), it fails once with `DATA_LOSS` and the names of the files. If the
engine that served the volume is gone, or has restarted, it fails once and says
that it does not know; that engine's log names the files, if there were any. Then
kubelet's retry succeeds. A volume whose mount died and that is staged again says
a known loss in the same way; if its engine is gone, only the plugin's and that
engine's logs do.
