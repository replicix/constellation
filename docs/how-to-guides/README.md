# How-to guides

Goal-oriented directions for a specific task or problem.

## Operations

- [Deploy as a Kubernetes CSI driver](kubernetes-csi.md) — the Helm chart, pool vs dedicated classes, sharding, static provisioning, mounting a pool by hand, upgrades, troubleshooting
- [Enable P2P relays](operations/enable-p2p-relays.md) — public or self-hosted iroh relays for NAT / no-shared-L3 fleets
- [Run a self-hosted iroh relay](operations/run-iroh-relay.md) — build and operate `iroh-relay` for Constellation
- [Use a custom S3 endpoint](operations/use-custom-s3-endpoint.md) — floci / Localstack-style daemon on another host, create bucket, mount
- [Run a shared cache workload](operations/shared-cache-workload.md) — node-local staging and atomic Publish
- [Diagnose lease thrash](operations/diagnose-lease-thrash.md) — forwarding counters, handoff logs, placement
- [Restore a node's state directory](operations/restore-a-state-directory.md) — what a restored copy keeps and loses, and what never to do (two live copies, memory snapshots)
- [When changes or contents are stuck](operations/stuck-changes.md) — what to keep and save instead of giving anything up
- [Enable remote support](operations/enable-remote-support.md) — arm a node for a support session, choose `ro`/`rw`, end it

## Development

- [Testing](development/TESTING.md) — test lanes, harness, compliance suites
- [Run a chaos soak](development/run-chaos-soak.md) — multi-node conflict stress over TCP
- [Releasing](development/RELEASING.md) — tag, build artifacts, publish checklist
- [Run a support session](development/run-a-support-session.md) — support-engineer side: collect bundles, interactive REPL, repair rules
