# Building the image

**Status:** `Verified` 2026-11-25. Next action: replace the placeholder digest in `aegis-gitops` with the real identifier.

```bash
docker build --platform linux/arm64 -t aegis-shipment:local .
docker images aegis-shipment:local --format '{{.Size}}'   # 70MB
```

Multi-stage: `rust:1.97-bookworm` pinned by digest, then
`gcr.io/distroless/cc-debian12:nonroot` pinned by digest. No shell in the final
image, no protoc, uid 65532 to match the manifest's `runAsUser`.

## Getting it into the local cluster

The `aegis` k3d cluster has **no registry attached**, so `k3d image import` is
the only route:

```bash
k3d image import aegis-shipment:local -c aegis
```

With `k3d image import` and no registry push there is **no `RepoDigest`**. A
digest is assigned by a registry on push; an imported image is referenced by
name and resolved from the node's image store. `docker inspect --format
'{{index .RepoDigests 0}}'` returns empty for a local-only image, and inventing
a digest would be a lie. The image is therefore referenced as
`aegis-shipment:local` with `imagePullPolicy: IfNotPresent` for local
verification, and a real digest only appears once an image is pushed somewhere.

## Probes

This image serves **gRPC only**. It has no HTTP listener, so an `httpGet` probe
cannot work against it. Use gRPC health probes: `tonic-health` registers the
standard `grpc.health.v1.Health` service in `crates/server/src/main.rs`.

## On AWS

A real ECR push assigns the digest that belongs in `aegis-gitops`:

```bash
docker tag aegis-shipment:local "$ECR/aegis-shipment:$GIT_SHA"
docker push "$ECR/aegis-shipment:$GIT_SHA"
docker inspect --format '{{index .RepoDigests 0}}' "$ECR/aegis-shipment:$GIT_SHA"
```

Signing is **Deferred, not implemented**. `cosign` is absent, so no signature
exists and admission cannot verify one.
