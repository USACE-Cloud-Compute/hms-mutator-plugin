# HMS Mutator standards review

Reviewed the proposed [Cloud Compute standards](https://github.com/USACE-Cloud-Compute/cc-standards/blob/cc50e8b/standards.md)
and [styles](https://github.com/USACE-Cloud-Compute/cc-standards/blob/cc50e8b/styles.md)
at `cc50e8b`. No adopted revision was found in this clone.

| Draft guidance | Evidence and open work |
| --- | --- |
| STD-DOC-001, 002, 007 | README covers the seven dispatch cases. All seven actions have synthetic filesystem examples. |
| STD-WIRE-001 to 005 | The draft requires all four payload collections. SDK 7fa12ab571fd accepts omitted slices. The draft action schema requires name and allows type to be omitted. This dispatcher needs type, while SDK RunActions uses name. The example supplies both. |
| STD-PLG-020 to 024 | Plugin progress uses JSON with execution context. Example tests check stdout and level filtering. SDK fatal attribute getters still need review. |
| STD-PLG-030 to 036 | Multi-stage Ubuntu build, UID/GID 65532 and offline examples. Verify published OCI labels, job permissions, network requirements and representative resource use before rollout. |
| STD-TST-001 to 006 | All five packages use synthetic inputs. HMS tests check exact grid, meteorology, uncertainty and control bytes. See [baseline notes](testdata/README.md) for density tolerances. Changed-line coverage remains unverified. |

## Before changing a registered image

No deployed registration was available for this review. Keep each job on its
known working digest until its owner has checked these items against a
sanitized payload and a representative model. Record the previous digest for
rollback and compare results in a separate output directory.

1. **Resolve the exact image.** Inspect the reference from the registration
   with `docker buildx imagetools inspect "$IMAGE"`. Record the digest, target
   platform and source revision. The [release workflow](.github/workflows/build-push-ghcr.yml)
   combines architectures under `latest`. On December 17, 2026, GHCR listed
   Linux AMD64 and ARM64 for `ghcr.io/usace-cloud-compute/hms-mutator-plugin:latest`.
   Both `1.0.4-amd64` and `1.0.4-arm64` resolved. The unsuffixed `1.0.4` did
   not resolve. Verify the candidate's OCI title, source, revision, creation
   time and license on each platform.
2. **Check filesystem configuration.** The SDK changed from `cac3686e146b`
   in [v1.0.4](https://github.com/USACE-Cloud-Compute/hms-mutator-plugin/tree/v1.0.4)
   to `7fa12ab571fd`. For the default profile, replace `FSB_ROOT_PATH` with
   `CC_FSB_ROOT_PATH`. Verify the [payload location and store roots](README.md#payload-and-stores)
   independently. Preserve the ordered actions and provide matching `name` and `type`.
3. **Identify TileDB dependencies.** The old image registered `TILEDB` and
   selected TileDB output for a simulation store named `store`. The current
   [simulation](actions/full_simulation_sst.go) always writes event CSV.
   Check the downstream reader, event ordering and [JSON blocks](utils/blocks.go)
   at `paths.default`. For [seeds](utils/seeds.go), verify the JSON fallback
   or test a separately registered array backend with real metadata. The
   in-memory array test checks column order, exact integers, dataset selection
   and truncated data. No array backend ships here.
4. **Replay spatial jobs.** Verify both OGR drivers with `ogrinfo --formats`.
   Omitted `transposition_domain_driver` and `watershed_domain_driver` each
   default to `GPKG`. Set `GeoJSON` independently for each JSON input.
   Compare the model files and coordinates using the reviewed tolerances.
5. **Check the execution environment.** Follow the [mount instructions](README.md#build-and-verify).
   Verify access from the downstream UID, temporary space and required store
   endpoints. Measure peak memory, CPU and disk on representative jobs before
   assigning memory and vCPU headroom. Check that a missing input produces a
   nonzero exit and an operation-specific error without exposing job data.

## Trinity compatibility

The [Trinity plugin definition](https://github.com/USACE-Cloud-Compute/cc-home/blob/a3f97822cbcd15025dc16b36a4ea675c6dfdeb66/tutorials/FFRD/trinity/local/common/hms-mutator-plugin-manifest.json)
selects `FFRD-HMS-MUTATOR` with `latest`, `vcpu=2` and `memory=3500`.
Publishing a new manifest can change the image on the next pull. The observed
index digest was `sha256:3b5d1e8be8d152b3f2b3ca2c3fc2beb7f7f0363f417d11daf19146c569f67428`.
Confirm the actual registration and running digest before publication.

The [6b simulation manifest](https://github.com/USACE-Cloud-Compute/cc-home/blob/a3f97822cbcd15025dc16b36a4ea675c6dfdeb66/tutorials/FFRD/trinity/local/6b-hms-mutator-full-sim-sst/compute-manifest.json)
uses the FFRD S3 store, JSON seeds and blocks and a `storms.csv` output.
It has no direct TileDB dependency. An offline AMD64 replay kept the
action-level sources, `storms` output name, per-storm fishnets and omitted
sampling settings. It substituted filesystem paths, synthetic catalog files,
dates and basin parameters from the [simulation example](examples/full_simulation_sst/payload).
Copying each storm type's fishnet to the corresponding storm basename with
a `.csv` extension exercised lookup by name. The defaults were `best_estimate`
and `realization`. All six events matched the expected CSV byte for byte.
Verify manifest expansion, S3 listing and writes, downstream consumption and
resource use with the actual Trinity data before deployment.

## Verification at 30c99dd

The Linux AMD64 builder passed two offline shuffled runs across all five
packages with Go 1.27.5, GDAL 3.8.4 and `HMS_TEST_GPKG=1`, including mixed
drivers. Vet passed. Fixture hashes were stable and a disposable control
file mismatch failed as expected. See [reproduction commands](README.md#build-and-verify).

Both the AMD64 and emulated ARM64 production images passed all seven offline
examples, including log filtering and failure cases. Native ARM64 performance
remains unmeasured. On AMD64, with separate read-only payload and input
mounts and a writable tmpfs, UID 65532 wrote a mode `0600` CSV matching
[best_estimate.csv](testdata/golden/best_estimate.csv). That single synthetic
container run used 61,935,616 bytes peak memory and 94,546 microseconds of
CPU including the shell and file checks. Production sizing remains open.

The [PR #9 run](https://github.com/USACE-Cloud-Compute/hms-mutator-plugin/actions/runs/50082702691)
and [main run](https://github.com/USACE-Cloud-Compute/hms-mutator-plugin/actions/runs/50084699836)
passed. The [workflow](.github/workflows/go.yml) reserves the full suite and
vet for manual dispatch. A [failed PR run](https://github.com/USACE-Cloud-Compute/hms-mutator-plugin/actions/runs/49953743302)
predates the current workflow. On December 17, 2026, GitHub reported
`main` as unprotected and no submitted PR #9 reviews. None of PRs #1–9
changed only Markdown. Verify a documentation-only run, failure
handling on the current workflow, reviewer availability and effective rules
before proposing required checks.
