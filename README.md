# HMS Mutator

This Cloud Compute **Plugin** prepares HEC-HMS basin, control and storm inputs.
It can also generate candidate storm locations and a simulation event table for
HMS Runner. It does not execute HEC-HMS. See the [MIT license](LICENSE).

**Upgrading from v1.0.4?** Check the [release checklist](standards.md#before-changing-a-registered-image)
before switching images. The filesystem environment variable changed, the
image no longer registers TileDB, and full simulation now writes CSV for
every store name.

## Run locally without credentials

From the repository root in Bash, build the production image and run the
[synthetic basin example](examples/select_random_basin/payload).

```bash
docker build -f Dockerfile.prod -t hms-mutator-plugin:local .
cd examples
docker run --rm --network=none --user "$(id -u):$(id -g)" \
  --env-file .env-mnt -v "${PWD}:/model" hms-mutator-plugin:local
cmp inputs/basins/0.basin output/selected.basin
cmp ../testdata/golden/selected.control output/selected.control
cd ..
```

On Docker Desktop with PowerShell run this from the repository root after building.

```powershell
Set-Location examples
docker run --rm --network=none --env-file .env-mnt -v "${PWD}:/model" hms-mutator-plugin:local
Get-Content output/selected.control
Set-Location ..
```

The only available basin is 0. The control start moves three hours from
31 December 2020 at 22:00 to 1 January 2021 at 01:00. The fixture tests file
mutation only. Preserve the CRLF delimiters in HMS control files. Runs replace
the two files in the ignored `examples/output/` directory.

## Reproduce a full simulation

From the repository root after building the image, run this Bash example.
The action reads storm filenames, two fishnets, seasonal distributions, seeds
and blocks. The empty DSS files model a catalog listing. No HMS run is needed.

```bash
cd examples
mkdir -p output
docker run --rm --network=none --user "$(id -u):$(id -g)" \
  --env-file .env-mnt -e CC_PAYLOAD_ID=full_simulation_sst -e TZ=UTC \
  -v "${PWD}:/model" hms-mutator-plugin:local
cmp output/best_estimate.csv ../testdata/golden/best_estimate.csv
cd ..
```

Each payload writes six events. Change the payload ID and comparison filename
to run the other methods.

| Payload ID | Output under `examples/output/` |
| --- | --- |
| [full_simulation_sst](examples/full_simulation_sst/payload) | best_estimate.csv |
| [full_simulation_sst-bootstrap](examples/full_simulation_sst-bootstrap/payload) | bootstrap.csv |
| [full_simulation_sst-jackknife](examples/full_simulation_sst-jackknife/payload) | jackknife.csv |

See the [baseline notes](testdata/README.md) for the input layout and sampling assumptions.

For bootstrap sampling, event numbers start at 1. Event N uses seed row
N−1 for both the individual draw and any pool refresh at that event.
Block and realization sampling reuse the pool from their first seeded event.
Earlier images refreshed from the following row. Pin the previous image and
seed file when reproducing historical bootstrap runs.

## Run the spatial examples

Build the image as above. From the repository root in Bash, run the five
payloads against the same [synthetic polygons](examples/inputs/spatial/).

```bash
cd examples
mkdir -p output
for id in single_stochastic_transposition stratified_locations valid_stratified_locations \
          normal_density_locations storm_typed_normal_density_locations
do
  docker run --rm --network=none --user "$(id -u):$(id -g)" \
    --env-file .env-mnt -e CC_PAYLOAD_ID="$id" -v "${PWD}:/model" hms-mutator-plugin:local || exit 1
done
cd ..
```

| Payload | What to inspect under `examples/output/` |
| --- | --- |
| [single_stochastic_transposition](examples/single_stochastic_transposition/payload) | `selected.met` has center (-476.149763, 97.720819) and a -60 minute shift. `selected.grid` points to `data/Storm.dss`. |
| [stratified_locations](examples/stratified_locations/payload) | `centers.csv` has nine candidate centers. |
| [valid_stratified_locations](examples/valid_stratified_locations/payload) | `valid/ST1_demo.csv` retains four placements. |
| [normal_density_locations](examples/normal_density_locations/payload) | `density/all_normal_scramble.csv` contains four points after clipping. |
| [storm_typed_normal_density_locations](examples/storm_typed_normal_density_locations/payload) | `density/ST1.csv` contains the same points for the single storm type. |

The transposition payload first runs basin selection to set a reproducible
control time. The DSS fixture is a copy marker. The plugin copies the bytes
without decoding them. These files are only for testing the mutator.

Set these optional string attributes on the spatial action. Each defaults
independently through the Go SDK, so existing GeoPackage payloads can omit both.

| Action attribute | Input | Default |
| --- | --- | --- |
| `transposition_domain_driver` | `TranspositionRegion` | `GPKG` |
| `watershed_domain_driver` | `WatershedBoundary` | `GPKG` |

The examples set both to `GeoJSON`. For a GeoJSON region and a GeoPackage
watershed, set only `transposition_domain_driver` to `GeoJSON`. Use OGR driver
names available in the image (`ogrinfo --formats`). Each input supplies one
file, so formats requiring companion files are outside this input contract.
An unavailable driver or unreadable file fails the action.

GDAL reads the first vector layer. Use one feature per input, a simple polygon
for the watershed, and the same projected coordinates as the storm centers.
The fixtures use GDAL's GeoJSON CRS extension for EPSG 5070 in metres.
The plugin performs no reprojection. Standard longitude and latitude coordinates
would give different distances. A raster dataset such as a GeoTIFF is a separate
input type and is unnecessary for these five paths.

## Payload and stores

The pinned Go SDK (`7fa12ab571fd`) reads `CC_STORE_TYPE=FS` and loads
`<CC_FSB_ROOT_PATH>/<CC_PAYLOAD_ID>/payload`. [The environment file](examples/.env-mnt)
uses `/model` and `select_random_basin`. The SDK reads `CC_EVENT_IDENTIFIER` as execution context.
The example gets randomness from `seeds.hms-mutator.event_seed` in
[the event file](examples/inputs/event.json), independently of the event identifier.
The payload store's `params.root` separately anchors relative file paths.
Use `paths.default` unless supplying multiple HMS model files.

The local run needs no compute manifest or registration. Existing jobs supply
their own payload ID, store configuration and optional `CC_MANIFEST_ID`.
Keep existing S3 profiles for cloud jobs. The build needs
registry, package and Go module access. Remote jobs need access to their
configured stores. The basin example runs offline after the build.

## Actions in payload order

The dispatcher switches on `actions[].type`. Set `name` and `type` alike.
Use payload-level inputs and outputs for the main dispatcher. Action-level
lookups also search their parent. Keep data source names and case intact.

* **select_random_basin** reads `seeds` and `Input_Basin_Directory`.
  It samples an integer from zero through `maxBasinId - 1` and reads that
  numbered pair with `basinExtension` and `controlExtension` (no leading dot).
  It writes `targetBasinFileName` and `targetControlFileName` with those extensions
  under `Output_Basin_Directory`. Set `updateStartDateAndTime` to the string
  `"true"` or `"false"`. The optional integer `startDateAndTimeOffset` is in hours
  and defaults to zero. Run this first to pass the control start to the next action.
* **single_stochastic_transposition** uses the most recent selected control time
  or the plugin start time. Supply `seeds`, `HMS Model` (.grid and .met paths),
  `TranspositionRegion`, `WatershedBoundary` and `DSS Grid Cache` (include the
  separator before the storm path). Outputs are `Storm DSS File`, `Grid File`
  and `Met File`. Defaults are `bootstrap_catalog="false"`,
  `bootstrap_catalog_length` equal to the number of events, `normalize="true"`
  and `start_time_offset=0`.
* **stratified_locations** writes candidate coordinates to `Locations` and
  per-storm .grid files beside `GridFile`.
* **valid_stratified_locations** writes storm CSVs and `AllStormsAllLocations.csv`
  under the payload output `ValidLocations`. Each storm CSV lists only accepted
  coordinates. The aggregate includes one row per storm and candidate center
  in a seeded shuffle. Its `IsValid` column marks accepted placements as
  `true` and rejected placements as `false`. Allow memory and disk space for
  the number of storms multiplied by the number of candidate centers.
* **normal_density_locations** writes `all_normal_scramble.csv` under `Locations`.
  Supply `radius`, `alpha`, `count` and `seed`.
* **storm_typed_normal_density_locations** takes the same density settings plus
  a `stormTypes` string array and writes one CSV per type under `Locations`.
* **full_simulation_sst** combines storms, fishnets, seasonality, basin scenarios,
  seeds and blocks into the output named by `output_data_source`.
  Every output store name selects event CSV. Create the parent directory first for a filesystem CSV.
  Set `por_start_date` and `por_end_date` as YYYYMMDD, `storms_directory`,
  `storms_store`, `fishnet_directory`, `fishnet_store`, `fishnet_type_or_name`,
  `storm_type_seasonality_distribution_directory`,
  `storm_type_seasonality_distribution_store`, `basin_root_directory`, `basin_name`,
  `calibration_event_names`, `seed_datasource_key` and `blocks_datasource_key`.
  Defaults are `sampling_method=best_estimate` and `sampling_level=realization`.
  Blocks are a JSON array at `paths.default`. For seed inputs, a registered
  session implementing both `cc.MetadataStore` and `cc.MultiDimensionalArrayStore`
  takes precedence. It supplies `seed_columns` metadata and an event-by-plugin
  array at `data_paths.default` (default `seeds`). The reader selects the
  `hms-mutator` column for `realization_seed`, `block_seed` and `event_seed`.
  Other sessions use a JSON array at `paths.default` with one object per event
  in the basin example format. The image bundles no array backend.
  See the [sampling notes](actions/full_simulation_sst.md).

All four location actions require `HMS Model` (.grid with storm centers),
`TranspositionRegion` and `WatershedBoundary` as vector inputs, numeric `spacing`
and `acceptance_threshold`. See [location generation](actions/stratifiedlocations.md).

## Build and verify

Use Go 1.27 or newer with CGO, a C/C++ toolchain, `pkg-config`, GDAL headers
and shared libraries. [Dockerfile.dev](Dockerfile.dev) supplies these for the
dev container. The release workflow builds `Dockerfile`, kept identical to
`Dockerfile.prod`. Both run `/app/hms-mutator` on Ubuntu 24.04.
The default UID/GID is 65532. Grant write access to output mounts, `/data`
and `/app/data` for model jobs. Spatial actions also need a writable temporary directory. Size memory and disk for the grid catalog,
DSS files and generated coordinates. Production resource use is unmeasured.

For a read-only model mount, create the `output` directory in the source
before mounting it and mount a separate writable directory at `/model/output`.
Alternatively mount the payload directory and `inputs` separately as read-only.
Simulation CSV files use mode `0600` on Linux. Check the downstream reader's
UID as well as the writer's access.

Run the HMS file tests with Go alone, without GDAL or private model data.

```bash
go test -mod=readonly -count=1 -shuffle=on ./hms
```

Run the full suite and vet in the Linux builder. The builder includes GDAL and
ogr2ogr for GeoPackage and mixed-driver tests. Run the production image checks
from the host with Go and Docker.

```bash
docker build --target builder -t hms-builder .
docker run --rm --network=none -e HMS_TEST_GPKG=1 hms-builder go test -mod=readonly -count=1 -shuffle=on ./...
docker run --rm --network=none hms-builder go vet ./...
docker build -f Dockerfile.prod -t hms-mutator-plugin:ci .
HMS_TEST_IMAGE=hms-mutator-plugin:ci go test -mod=readonly -count=1 -shuffle=on examples_test.go
```

The image test only needs Go and Docker on the host. Both variants run isolated
copies twice, check log filtering and exercise missing seeds and malformed JSON.
`CC_LOGGING_LEVEL` defaults to INFO. The plugin writes one JSON record per
line to stdout with `plugin`, `payload_id` and `event`. At INFO, fishnet
generation and single-storm transposition log `storm_name`, `x` and `y`.
Fishnet records include the EPSG code. Transposed coordinates use the
transposition region's coordinate system. When basin selection adjusts the
control file, INFO records `original_start`, `hours_added` and `new_start`
using the HMS date and time format. Set DEBUG for
per-storm placement counts and timings, or ERROR to suppress progress.
Reported action and initialization failures produce a JSON error on stderr
and exit status 1. See [contributing](CONTRIBUTING.md) for manual
model preparation and [standards](standards.md) for outstanding checks.
