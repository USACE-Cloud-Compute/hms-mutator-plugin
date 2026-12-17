# Full simulation baselines

The [synthetic inputs](../examples/inputs/simulation) describe eight catalog
entries from 2010 through 2017. Only the DSS filenames are read. Each of two
storm types has three candidate locations and two equiprobable days of year.
Keep the input CSVs in CRLF format as required by the current parsers.

Each of two realizations has one three-event block. The first event seed is
9007199254740993, which requires exact integer decoding. The three payloads
share inputs and differ only in sampling method and output path.

## Reproduce and review

Run from the root with the development toolchain described in the
[build instructions](../README.md#build-and-verify).

```bash
go test -mod=readonly -count=1 -v -run '^TestSimulationExample$' .
docker build -f Dockerfile.prod -t hms-mutator-plugin:local .
HMS_TEST_IMAGE=hms-mutator-plugin:local go test -count=1 -v -run '^TestSimulationExample$' examples_test.go
```

On Linux the simulation containers use the host test runner's UID and GID
so the runner can read owner-only CSV files. The basin check still exercises
the default image user. Only the temporary output mount is writable.

Each test launches a fresh process per case and compares two independent runs
against the same tracked CSV. The absolute tolerance is zero. All coordinates
are exactly representable fixture values and the plugin selects discrete
entries. The output contract includes row order, filename, coordinate text,
storm type, date and basin path. CSV rows use LF with no final newline.

The [manual runs](../README.md#reproduce-a-full-simulation) write candidates
only under `examples/output/`. Review all six rows before accepting changes.
Events 1 through 3 belong to realization 1 and events 4 through 6 to realization 2.
Check the type against the storm filename and the coordinates against that type's
fishnet. ST1 uses days 60 and 90, ST2 uses 120 and 150. The first best-estimate
event falls on leap day in 2016. Basin paths use the sampled date, with wet
calibration for events 2 and 5 and dry calibration for the rest.

## Provenance and limits

Initial CSVs came from commit `03b014f` with these synthetic fixtures, Go 1.27.5
on Windows amd64, SDK `7fa12ab571fd` and filesapi `bfc7b3fffd15`.
The local verification build used `go build -mod=readonly -o check.exe .`
in a temporary source copy retaining the basin and simulation dispatch cases,
omitting unrelated GDAL code. For each payload ID the producing command was
`./check.exe` with the example FS environment, replacing `/model` in the
payload and environment with the absolute fixture root. CI exercises the
complete Linux binary and production image against these same bytes.

The corrected bootstrap baseline uses the fixtures at `c18967b` with the
one-based event lookup fix. The two realization pools use seed rows 0 and 3
for events 1 and 4. Independent Go random draws over the fixture's water years
select storms from 2014, 2014, 2010, 2012, 2010 and 2012 in order. Rows 1, 2
and 5 changed. Verify with the production image command above on Linux
amd64 using Go 1.27.5 and the pinned modules. The other baselines are unchanged.
Jackknife uses the existing rotating five-water-year exclusion window.
The [boundary test](../actions/full_simulation_sst_test.go) checks event,
block and realization refreshes including a final single-event block.
These cases do not verify real DSS contents or HMS execution.

## Spatial baselines

The [spatial fixtures](../examples/inputs/spatial/) use a square with
coordinates from -2000 to 2000 and a watershed from -600 to 600 on each axis.
The only storm is centered at the origin. Both polygons have feature ID 0.
Negative cases remove the region, replace it with a point, empty the watershed
layer or supply a grid without any storm centers.
No terrain rasters, DSS libraries or external model files are required.

Run these from the repository root in the development environment with GDAL,
then run the production-image check on a host with Docker. The optional
`HMS_TEST_GPKG=1` step uses `ogr2ogr` to convert the two temporary inputs
and assign new feature IDs. The test omits each converted input's driver
attribute to exercise the GPKG default. For stratified locations and single
transposition it also converts each input independently. Mixed and uniform
formats must satisfy the same comparisons. The unknown-driver case must fail
even though the supplied watershed is valid GeoJSON.

```bash
HMS_TEST_GPKG=1 go test -mod=readonly -count=1 -v -run '^TestSpatialExamples$' .
docker build -f Dockerfile.prod -t hms-mutator-plugin:local .
HMS_TEST_IMAGE=hms-mutator-plugin:local go test -count=1 -v -run '^TestSpatialExamples$' examples_test.go
```

[Expected files](golden/spatial/) were derived from the algorithms at
`3916bb5` on Windows amd64 with Go 1.27.5 and go-statistics `029bb81f1048`.
The reference calculation used rectangle bounds and seeded Go draws. Native
GDAL verification uses the pinned dewberry/gdal v0.3.4 binding in the builder.
Run the [spatial examples](../README.md#run-the-spatial-examples) to produce
candidate outputs in `examples/output/`. Never write generated files into
`testdata` during a test.

- The existing 1000 m grid loop increments X before checking containment.
  The accepted X values are -500, 500 and 1500, in that order. Rows descend
  from 1500 to -500. A shifted watershed fits only when both absolute
  offsets are at most 1400 m. This leaves four rows in the per-storm CSV.
  For the single storm in this example, expect the `StormName,X,Y,IsValid`
  header followed by nine data rows in `AllStormsAllLocations.csv`. Four
  rows have `IsValid=true` and five have `IsValid=false`. The aggregate is
  shuffled, so compare the accepted coordinates with [valid.csv](golden/spatial/valid.csv)
  without relying on row order.
- The event seed 42 supplies the second Int63 draw to the transposition RNG.
  The first proposed center fails the watershed check. The second is accepted.
  Check six-decimal HMS text, the normalized DSS path and the one-hour
  difference from the basin control by exact bytes. Grid and met files use CRLF.
- The density seed 1234 supplies its first Int63 draw to the point generator.
  Eight draws with radius 800 and alpha 0.05 leave four points inside the square.
  Compare each ordered X and Y value with absolute tolerance 1e-8 m to allow
  floating-point differences in trigonometry and inverse CDFs. A changed point
  count, non-finite coordinate or reordered row fails. This single-type case
  does not establish multi-type filtering or behavior for off-center storms.
