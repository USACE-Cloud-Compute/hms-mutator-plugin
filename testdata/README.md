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

The tests preserve the current realization-level sampler behavior. Bootstrap
refreshes use `seeds[block_event_start]` while individual draws use
`seeds[event_number-1]`. A refresh at the final event can index past the
seed slice. Review that convention separately before changing expected values.
Jackknife uses the existing rotating five-water-year exclusion window.
These cases do not verify other refresh levels, real DSS contents or HMS execution.
