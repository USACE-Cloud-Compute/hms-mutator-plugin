# Contributing to HMS Mutator

Follow the [Cloud Compute contribution process](https://github.com/USACE-Cloud-Compute/cc-standards/blob/main/CONTRIBUTING.md).
Start a topic branch from main and include the issue number when available.
Keep wire names, seed types, output paths and action order stable. Update the
[change log](CHANGELOG.md) and run the [plugin regression checks](README.md#build-and-verify).

Run gofmt on changed Go files. Follow the README to run the full suite twice
with shuffling and run vet in the Linux builder. Check that `git diff -- examples testdata`
is empty. Manual workflow runs exercise the full suite and vet while pull requests
retain focused builder checks. Record the image digest and platform for each
release candidate in the [release checklist](standards.md#before-changing-a-registered-image).

### Manual model preparation

The three VS Code payload profiles launch the plugin directly with their configured
environment files. Automated tests never launch these profiles.
Run the Trinity helpers explicitly in a development environment with GDAL.

- `go run tools/storms.go rename STORM_DIR` renames three-part DSS names in place.
  Use a disposable copy. A failure can leave some files renamed.
- `go run tools/storms.go grid INPUT.grid NEW.grid` uses the first configured
  payload action's `storms_store` and `storms_directory`. It assumes the Trinity
  rank occupies bytes 19 through 22 and requires a new output path.

### Baselines

The [expected control file](testdata/golden/selected.control) was derived by
hand from the synthetic 2020 year boundary and the CRLF serialization in
`hms/control.go` at `bfd7459`. The basin must match the input byte for byte.
Review the [simulation and spatial baselines](testdata/README.md) separately. Never regenerate expected files in tests.
Request two reviewers for Dockerfile, workflow or contract changes under the
proposed process. Include native, image and CI results separately.
