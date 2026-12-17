# Contributing to HMS Mutator

Follow the [Cloud Compute contribution process](https://github.com/USACE-Cloud-Compute/cc-standards/blob/main/CONTRIBUTING.md).
Start a topic branch from main and include the issue number when available.
Keep wire names, seed types, output paths and action order stable. Update the
[change log](CHANGELOG.md) and run the [plugin regression checks](README.md#build-and-verify).

Run gofmt on changed Go files and `go vet ./...` in the development image.
Run `go test -mod=readonly -count=1 -shuffle=on ./...` only in an isolated
workspace with disposable model data. Legacy tests reference absolute model
paths and can rename storms or write grids. The focused CI job avoids those tests.

The [expected control file](testdata/golden/selected.control) was derived by
hand from the synthetic 2020 year boundary and the CRLF serialization in
`hms/control.go` at `bfd7459`. The basin must match the input byte for byte.
Review the [simulation and spatial baselines](testdata/README.md) separately. Never regenerate expected files in tests.
Request two reviewers for Dockerfile, workflow or contract changes under the
proposed process. Include native, image and CI results separately.
