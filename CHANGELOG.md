# Changelog

## Unreleased

### Removed

- Remove the legacy MinIO sample, planning notes, unused MCA and realization CSV APIs, and unused grid, control and transposition helpers.
- Remove the unused `StormMap` field from `ValidLocationsComputeResult` and stop printing storm centers in `DetermineValidLocationsQuickly`. Both methods still return `AllStormsAllLocations`.

### Added

- Document release checks for jobs upgrading from v1.0.4, including filesystem configuration, TileDB dependencies, image tags and Linux output permissions.

- Replace private model tests with synthetic inputs across all five packages. Run the HMS package in CI and exercise the full shuffled suite and vet on manual workflow runs.
- Move Trinity storm conversion to an explicit tool and launch configured VS Code payloads outside the test suite. Remove unreachable realization CSV parsing while preserving the existing empty result.

- Select OGR drivers independently with `transposition_domain_driver` and `watershed_domain_driver`. Both default to `GPKG`. GeoJSON inputs now require explicit driver selection.

- Cover all five spatial actions with synthetic GeoJSON, fixed seeds and matching GeoPackage checks in the builder.
- Read a single region feature with an arbitrary ID when feature 1 is absent. Keep feature 1 as the preferred lookup for existing catalogs.

- Exercise full simulation with best-estimate, bootstrap and jackknife catalogs. Compare repeat runs with six-event CSV baselines and check missing inputs and invalid configuration.

- Document seven HMS actions and add an offline basin and control file regression for native and image runs.
- Log startup, action and completion context with configurable verbosity.

### Changed

- Update the Go SDK to 7fa12ab571fd and use `CC_FSB_ROOT_PATH` for mounted payloads.
- Remove the bundled array backend and use SDK metadata and multidimensional array interfaces for full-simulation seeds. JSON seed inputs remain supported. Blocks require JSON and results use CSV.

- Build with Go 1.27.5 and run the production command as UID 65532. Check mounted output permissions before upgrading.
- Exit nonzero on reported initialization and action failures, including failed location and simulation CSV writes.

### Fixed

- Log storm names, center coordinates and control start adjustments at INFO. Include the original start, hours added and new start. Honor `CC_LOGGING_LEVEL` for action progress.

- Use the refresh event's own seed when sampling a bootstrap storm pool.
  This changes bootstrap results and prevents a final-event refresh from
  reading past the seed array. Best-estimate and jackknife draws are unchanged.

- Retain every evaluated candidate and its validity flag in
  `AllStormsAllLocations.csv`. Previously, only the last candidate for each storm survived.
- Write the header of `AllStormsAllLocations.csv` on its own line.

- Isolate polygon files by invocation, check for empty layers, and release owned GDAL geometries and data sources after use.

- Run Linux simulation image tests as the host user so they can compare owner-only CSV outputs.

- Install pkg-config in development and builder images and check GDAL discovery before compiling.

- Read and write relative filesystem data sources under their configured root and close S3 readers.
- Reject out-of-range basin counts before random selection.
