# Changelog

## Unreleased

### Added

- Exercise full simulation with best-estimate, bootstrap and jackknife catalogs. Compare repeat runs with six-event CSV baselines and check missing inputs and invalid configuration.

- Document seven HMS actions and add an offline basin and control file regression for native and image runs.
- Log startup, action and completion context with configurable verbosity.

### Changed

- Update the Go SDK to 7fa12ab571fd and use `CC_FSB_ROOT_PATH` for mounted payloads.
- Remove the bundled array backend and use SDK metadata and multidimensional array interfaces for full-simulation seeds. JSON seed inputs remain supported. Blocks require JSON and results use CSV.

- Build with Go 1.27.5 and run the production command as UID 65532. Check mounted output permissions before upgrading.
- Exit nonzero on reported initialization and action failures, including failed location and simulation CSV writes.

### Fixed

- Run Linux simulation image tests as the host user so they can compare owner-only CSV outputs.

- Install pkg-config in development and builder images and check GDAL discovery before compiling.

- Read and write relative filesystem data sources under their configured root and close S3 readers.
- Reject out-of-range basin counts before random selection.
