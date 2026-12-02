## Unreleased

### Added

- `duckdb_objfs_reader_checkpoint` (default `true`). Set it to `false` to open
  SlateDB readers in `FollowLatest` mode: they write nothing to the bucket and
  skip the checkpoint round trips on every open.

### Fixed

- Match SlateDB 0.18 synchronous transaction creation and use the same
  slatedb-common 0.18 metrics types as SlateDB.

## 0.2.1 - 2026-11-23

### Changed

- Upgrade DuckDB to `v2.0.1`.

# 0.2.0

## Fixed

- Append cache and I/O statistics through DuckDB v2 vector APIs to remove deprecated chunk-setter warnings.
- Preserve frozen-setting diagnostic text when formatting SQL identifiers in DuckDB v2.
- Include the attached-database definition when resolving mapped database paths in DuckDB v2 builds.

## Changed

- Upgrade DuckDB to `v2.0.0` and extension-ci-tools to the latest commit.
- Update static extension registration for v2 C++ unit-test linkage.
- Require C++17 and use constexpr string views for fixed names and the filesystem URI prefix.
- Use DuckDB identifiers for table-function column names and initialization-setting keys.
- Replace deprecated SQL quoting helpers with `SQLString` and `SQLIdentifier`.
- Read SlateDB's async thread count from DuckDB's v2 configuration while retaining the CPU thread count for blocking tasks.
- Annotate filesystem initialization locking with DuckDB's thread-safety utilities.

# 0.1.0

- Initial SlateDB-backed object-storage filesystem release.
