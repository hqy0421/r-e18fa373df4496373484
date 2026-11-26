# Changelog

All notable changes to this project will be documented in this file.
Format loosely follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Per-write durable confirmation. PUT/DELETE/BATCH now carry a u8 flags
  prefix on the wire; bit 0 (`FlagDurable`, `0x01`) asks the server to
  sync the holding segment before acknowledging. Unknown flag bits are
  rejected as `BAD_REQUEST` rather than ignored.
- Engine `PutSync` / `DeleteSync` / `BatchPutSync` alongside the existing
  default-confirmation APIs. A mixed burst shares one group-commit sync;
  bursts with no durable request perform no additional fsync.
- New failure status `DURABILITY_UNCERTAIN` (`0x06`) and engine sentinel
  `ErrDurabilityUncertain`: a post-append sync failure leaves the write
  visible but reports unknown durability to the durable requester,
  never a false success; default-confirmation peers in the same burst
  keep their page-cache confirmation.
- Go client `PutSync` / `DeleteSync` / `BatchSync` and
  `client.ErrDurabilityUncertain` (wraps the `*wire.RemoteError`).
- CLI `--durable` flag on `put`, `delete`, `batch`; new exit code `6`
  for `DURABILITY_UNCERTAIN`.

### Changed
- Wire bodies for PUT/DELETE/BATCH gain a leading flags byte, so
  flagless pre-change clients are rejected at decode (`ProtocolError`).
  No on-disk record format change.

## [0.1.0] - 2026-05-28

Initial public release.

### Added
- Bitcask-style storage engine: append-only segments, in-memory keydir,
  manifest + hint files, single-writer with group commit, background
  compaction.
- Length-prefixed binary wire protocol (see `docs/SPEC.md`). Supported
  ops: `PING`, `PUT`, `GET`, `DELETE`, `BATCH`, `READKEYRANGE`, `STATS`.
- TCP server (`little-db serve`) with bounded range-scan concurrency
  and structured `slog` logging (`--log-level`, `--log-format`).
- Pure-stdlib Go client library (`internal/client`).
- `little-db` CLI with subcommands: `serve`, `ping`, `put`, `get`,
  `delete`, `batch`, `range`, `stats`. See `docs/cli.md`.
- Test fixtures under `testdata/` and a generator script for bulk
  NDJSON inputs.

[Unreleased]: https://github.com/codeekage/little-db/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/codeekage/little-db/releases/tag/v0.1.0
