# Changelog

<!-- markdownlint-disable MD013 -->

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.0] - 2026-12-12

### Fixed

- Accept Caddy duration syntax for duration options, including `d` for 24-hour days across `ttl`, stale modes, timeouts, and `status_ttl` (`y` remains unsupported)

### Changed

- Document decimal SI versus binary IEC size suffixes and correct documented defaults/examples to `64MiB`, `1GiB`, and `16KiB`
- Consolidate automated release preparation and tagging into the single `Tag release` workflow and remove the separate `Prepare release` workflow

## [1.3.0] - 2026-12-03

### Added

- Default directive order for `fastcache` (after `templates`, ahead of `invoke`/`handle`/`route` and the terminal handlers), so the Caddyfile needs no explicit `order` or `route` wrapper

### Security

- Removed vulnerable transitive dependency `github.com/go-jose/go-jose/v3` (GHSA-mgcc-cww5-fp2q / CVE-2026-116587, GHSA-4w3g-jfj2-cw2q / CVE-2026-116585, GHSA-vvm8-gf78-28g4 / CVE-2026-116586) by upgrading `go.step.sm/crypto` to v0.92.1, `smallstep/cli-utils` to v0.13.0, and `smallstep/certificates` to v0.30.3-0.20261202122749-0626075584ac; `github.com/go-jose/go-jose/v4` upgraded to v4.1.9

### Changed

- Bump `github.com/caddyserver/caddy/v2` from v2.11.7 to v2.11.9
- Bump `golang.org/x/net` from v0.60.0 to v0.63.0

## [1.2.0] - 2026-11-12

### Security

- Added `SECURITY_MODEL.md` documenting the threat model
- Only invalidate same-origin `Location`/`Content-Location` targets on writes (RFC 9111 §4.4)

### Changed

- Include request scheme in the default cache key
- Track purge generations per base key so unrelated purges don't abort fills
- Apply storability checks to 304 merges
- Bump `github.com/caddyserver/caddy/v2` from v2.11.7 to v2.11.9

## [1.1.0] - 2026-11-11

### Changed

- Bump `github.com/klauspost/compress` to v1.20.2
- Bump `golang.org/x/net` from v0.60.0 to v0.62.0

## [1.0.10] - 2026-11-02

### Added

- Comprehensive godoc comments for the FastCache handler and admin API module

## [1.0.9] - 2026-11-02

No changes; same commit as v1.0.8.

## [1.0.8] - 2026-11-02

### Added

- Implement `caddy.Validator` to catch configuration errors at adapt time instead of runtime

## [1.0.7] - 2026-11-01

### Changed

- Optimize cache file I/O with fast-path directory creation and pooled sendfile buffers
- Pass timestamp from lookup to `serveEntry` to avoid redundant `time.Now()` calls
- Simplify goroutine spawning with `errgroup.Group.Go` helper

## [1.0.6] - 2026-10-31

### Added

- `lock_timeout` configuration option and detached fill mechanism for client disconnections

### Fixed

- Prevent double-counting dropped files in rebuild accounting

### Changed

- Improve error handling and logging throughout cache operations

## [1.0.5] - 2026-10-31

### Fixed

- Concurrent map access in stale-while-revalidate by cloning the vars map

## [1.0.4] - 2026-10-30

### Added

- `status_ttl` configuration option for per-status freshness caps

## [1.0.3] - 2026-10-30

### Added

- `name` configuration option for metric label scoping
- Structured logging throughout cache operations
- Grafana dashboard screenshot in documentation
- Build instructions for integrating fastcache with Caddy

## [0.0.1] - 2026-10-29

### Added

- Initial import: Caddy file-cache HTTP handler module
- README examples section with configuration patterns
- CI workflow, code coverage reporting, and comprehensive test coverage
- Documentation for PURGE racing, 304 merge conditions, and header handling

[Unreleased]: https://github.com/frontyard/fastcache/compare/v1.4.0...HEAD
[1.4.0]: https://github.com/frontyard/fastcache/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/frontyard/fastcache/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/frontyard/fastcache/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/frontyard/fastcache/compare/v1.0.10...v1.1.0
[1.0.10]: https://github.com/frontyard/fastcache/compare/v1.0.9...v1.0.10
[1.0.9]: https://github.com/frontyard/fastcache/compare/v1.0.8...v1.0.9
[1.0.8]: https://github.com/frontyard/fastcache/compare/v1.0.7...v1.0.8
[1.0.7]: https://github.com/frontyard/fastcache/compare/v1.0.6...v1.0.7
[1.0.6]: https://github.com/frontyard/fastcache/compare/v1.0.5...v1.0.6
[1.0.5]: https://github.com/frontyard/fastcache/compare/v1.0.4...v1.0.5
[1.0.4]: https://github.com/frontyard/fastcache/compare/v1.0.3...v1.0.4
[1.0.3]: https://github.com/frontyard/fastcache/compare/v0.0.1...v1.0.3
[0.0.1]: https://github.com/frontyard/fastcache/releases/tag/v0.0.1
