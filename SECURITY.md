# Security policy

Do not report credentials, private connection strings or exploitable protocol
details in a public issue. Once the GitHub repository is online, use its
private security advisory channel for vulnerability reports.

Please include the affected version, Rust toolchain, feature flags and a
minimal sanitized reproduction. Secrets accidentally committed to a branch or
history must be revoked immediately; removing them from Git does not revoke
them.

## Supported versions

| Version | Status |
| --- | --- |
| `1.1.0` | Current stable release; security fixes are released as `1.1.x` patches |
| `1.0.0` | Superseded by `1.1.0`; upgrade to the current stable release |
| `1.0.0-rc.3` and earlier prereleases | Superseded by `1.1.0`; upgrade to the current stable release |
| `0.x` | Unsupported |

Security fixes are documented in `CHANGELOG.md` and published as new patch
versions. Published releases are never republished: a fix is released as a new
version so users can tell the builds apart.

## Known advisory exception

RUSTSEC-2026-0543 marks all `chrono` versions as unmaintained and has no safe
upgrade. `chrono` is an optional, off-by-default dependency of the `chrono`
feature. `deny.toml` records an explicit, justified exception; the project
tracks replacing the conversion helpers and will remove the exception when a
safe alternative is available.
