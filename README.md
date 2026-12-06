# SKDM — Sender Key Distribution Manager

**Experimental performance and observability fork of Whatsmeow for Go applications.**

SKDM investigates redundant group-key distribution, repeated device queries, and session storage overhead. It provides a group-distribution observer, bounded in-memory caches, send scheduling and storage instrumentation. Integrate it into an existing Whatsmeow application: bots, gateways, or other authorized messaging services. It does not require a particular command framework, account manager, hosting provider, or bot project.

## Features

- Group-key distribution tracking, receipt diagnostics and recovery.
- Selective invalidation of device evidence and bounded cache management.
- Device and PN/LID lookup caching, send scheduling and SQLite optimizations.
- Application-controlled policies and per-group/process statistics.
- Full distribution when no policy is configured; shadow mode for observation without omissions.

Incremental distribution is experimental. Neither a server ACK nor a receipt proves continued possession of a group key. Real-client validation is incomplete; no latency or delivery guarantees are made. See [Security](SECURITY.md).

## Getting started

1. [Install in an existing Go project](INSTALL.md).
2. [Generic integration example](examples/README.md).
3. [Configuration and public API](docs/CONFIGURATION.md).

The module retains `go.mau.fi/whatsmeow` so applications can keep existing imports and use a local Go module replacement. Its `go.mod` declares Go 1.26.0 and toolchain go1.27.4. This is not a Node.js/Baileys package or a standalone bot.

## Project information

- [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Maintenance](docs/GIT.md)
- [Source provenance](docs/PROVENANCE.md) · [Upstream README](docs/upstream/README.md)

## License

Derived from [Whatsmeow](https://github.com/tulir/whatsmeow); the original MPL 2.0 license and source notices are preserved in [LICENSE](LICENSE). SKDM is an independent experimental fork, not affiliated with or endorsed by WhatsApp or the upstream project. Verify redistribution rights for all modifications before publishing.
