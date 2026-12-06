# SKDM · Sender Key Distribution Manager

**IDKDEV / experimental Whatsmeow fork**

SKDM is a Go fork of Whatsmeow developed for IDKBOT to study and reduce redundant group-key distribution work, device-list queries and session storage overhead. It includes bounded cache management and instrumentation. This is an experimental source snapshot, not an official WhatsApp or upstream Whatsmeow release.

## Status

- Group distribution tracking, device receipt diagnostics, selective invalidation and recovery.
- Device and PN/LID cache, IDKCache coordinator, send scheduling and SQLite optimizations inherited from the supplied fork.
- Full distribution by default when no SKDM policy is installed. Shadow mode is recommended for evaluation.
- Incremental modes are experimental; an ACK or receipt is not proof of continued key possession. Real-client validation is incomplete. No performance or delivery guarantee.

## Start here

- [Installation and integration (Spanish)](INSTALL.md)
- [Security and delivery limitations](SECURITY.md)
- [Repository publishing and versioning](docs/GIT.md)
- [Changelog](CHANGELOG.md)
- [Source provenance](docs/PROVENANCE.md)
- [Upstream README](docs/upstream/README.md)

The repository root is the Go module `go.mau.fi/whatsmeow`. Existing imports remain unchanged. Use a local `replace` directive in your application's `go.mod`; see INSTALL.md. The fork requires Go 1.26.0 or later and declares toolchain go1.27.4.

## License and attribution

This is a derivative of [Whatsmeow](https://github.com/tulir/whatsmeow). The supplied MPL 2.0 license and source notices are preserved in [LICENSE](LICENSE). Before publishing, verify that you have redistribution rights for all modifications and comply with the source availability obligations of the applicable license. No claim is made that the upstream project endorses this fork.
