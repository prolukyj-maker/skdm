# Installation / Instalación

SKDM is a complete experimental Whatsmeow fork. It can be used by existing **Go applications that depend on Whatsmeow** without requiring a specific bot. Other languages or WhatsApp libraries require their own integration; this repository is not a drop-in replacement for Baileys.

## 1. Requirements / Requisitos

- Go compatible with the fork and its dependencies (`go 1.26.0`, `toolchain go1.27.4` in `go.mod`).

- An existing authorized Whatsmeow application and a compatible session store.

- A consistent backup of the application and session databases before changing dependencies. For SQLite, use a consistent backup method; do not copy only the database file while WAL is active.

- A test environment with authorized accounts and groups. Never run two processes against the same session storage.

## 2. Add the fork / Añadir el fork

Run from the root of your application, where its own `go.mod` resides:

```
mkdir -p third_party
git clone [https://github.com/prolukyj-maker](https://github.com/prolukyj-maker)/skdm
# Use the tag only if you specifically want the initial source snapshot:
# git -C third_party/skdm checkout v0.1.0-alpha.1
go mod edit -replace=go.mau.fi/whatsmeow=./third_party/skdm
go list -m -json go.mau.fi/whatsmeow
```

The output should contain a `Replace` entry pointing at the local fork. Keep your existing `go.mau.fi/whatsmeow` imports and requirement. Review the module's dependencies (including libsignal), then resolve and test:

```
go mod tidy
go build ./...
go test ./...
```

Review the resulting `go.mod` and `go.sum` diff. Run your application's existing entry point and deployment process only after tests pass. To use a ZIP, extract the repository at `third_party/skdm` instead of cloning it, ensuring `third_party/skdm/go.mod` exists. If the repository is private, use authorized Git access.

## 3. Configure / Configurar

No application-specific commands are required. Configure each existing `*whatsmeow.Client` using the public SKDM methods. Without a policy callback, V2 defaults to `off` (full distribution).

```
cli.SKDM.SetPolicy(func() string { return "shadow" })
```

This enables observation, not omission. For runtime changes, per-group policies, metrics, and cache lifecycle, see [Configuration](file:///home/leo/idkproyect/skdm/docs/CONFIGURATION.md) and [the generic Go example](file:///home/leo/idkproyect/skdm/examples/README.md). The host application owns its authentication, admin authorization and persistent configuration. Do not expose policy changes to untrusted users.

## 4. Validate / Validar

Run the fork tests independently:

```
cd third_party/skdm
go build ./...
go test ./...
go test -race -run 'TestSKDM' .
```

Also run the application tests. Compare full distribution and shadow mode using the same group size, warmed cache, account, and workload. Observe socket/ACK times, retries, cache activity and actual omitted devices. An ACK is not confirmation of recipient decryption. Verify real clients before considering any experimental policy; stop on failures and return to full distribution. See [Security](file:///home/leo/idkproyect/skdm/SECURITY.md).

## 5. Rollback / Reversión

Set the application's policies to `off` for all clients and groups, including overrides, and allow existing operations to finish. To restore the previous library, stop the application and restore its previous `go.mod`, `go.sum`, and compatible source/store version from backup. If the replacement was newly added, `go mod edit -dropreplace=go.mau.fi/whatsmeow` removes it; otherwise restore the original replacement. Check for storage migrations before downgrading. Rebuild and test. Do not delete session databases as a routine rollback step.

## Compatibilidad

El fork conserva los imports de Whatsmeow. No incluye un bot, sistema de permisos, comandos de chat ni mecanismo de despliegue propio. Cada aplicación integra su política administrativa y mantiene sus sesiones aisladas. Las optimizaciones específicas de SQLite requieren un almacén compatible; no se garantiza compatibilidad con todas las versiones o backends.

