# Generic Go integration

This example assumes your application already creates and connects its own Whatsmeow client. It is framework-independent and does not implement login, message handling or chat commands. It enables only full distribution or shadow observation.

```go
package integration

import (
    "context"
    "sync/atomic"
    "time"

    "go.mau.fi/whatsmeow"
    "go.mau.fi/whatsmeow/types"
    "go.mau.fi/whatsmeow/util/idkcache"
)

type ObserverPolicy struct {
    shadow atomic.Bool
}

// Call once before sending messages; use a distinct dataDir per account.
func Configure(cli *whatsmeow.Client, dataDir string) *ObserverPolicy {
    p := &ObserverPolicy{}
    cli.SKDM.RegisterCache(idkcache.Scope(dataDir))
    cli.SKDM.SetPolicy(func() string {
        if p.shadow.Load() {
            return "shadow"
        }
        return "off"
    })
    return p
}

// Invoke only from authorized administration code.
func (p *ObserverPolicy) SetShadow(enabled bool) {
    p.shadow.Store(enabled)
}

func GroupStats(cli *whatsmeow.Client, chat types.JID) whatsmeow.SKDMStats {
    return cli.SKDM.GroupStats(chat)
}

// Run once per process in a worker owned by the application.
func MaintainCache(ctx context.Context) {
    ticker := time.NewTicker(250 * time.Millisecond)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return
        case now := <-ticker.C:
            idkcache.Global.Step(now)
        }
    }
}
```

Call `policy.SetShadow(true)` to observe, `policy.SetShadow(false)` to restore full distribution. The example keeps policy in memory; persistence, authorization, and group-specific overrides are application concerns. For group policies, use `SetGroupPolicy` with coherent revisions as documented in [Configuration](../docs/CONFIGURATION.md).

The coordinator starts with a 32 MiB estimated cache budget. Adapt it to measurements using `idkcache.Global.SetBudget(bytes)`. At shutdown stop sends, call `cli.SKDM.CloseCache()` for every registered client, cancel the maintenance context, and join the worker. Keep session storage separate across accounts. This example is a source fragment, not a complete bot or a verified executable.
