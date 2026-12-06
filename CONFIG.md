# Configuration and public API

## Policy

`Client.SKDM.SetPolicy(func() string)` configures one client; `SetGroupPolicy(func(types.JID) (string, uint64))` supports group-specific policy and revision. The callback must be concurrency-safe, cheap and free of network/disk I/O. Return a new revision whenever a policy changes. The existing application is responsible for persisting configuration, applying authorization and overriding all local policies during an emergency stop.

| Policy value | Behavior |
| --- | --- |
| `off` | Full distribution (default without a callback). |
| `shadow` | Observation without omitting distributions. |
| `activo` | Existing experimental incremental policy; not recommended without independent real-client validation. |

Use the exact strings above: `activo` is a legacy API value, not a command. Do not treat ACK or receipt evidence as a guarantee of key possession. For safe evaluation, use `shadow`. Any emergency stop must return `off` for every group regardless of overrides; in-flight work may have started before a policy change.

## Lifecycle and diagnostics

| API | Purpose |
| --- | --- |
| `cli.SKDM.RegisterCache(scope)` | Register one observer with the shared cache coordinator before use. |
| `cli.SKDM.CloseCache()` | Close its cache after stopping sends. |
| `cli.SKDM.Snapshot(chat)` | Obtain a statistics snapshot, attempt count and recovery state. |
| `cli.SKDM.GroupStats(chat)` | Get group statistics. |
| `cli.SKDM.Mode()` | Read the policy at the empty JID; not necessarily a specific group's policy. |
| `cli.SKDM.Reset()` | Reset observer tracking/statistics, not persisted application policy. |
| `idkcache.Global.SetBudget(bytes)` | Set the shared coordinator's estimated byte budget. |
| `idkcache.Global.Step(now)` | Perform bounded maintenance; schedule once per process. |

Use a distinct scope and session store for each independent client. The coordinator accounts for registered cache sources, not all process memory. Its package name `util/idkcache` is retained for compatibility. Avoid repeated registrations and do not share mutable session state between accounts. See [example](../examples/README.md).

## Compatibility settings

Some inherited environment settings still use the original application's prefix. They are optional library tuning knobs, not a dependency on that application. They are retained to avoid breaking existing deployments. Do not copy another application's environment file. Prefer public policy methods for runtime policy changes. Keep defaults for unfamiliar settings; in particular, do not weaken session persistence or enable ACK-only evidence. A future release may introduce neutral aliases after compatibility tests.

## Custom sends

Applications using standard Whatsmeow sends need no custom welcome integration. If an application already implements custom selective or temporary-key sends, it must audit their coordination with normal group sends and preserve intended recipients and key generations. The existing hooks are `BeginSelectiveSend` and `BeginWelcomeSend`; consult their source and tests before integrating custom paths. This repository does not ship a private welcome implementation.
