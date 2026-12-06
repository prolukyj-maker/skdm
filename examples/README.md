# Ejemplo de integración mínima (observación)

Este fragmento se integra en la aplicación que ya crea y administra un cliente Whatsmeow. No es un programa de vinculación ni un bot completo. En modo shadow no omite distribuciones.

```go
// Imports: context, time, go.mau.fi/whatsmeow,
// go.mau.fi/whatsmeow/types, go.mau.fi/whatsmeow/util/idkcache.
func configureObserver(cli *whatsmeow.Client, dataDir string) {
    cli.SKDM.RegisterCache(idkcache.Scope(dataDir))
    cli.SKDM.SetGroupPolicy(func(types.JID) (string, uint64) {
        return "shadow", 1
    })
}

// Ejecutar UNA vez por proceso en un trabajador administrado por la app.
func maintainCache(ctx context.Context) {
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

El coordinador empieza con un presupuesto de 32 MiB en el fork; adaptar con `idkcache.Global.SetBudget(bytes)` según mediciones y memoria disponible. No equivale a un límite total del heap. Cerrar `cli.SKDM.CloseCache()` tras detener los envíos de una instancia. Cancelar el mantenimiento al cerrar el proceso. Mantener una ruta de almacenamiento distinta por sesión y no compartir estados criptográficos entre cuentas.
