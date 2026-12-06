# SKDM — Instalación e integración en Go

**Origen:** `idkbot-src-20261205(2).zip` (IDKBOT 1.0.0-rc33, 5 de diciembre de 2026).

El paquete contiene el fork completo de Whatsmeow utilizado por IDKBOT, con sus optimizaciones de SKDM, sesiones, almacenamiento, dispositivos, colas e IDKCache. No es un plugin independiente ni una implementación para Node.js/Baileys. No se han cambiado las decisiones criptográficas del SRC recibido.

## 1. Repositorio

El módulo `go.mau.fi/whatsmeow` está en la raíz de `skdm/`. Incluye su licencia MPL 2.0, código, dependencias y pruebas. Puedes extraer el ZIP Git o clonar tu remoto una vez publicado. Consulta [docs/GIT.md](docs/GIT.md).

Los archivos de referencia de IDKBOT no se incluyen en este repositorio independiente. Están en `referencia-idkbot/` del paquete de integración anterior y no constituyen un módulo compilable. No contiene credenciales, sesiones ni bases de datos de usuarios.

## 2. Requisitos y preparación

- Bot escrito en Go con Whatsmeow, no Baileys.
- Go 1.26.0 como mínimo según ambos módulos; el `go.mod` del fork indica `toolchain go1.27.4`. Usar una toolchain compatible con todas las dependencias.
- Dependencias y versión de libsignal compatibles con el fork (`go.mau.fi/libsignal v0.2.3`). La referencia IDKBOT requiere `go.mau.fi/whatsmeow v0.0.0-20261202155347-f9f3b1a41006`, sustituida por el módulo local.
- Copia del código, de la configuración y de las bases SQLite de cada instancia, con el servicio detenido o un método de backup consistente de SQLite. No copiar solo el `.db` mientras está activo un WAL.
- Probar primero con cuentas y grupos autorizados, sin modificar sesiones de producción. Respetar los controles de WhatsApp.

## 3. Instalar en IDKBOT

El SRC de origen ya contiene SKDM. Si estás usando exactamente ese SRC, no hace falta reinstalarlo.

Para otro SRC compatible de IDKBOT, comparar primero el fork y las integraciones existentes. Extraer este repositorio fuera del proyecto y guardar la versión anterior del fork. Copiar el contenido de la raíz del repositorio (excepto `.git`) a `internal/whatsmeow`, o usar una ruta `replace` que apunte directamente a la copia externa del repositorio. No superponer automáticamente versiones distintas.

El `go.mod` raíz debe conservar:

```go
replace go.mau.fi/whatsmeow => ./internal/whatsmeow
```

Comprobar que el reemplazo apunta al fork:

```sh
go version
go list -m -json go.mau.fi/whatsmeow
```

En el resultado debe aparecer `Replace` con el directorio local. Si el proyecto no contiene la integración SKDM, revisar la sección 4. Conservar el resto de cambios locales.

En el IDKBOT de referencia, comprobar el módulo raíz y el módulo anidado por separado:

```sh
# Desde la raíz de IDKBOT
 go test ./internal/config ./internal/bot ./internal/wa
 go build -o bin/idkbot-amd64 ./cmd/idkbot
# En el fork
(cd internal/whatsmeow && go test ./...)
(cd internal/whatsmeow && go test -race -run 'TestSKDM' .)
```

Compilar y desplegar mediante el procedimiento habitual del hosting. Es necesario instalar el binario nuevo una vez; los cambios de política SKDM posteriores se realizan en caliente. No iniciar dos procesos que utilicen las mismas sesiones.

## 4. Integración en otro bot Go

Colocar el repositorio completo en una ruta local, por ejemplo `internal/whatsmeow` (la raíz del repositorio debe contener su `go.mod`). Desde la raíz del otro bot, configurar el reemplazo con:

```sh
go mod edit -replace=go.mau.fi/whatsmeow=./internal/whatsmeow
```

Revisar las versiones de todas las dependencias, en particular libsignal, antes de resolverlas con `go mod tidy`. Revisar el diff de `go.mod` y `go.sum`; no actualizar el fork a otra versión durante esta operación. Ejecutar los tests y compilar el bot. Usar el almacén y sus migraciones compatibles; no reemplazar una base de sesión por una base vacía.

El motor V2 no se habilita por copiar los archivos. La política se conecta mediante `Client.SKDM.SetGroupPolicy` o `SetPolicy`. Sin callback devuelve `off`. Ejemplo mínimo de observación, una vez creado el cliente y antes de procesar envíos:

```go
import (
    "go.mau.fi/whatsmeow/types"
    "go.mau.fi/whatsmeow/util/idkcache"
)

// Dentro de la inicialización de cada cliente, con su propio directorio:
cli.SKDM.RegisterCache(idkcache.Scope(dataDir))
cli.SKDM.SetGroupPolicy(func(chat types.JID) (string, uint64) {
    return "shadow", 1
})
```

El ejemplo es un fragmento, no un programa completo: `cli` es el cliente ya creado y `dataDir` identifica únicamente su instancia. Para un bot con políticas persistentes, utilizar un callback concurrentemente seguro que lea la política por grupo y devuelva una revisión coherente que cambie al modificar dicha política. No hacer I/O en ese callback. Al detener definitivamente la instancia, una vez finalizados sus envíos, llamar `cli.SKDM.CloseCache()`.

El coordinador `idkcache.Global` requiere que el proceso programe su mantenimiento (`Step(time.Now())`) con un único ticker compartido, cancelable al cerrar, y un presupuesto adecuado a la memoria disponible. IDKBOT llama a `Step` cada 250 ms desde `cmd/idkbot/memoria.go`, y recalcula el presupuesto cada cinco segundos. No crear un ticker por cliente ni compartir datos criptográficos entre instancias. Ver también el ejemplo [examples/README.md](examples/README.md). El archivo de integración original está en el ZIP anterior, no en este repositorio.

Los comandos de WhatsApp no vienen incorporados en el módulo: son parte de IDKBOT. Para adaptarlos, consultar `internal/config/skdm.go`, `internal/bot/commands_skdm.go` y los demás archivos de referencia. Implementar autorización administrativa y almacenamiento de políticas propios. En IDKBOT, `Bot.SetWa` conecta la política con `cli.SKDM.SetGroupPolicy`, y el cliente registra y cierra su caché en `internal/wa/client.go`. El registro se realiza con `registrarSKDM()`.

En integraciones con bienvenidas o mensajes selectivos personalizados, no basta con sustituir el módulo: es necesario auditar la coordinación con el envío normal. Los puntos de integración del fork son `BeginSelectiveSend` y `BeginWelcomeSend`, que adquieren el turno e invalidan el seguimiento; se libera el turno al terminar la escritura al socket, también si falla. No cambiar los destinatarios previstos ni compartir claves temporales con la generación normal. Consultar `referencia-idkbot/internal/wa/oculto.go` y sus pruebas de integración en el ZIP anterior. Para un bot que usa solo los envíos normales de Whatsmeow, no copiar la implementación de bienvenidas privadas.

## 5. Configuración y comandos en IDKBOT

Solo superusuarios generales. La configuración se persiste en `storage/inquilinos.json` (ruta habitual en IDKBOT); no hace falta editarlo a mano. Una instalación nueva comienza en `off` si no hay política previa; el reemplazo del fork no borra configuraciones previas.

| Comando | Efecto |
| --- | --- |
| `.skdm` / `.skdm grupo` | Estado y diagnóstico del grupo actual |
| `.skdm stats` | Estadísticas del grupo |
| `.skdm shadow` | Observación local sin omisiones |
| `.skdm off` | Distribución completa en el grupo |
| `.skdm activar` | Modo incremental experimental local (solo tras validar clientes reales) |
| `.skdm reset` | Elimina la excepción local y vuelve a heredar |
| `.skdm global stats` | Estadísticas agregadas de instancias abiertas |
| `.skdm global off` | Parada de emergencia: fuerza off incluso con excepciones activas |
| `.skdm global shadow` | Observación como política global, levanta la emergencia; respeta excepciones locales |
| `.skdm global activar` | Modo experimental global; respeta excepciones locales; no recomendado sin validación previa |
| `.skdm global reset` | Reinicia el seguimiento y las estadísticas en memoria; no cambia la política |
| `.skdm guard stats` | Estado del guard de sesiones, distinto del motor incremental |

**Precaución importante:** `global shadow` no es un interruptor de seguridad si hay excepciones locales activas. Para garantizar distribución completa en todas las instancias, utilizar `global off` y verificar el estado. Para probar solo observación, revisar las excepciones locales antes de levantar la emergencia. `reset` local no equivale a `off`.

### Dos modalidades de evidencia en este SRC

- Por defecto (sin la variable `IDKBOT_SKDM_CONFIRM=ack`), V2 exige recibos exactos de dispositivo de lectura/reproducción. Estos son una hipótesis más fuerte, no una garantía criptográfica de que la clave siga instalada.
- El SRC recibido también incluye una modalidad optativa que considera el ACK del servidor como evidencia suficiente. **No utilizarla como prueba de instalación de claves.** Para la validación recomendada dejar `IDKBOT_SKDM_CONFIRM` sin definir, o retirar cualquier valor `ack` del entorno y de la configuración de arranque. Si estaba activa, se requiere actualizar el entorno del proceso mediante el despliegue correspondiente. El mensaje de estado debe indicar “por recibos de dispositivo”.

Las variables de V1 (`IDKBOT_SKDM_INCREMENTAL`, `IDKBOT_SKDM_FULL_MINUTES`, `IDKBOT_SKDM_FULL_SENDS`) no sustituyen la política V2. En el código V2 de esta copia, la ventana ordinaria es de dos minutos y el límite de iteraciones es 32; no asumir que los ajustes de V1 controlan V2. El límite de grupos del observador es 128 por instancia y el TTL de seguimiento es 15 minutos. Los límites y la limpieza no constituyen una garantía de entrega.

## 6. Validación y mediciones

Primero comprobar el modo shadow y la ruta de distribución completa. Usar cuentas de prueba propias o colaboradores autorizados. Comparar el mismo grupo, número de dispositivos, condiciones de red y estado de caché. Ejecutar varios envíos ordinarios, no solo el `.ping`, que puede editar su respuesta después de la medición.

Pruebas incluidas en el fork:

```sh
cd /ruta/al/repositorio/skdm
go test -run 'TestSKDM' .
go test -race -run 'TestSKDM' .
go test ./store/... ./util/idkcache/...
go test -run '^$' -bench 'BenchmarkSKDM' -benchmem .
```

En IDKBOT, usar `.skdm stats`, `.skdm global stats`, `.ping -diag`, `.cache global` y `.cache memoria`. En otra integración se pueden consultar `cli.SKDM.GroupStats(chat)` y `cli.SKDM.Snapshot(chat)`. Estas funciones no confirman descifrado remoto.

Interpretación:

- `Repetidos hipotéticos`: oportunidades observadas, no cifrados ahorrados.
- `Omitidos al socket`: omisiones realmente seleccionadas y contabilizadas para el envío.
- `Incrementales con ACK`: aceptación del servidor, no confirmación de lectura por todos los destinatarios.
- `Recibos aceptados`, `Dispositivos con evidencia vigente`, `Dispositivos descartados al seleccionar`: permiten diagnosticar por qué no se omite.
- `Retries` e incidencias: comparar con una referencia sin omisiones, no atribuir todos los retries a SKDM.
- Latencia hasta el socket, hasta ACK, percentiles, bytes escritos y memoria: medir separadamente.

Validar en Android, iPhone y WhatsApp Web: mensajes consecutivos, dispositivos nuevos, entradas y salidas de miembros, rotación de claves, reconexiones, retries, reinicios y bienvenidas de texto/imagen/GIF. En particular, comprobar el mensaje normal posterior a una bienvenida individual. No extender las omisiones experimentales mientras existan problemas de entrega o identidad sin resolver. Las pruebas simuladas no reemplazan esta comprobación.

## 7. Reversión y diagnóstico

Ante “Esperando el mensaje”, pérdida de bienvenidas o fallos inesperados, usar `.skdm global off` en IDKBOT, o retirar la política incremental en el otro bot. Verificar que las nuevas distribuciones sean completas. Esto no repara retroactivamente todos los mensajes anteriores.

Si el problema persiste con SKDM desactivado, detener el servicio de forma ordenada y recuperar la versión compatible del código y binario. No borrar sesiones ni restaurar estados criptográficos antiguos indiscriminadamente: los estados del servidor y del dispositivo pueden haber avanzado. Revisar las migraciones y usar un procedimiento de recuperación de sesión autorizado cuando corresponda.

Errores comunes:

- `undefined` o firmas incompatibles: se mezclaron versiones del fork o de la integración. Comparar el módulo completo y las dependencias.
- `go.mod requires go >= 1.26.0`: actualizar la toolchain a una compatible.
- `omitidos = 0`: no necesariamente es un fallo; comprobar modo, emergencia, evidencia e invalidaciones.
- Consumo elevado de RAM: comprobar presupuesto global, mantenimiento `Step` y cierre de cachés por instancia.

## 8. Estado de verificación de esta entrega

Se ha reorganizado el módulo del SRC indicado como repositorio, sin modificar el código Go. Se conserva la licencia original. La toolchain local Go 1.23.2 no satisface Go 1.26.0. Esta entrega no certifica la compilación, la integración en terceros ni la entrega real de mensajes. El workflow de CI está preparado pero no se ha ejecutado en un remoto.
