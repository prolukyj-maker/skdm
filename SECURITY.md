# Seguridad y fiabilidad

## Estado experimental

Este repositorio contiene una instantánea de un fork modificado de Whatsmeow. No es un producto certificado ni un cliente oficial. La compilación completa y la interoperabilidad de esta copia no se han validado en el entorno de empaquetado.

- Usar distribución completa (`off`) como referencia y `shadow` para medir sin omitir distribuciones.
- Un ACK del servidor no prueba que un dispositivo haya instalado o conservado una Sender Key. Un recibo de lectura o reproducción tampoco garantiza la posesión futura de la clave.
- La variante de evidencia basada solo en ACK presente en el código es experimental de mayor riesgo; no se recomienda usarla.
- No modificar ni descartar estados criptográficos para acelerar el envío. Conservar aislamiento entre cuentas y durabilidad de sesiones.
- Ante incertidumbre, cambios de generación, errores de descifrado o pérdida de bienvenidas, volver a distribución completa y examinar los diagnósticos. La aplicación anfitriona debe imponer `off` en todas las políticas y excepciones locales durante una parada de emergencia. Las operaciones ya iniciadas pueden necesitar finalizar.
- Realizar pruebas únicamente en cuentas y grupos autorizados; respetar las restricciones y los límites del servicio. No utilizar el fork para eludir controles de WhatsApp.

## Reportar problemas

El repositorio no tiene aún un canal privado de seguridad configurado. El mantenedor debe establecerlo antes de publicar. No adjuntar sesiones, bases de datos, claves, números telefónicos, mensajes privados, tokens ni volcados de memoria en issues públicos. Compartir reproducciones mínimas, versiones, métricas agregadas y registros anonimizados.

## Antes de publicar

Revisar licencias, datos sensibles, dependencias y CI. La exclusión de archivos por `.gitignore` no elimina secretos previamente añadidos al historial. Mantener copias consistentes de SQLite y no publicar archivos de sesión. Validar con Android, iPhone y Web en un entorno autorizado.
