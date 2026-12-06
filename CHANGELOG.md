# Changelog

## Unreleased — framework-independent integration

- Reworked the README, installation and API guides for any compatible Go/Whatsmeow application.
- Added a neutral, application-owned shadow policy and cache lifecycle example.
- Preserved module identity, cryptographic behavior, licenses and existing configuration names.
- Documentation-only update; no new performance or compatibility claims.

## 0.1.0-alpha.1 — instantánea experimental (2026-12-05)

### Empaquetado
- Repositorio Git independiente con el módulo Whatsmeow en la raíz.
- README, guía de instalación, seguridad, procedencia, contribuciones y publicación.
- Historial inicial local; no reconstruye el historial previo de Whatsmeow ni de IDKBOT.
- Workflow de compilación y pruebas sin credenciales.

### Código heredado del SRC
- SKDM incremental y seguimiento de evidencia de dispositivos.
- Diagnósticos de recibos, invalidaciones selectivas, revisiones por grupo y recuperación.
- Caché de dispositivos, mapeos PN/LID, IDKCache y cambios de almacenamiento/envío.
- Compatibilidad de integración para envíos selectivos y bienvenidas mediante los puntos de extensión del fork.

No se han cambiado archivos Go, la política de omisión ni el protocolo. Esta versión identifica el paquete, no una versión estable validada. Los resultados de rendimiento anteriores corresponden a muestras de IDKBOT, no a benchmarks nuevos de este repositorio.
