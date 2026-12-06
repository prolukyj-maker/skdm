# Procedencia

Fuente: `idkbot-src-20261205(2).zip`, exportado previamente como `SKDM_20261205_instalacion.zip`.

Se conserva íntegro el código Go del módulo `internal/whatsmeow` del paquete, incluyendo sus pruebas, protobufs, dependencias declaradas y licencia MPL 2.0. El módulo pasa a ser la raíz del repositorio. La documentación y automatización originales de GitHub se archivan en `docs/upstream/` para evitar ejecutar workflows o plantillas del proyecto original sin revisión. Se añade documentación propia y un workflow de CI separado.

Los fragmentos privados de integración de IDKBOT del ZIP anterior (`referencia-idkbot/`) se mantienen fuera del repositorio independiente: no son necesarios para compilar el módulo y requieren revisión de derechos y privacidad antes de redistribuirse. La guía describe los puntos de integración; el paquete anterior sigue siendo la referencia para IDKBOT.

No se incluyen bases de datos, sesiones vinculadas, credenciales ni binarios. El historial Git empieza con una importación local de la instantánea, no es el historial upstream. No se verificó la procedencia exacta de cada modificación previa. Se comprobó la integridad del manifiesto del paquete fuente. No se realizó una auditoría de seguridad completa.
