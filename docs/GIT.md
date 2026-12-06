# Publicar y mantener el repositorio Git

El ZIP incluye un repositorio local inicializado (`.git`), un commit de importación y un tag `v0.1.0-alpha.1`. No se ha creado ni publicado un repositorio remoto. El autor del commit de empaquetado es una identidad genérica local; no representa la identidad del autor del código.

1. Extraer el ZIP y abrir un terminal en `skdm/`.
2. Verificar `git status`, `git log --oneline -1`, `git tag` y `git fsck --full`.
3. Revisar el código, permisos de redistribución y [seguridad](../SECURITY.md). Crear un repositorio vacío y preferiblemente privado desde una cuenta autorizada. No añadir un README remoto si se va a subir este historial.
4. Configurar tu identidad real para futuros commits (no cambia el commit inicial):

```sh
git config user.name 'TU NOMBRE'
git config user.email 'TU CORREO'
```

5. Añadir el remoto real que te proporcione el servicio Git:

```sh
git remote add origin URL_DEL_REPOSITORIO
git push -u origin main
git push origin v0.1.0-alpha.1
```

Sustituir `URL_DEL_REPOSITORIO` por el valor real; no introducir tokens en el código. Si el ZIP se extrajo con una herramienta que omite archivos ocultos, recuperar `.git` del ZIP original antes de continuar.

## Ramas y versiones

`main` contiene la instantánea experimental inicial, no una versión estable. Crear `dev` y `experimental` cuando se necesiten; usar tags para puntos de control validados. Mantener las pruebas de CI como requisito antes de integrar cambios. Si se incorpora historial upstream, obtenerlo de la fuente original y verificar la revisión base; no inventar una rama con historial que no se recibió. La distribución por Git no modifica la identidad de módulo `go.mau.fi/whatsmeow`.
