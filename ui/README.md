# SD Calendario UI

Aplicación React + TypeScript + Vite para el calendario local-first de SD-Calendario.

## Requisitos

- Node.js 18+
- Backend FastAPI disponible en `http://localhost:8081`–`8083` (la UI usa el
  proxy de Vite para `/api/1`, `/api/2` y `/api/3` y conmuta automáticamente si
  una o dos APIs no responden)

## Instalación y ejecución

Inicie el backend en `8081` con un token configurado para cada usuario de prueba:

```powershell
$env:SDCAL_API_TOKENS='{"alice":"<token-alice-de-32-caracteres-o-mas>","bob":"<token-bob-de-32-caracteres-o-mas>"}'
python -m server.cmd.sdcald --no-ray --port 8081
```

Inicie la UI en otra terminal:

```bash
cd ui
npm install
npm run dev
```

Abrir `http://localhost:5173`.

El proxy de desarrollo (y el de `npm run preview`) expone las tres APIs como
`/api/1`, `/api/2` y `/api/3` hacia los puertos `8081`–`8083`. La UI intenta
la última API sana y, ante un error de red o una respuesta 5xx, prueba las
siguientes; un fallo transitorio de validación de sesión no borra la sesión
local. Para publicar el build estático detrás de otro servidor, exponga rutas
`/api/1..3` en el mismo origen o compile con `VITE_API_BASES` apuntando a URLs
con CORS habilitado.

En cada navegador o perfil, abra **Cuenta**, seleccione el usuario e introduzca
su token Bearer. La UI guarda los tokens en el almacenamiento local de ese
navegador y los envía a la API; el servidor valida que coincidan con el emisor
de cada comando. Para probar una invitación entre dos usuarios, use perfiles
distintos, configure Alice en uno y Bob en el otro, cree la reunión con Bob como
participante y acepte o rechace desde su perfil.

Al registrar una cuenta nueva, la UI elimina de ese navegador cualquier caché
local anterior vinculada al mismo identificador (capas personalizadas, eventos
en caché, cursores de sincronización, claves del dispositivo y comandos offline
pendientes). Esto evita que datos locales sobrevivan a un borrado del backend y
se mezclen con una cuenta recién creada con el mismo identificador.

## Construcción

```bash
npm run build
npm run preview
```

## Demostración offline

1. Desconecte temporalmente la UI del backend, por ejemplo usando **Offline**
   en la pestaña Network de las herramientas de desarrollo del navegador.
2. Cree eventos personales o reuniones de grupo.
3. Los sobres firmados se almacenan en `localStorage` como outbox pendiente.
4. Restaure la conexión; la aplicación reintentará el outbox automáticamente.
5. La aplicación envía los comandos autenticados a `/v1/commands` y consulta
   `/v1/sync` para reconciliar el cursor local.
