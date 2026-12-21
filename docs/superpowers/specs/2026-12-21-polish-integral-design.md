# Pulido integral de SD Calendario — diseño por etapas

Fecha: 2026-12-21
Estado: propuesto (pendiente de aprobación)

## 1. Intención y por qué

SD Calendario ya tiene una base funcional y de seguridad sólida: consenso Raft
de 5 réplicas con quórum 3, API sin estado, FSM determinista, cliente web
offline-first, cifrado en reposo con AES-256-GCM y claves Ed25519 de
dispositivo. La auditoría de solo lectura posterior al endurecimiento
`d31ae43` encontró, sin embargo, un conjunto de huecos de corrección,
operación y experiencia que no conviene dejar para más adelante:

- algunas comprobaciones de seguridad fallan abiertas o dependen de estado
  acotado (firma cuando falla la consulta de claves, lecturas de líder sin
  confirmación de quórum, snapshots grandes, replay de `SHARE_CALENDAR`);
- hay inconsistencias de autorización/freebusy y de idempotencia en el FSM;
- el despliegue multi-host tiene validaciones y documentación que no reflejan
  el comportamiento real (TLS de APIs, clave compartida, verificación remota,
  secretos en variables de entorno, puertos/plataformas);
- la UI pierde sesión al recargar sin red, oculta errores de sincronización,
  estaciona comandos rechazados, no permite reintentar/descartar el outbox,
  no avanza la secuencia local tras varias órdenes y carece de pruebas y de
  accesibilidad/responsive.

El objetivo es pulir el producto de extremo a extremo en tres etapas
independientes y revisables, manteniendo intacto el modelo de conectividad
(malla estática por `advertise_url`, sin NAT traversal ni VPN integrada) y las
garantías de consenso, cifrado y offline-first.

## 2. Objetivos

1. **Corrección y seguridad del backend**: que ninguna comprobación de
   seguridad falle abierta; que las lecturas del líder sean coherentes con el
   quórum; que la recuperación de snapshots grandes funcione de forma fiable;
   que el FSM aplique autorización, conflictos, freebusy, deduplicación y
   límites de forma consistente; que el almacenamiento legacy no acepte
   texto plano sin una migración explícita.
2. **Despliegue multi-host y operación**: que `validate` detecte errores de
   TLS/claves antes de arrancar; que la clave de datos no se regenere en
   silencio; que los secretos no viajen en `-e`; que Docker/native/systemd y
   HAProxy tengan paridad; que `verify_cluster.py` y `validate_multihost.py`
   prueben APIs reales en topologías no localhost; que la documentación tenga
   ejemplos ejecutables, matrices de puertos/colocación y un runbook de
   backup/restore correcto para clave compartida o por réplica.
3. **Robustez y usabilidad de la UI**: conservar la sesión y el outbox cuando
   no hay red, distinguir 401/429/5xx/red, mostrar y permitir resolver
   errores, mantener secuencias locales correctas, sincronizar de forma
   incremental y eficiente, aislar el outbox por usuario, mejorar
   accesibilidad/teclado/táctil/responsive, añadir límites de error y manejo
   de cuota, y establecer un arnés de pruebas con Vitest.

## 3. No objetivos

- Cambiar el modelo de conectividad: no se implementa NAT traversal, VPN
  integrada, descubrimiento dinámico ni orquestación de red. La malla sigue
  siendo estática mediante `advertise_url`; una VPN/overlay externa sigue
  siendo una opción documentada del operador.
- Cifrado extremo a extremo del payload de eventos o flujo de frase de paso /
  desbloqueo en `localStorage`.
- Cambiar el número de réplicas (5), el quórum (3), los IDs estables
  `n0..n4`, el formato SQLite de réplicas o los volúmenes de datos reales.
- Ejecutar Docker, `deploy/up-native.sh`, scripts de caos o `down.sh` contra
  contenedores/volúmenes reales durante el desarrollo o las pruebas.
- Sustituir React/Vite, introducir un framework de UI nuevo o reescribir el
  cliente.
- Implementar un sistema de backups automático o un gestor de secretos
  externo; se documentan y validan los procedimientos y helpers necesarios.

## 4. Anti-objetivos

- Que un fallo de disponibilidad al consultar claves, cuentas o revocaciones
  se traduzca en aceptar una petición.
- Que una lectura servida por un líder aislado pueda devolver estado
  obsoleto como si estuviera confirmado.
- Que el outbox o la UI oculten un rechazo, pierdan un comando o envíen
  comandos de otro usuario.
- Que una clave de cifrado se regenere automáticamente sobre datos
  existentes o que un texto plano legacy se acepte sin aviso.
- Que la UI muestre “Sin red” cuando el servidor respondió 401/429/500, o que
  borre una sesión válida solo porque falló una petición de red.
- Que una prueba dependa de Docker, root, red externa o volúmenes reales.

## 5. Restricciones e invariantes

- `CalendarFSM` sigue siendo la fuente de verdad del dominio. Las semánticas
  de comando viven en el FSM, no en la API ni en los adaptadores.
- Los comandos del FSM son deterministas: nada de reloj de pared ni
  aleatoriedad dentro de `apply`. Las fechas necesarias (p. ej. `now` para
  podar revocaciones) viajan en el comando.
- `CalendarState.apply` no lanza excepciones: toda entrada inválida devuelve
  un resultado rechazado.
- Las mutaciones pasan solo por el coordinador o `RaftCluster.propose`; nunca
  se mutan diccionarios del FSM directamente.
- `sender_id` debe coincidir con el usuario del bearer token; participantes y
  destinatarios de shares deben ser usuarios registrados normalizados;
  `EVALUATE` e `internal_type` son solo del servidor/sistema.
- La autorización se mantiene dividida: `api._visible_snapshot` filtra el
  snapshot por usuario y `fsm.event_view_for_user` /
  `freebusy_event_view_for_user` redactan campos solo del propietario. Todo
  campo nuevo debe sobrevivir a snapshot/restore y estar soportado por
  `CoordinatorState` y `RaftCluster`.
- Raft: 5 réplicas, quórum 3, colocación estricta por `sdcal-node-N` en
  `ray-worker-N` (IDs estables, menos de 5 workers se rechaza). Los datos de
  réplica viven en SQLite (`data/raft/n*.db` o volúmenes Docker); no se borran
  durante el trabajo normal.
- Se mantiene el flujo TDD: primero una prueba que falle, luego el cambio de
  producción. Antes de declarar terminada una etapa: `pytest` completo y, si
  se tocó la UI, `cd ui && npm run build` (y `npm test` desde la etapa 3).
- El entorno de pruebas del backend es `/tmp/opencode/sdcal-venv/bin/pytest`;
  el `python3` del sistema no tiene las dependencias de test.
- `ui/dist/` está versionado: si cambia la fuente de UI, se reconstruye y se
  incluye en el commit correspondiente.
- `AGENTS.md` está en `.gitignore`; no se elimina esa entrada.

## 6. Enfoques considerados

### A. Reescritura integral de una vez (rechazada)

Un único cambio grande que tocara backend, despliegue y UI a la vez
concentraría demasiado riesgo en consenso, migraciones de datos y estado
local del navegador, y haría difícil revisar qué prueba cubre cada garantía.
Además, los cambios de protocolo/FSM y los de UI necesitan compatibilidad
durante la transición.

### B. Pulido por etapas con contrato explícito entre ellas (elegida)

Tres etapas shippable por separado:

1. Backend/seguridad y corrección del FSM/consenso.
2. Despliegue multi-host, paridad de runtimes y documentación operativa.
3. Robustez de UI/UX, accesibilidad/responsive y pruebas de UI.

Cada etapa actualiza pruebas y `docs/MIGRATION_LOG.md`, se valida con la
suite completa (y build de UI cuando aplique) y se commitea/pushea antes de
empezar la siguiente. Los cambios de contrato cliente-servidor mínimos que
afectan a la UI (p. ej. secuencia de `SHARE_CALENDAR` o mensajes de error
tipados) se hacen en la etapa que los exige, manteniendo el build de UI
verde. Esta es la opción recomendada porque permite revisar y revertir por
etapas sin dejar el sistema en un estado intermedio roto.

### C. Solo documentación y arreglos rápidos de UI (rechazada)

Es barato, pero deja abiertos fallos de seguridad/corrección (firma fail-open,
lecturas obsoletas, snapshots grandes, replay, validación TLS) y no resuelve
la causa de los errores de sincronización/outbox. No cumple el objetivo de
“pulido integral”.

### Decisión de conectividad y despliegue

Se mantiene la malla estática y se mejora su operación (validación, TLS,
secretos por archivo, verificación remota, ejemplos/matrices). No se añade
VPN, NAT traversal ni un plano de control de red nuevo.

## 7. Diseño elegido: Etapa 1 — Backend y seguridad

### 1.1 Verificación de firma fail-closed y claves de dispositivo

**Problema actual.** `_verify_command_signature` captura `HTTPException 503`
de `_device_keys_for` y retorna sin verificar. Si el líder no está disponible
o la consulta de claves agota el tiempo, un comando con firma inválida o sin
firma puede pasar a la propuesta.

**Diseño.**

- La consulta de claves debe distinguir “el usuario no tiene claves
  registradas” (respuesta válida `{}`) de “no se pudo consultar el estado”
  (503/timeout). En el segundo caso la API responde `503` con
  `reason: "key_lookup_unavailable"` y no llama a `propose`/`apply`.
- Solo se conserva la ruta legacy (token sin firma) cuando la consulta de
  claves tuvo éxito, devolvió `{}` para ese usuario, el modo estricto está
  apagado y el envelope no trae firma ni `key_id` con prefijo `did:`. Un
  envelope con `key_id` de dispositivo, firma presente o modo
  `SDCAL_REQUIRE_SIGNATURES=1` exige clave registrada y firma válida.
- Un envelope malformado sigue llegando al FSM para devolver 422, pero no se
  consulta ni se acepta ninguna firma antes de parsear el envelope.
- El índice de claves por usuario y la unicidad global de clave pública se
  mantienen en el FSM. Para evitar el escaneo cruzado de todas las claves en
  cada registro se mantiene un índice derivado `public_key -> user_id`
  reconstruido en `from_snapshot` (no necesita formato nuevo en snapshot).
- Límite nuevo: `MAX_DEVICE_KEYS_PER_USER = 8` (constante documentada y
  testeada). Al registrar una clave nueva por encima del límite se devuelve
  `422 invalid_device_key_limit`. Las claves ya existentes siguen siendo
  idempotentes.

### 1.2 Lecturas del líder confirmadas por quórum (ReadIndex)

**Problema actual.** `NativeRaftCluster` descubre al líder con dos barridos
de `/status` y llama a endpoints de lectura del líder. Un líder que perdió
contacto con la mayoría pero aún no expiró su lease puede servir estado
obsoleto; dos barridos no son una barrera de linealizabilidad.

**Diseño.**

- Añadir al nodo Raft una operación de barrera de lectura tipo ReadIndex:
  1. Si no es líder en el término actual, rechazar (`NotLeaderError`).
  2. Registrar `read_index = commit_index` del término actual.
  3. Confirmar con una ronda de heartbeats/AppendEntries vacíos del término
     actual que una mayoría (incluido el líder) sigue reconociéndolo.
  4. Esperar a que `last_applied >= read_index`.
  5. Si cambia el término, se pierde el liderazgo, no hay quórum o vence el
     timeout de la barrera, responder `503` (`quorum_unavailable` o
     `not_leader`).
- Los endpoints de lectura de estado del líder en la réplica (`/state`,
  `/sync`, `/accounts`, `/keys`, y cualquier cálculo de
  disponibilidad/conflictos hecho desde el snapshot del líder) ejecutan la
  barrera antes de devolver datos. `/health`, `/status` y `/metrics` no
  ejecutan la barrera: `/status` expone `quorum_confirmed` y `/ready` sigue
  exigiendo quórum.
- La barrera se ejecuta en el runtime de la réplica sin mantener el lock de
  consenso durante los RPC salientes (mismo patrón que `propose`/`tick`),
  para no bloquear heartbeats ni el tick. Se puede coalescer una ronda de
  confirmación entre lecturas concurrentes del mismo término siempre que la
  espera no supere el timeout y la confirmación sea posterior al inicio de la
  lectura; el diseño inicial puede ser una barrera por lectura si las pruebas
  de latencia son aceptables.
- `NativeRaftCluster.call_leader` / lecturas reintentan con otro líder
  confirmado cuando recibe 503/`not_leader`/`quorum_unavailable`, y agotan un
  presupuesto de timeout acotado. `status()` sigue usando barrido de
  estados para descubrimiento, pero las lecturas de datos nunca se sirven
  solo con el resultado de `status()`.
- En un clúster de un solo nodo (pruebas/desarrollo), el propio nodo cuenta
  como mayoría y la barrera es inmediata.
- `CoordinatorState` local no cambia su semántica (sin Raft, sin quórum).

### 1.3 Snapshots grandes por chunks y recuperación fiable

**Problema actual.** El líder envía el snapshot completo en un único
`InstallSnapshot`; la réplica tiene un límite de cuerpo de 8 MiB y los
timeouts de transporte son de 0.1/0.3/1.0 s según perfil. Un snapshot mayor
o una red lenta hace fallar la recuperación de forma permanente.

**Diseño.**

- Protocolo de transferencia por chunks con idempotencia y reanudación
  acotada:
  - Nuevo mensaje `InstallSnapshotChunk` (o campos opcionales en un mensaje
    nuevo, sin romper el códec existente) con `term`, `leader_id`,
    `snapshot_id` (determinista a partir de índice/término/digest),
    `last_included_index`, `last_included_term`, `offset`, `chunk_index`,
    `chunk_count`, `total_size`, `sha256` del snapshot completo, `data`
    (bytes del chunk) y `done`.
  - Tamaño de chunk por defecto configurable (p. ej. 512 KiB o 1 MiB,
    siempre por debajo del límite de cuerpo de la réplica contando el
    base64/JSON). `snapshot_chunk_bytes` validado con mínimo/máximo.
  - El receptor escribe los chunks en un área de staging persistente dentro
    del directorio de datos de la réplica (tabla SQLite de staging o
    archivo temporal con `fsync`), valida `snapshot_id`, offset esperado,
    tamaño y digest; los chunks repetidos son idempotentes. No toca el
    snapshot activo ni el FSM hasta tener el snapshot completo y verificado.
  - Al completar, aplica el snapshot con la misma ruta atómica actual
    (`_persist_snapshot`, compactación de log, restore del FSM) y borra el
    staging. Un fallo/crash a mitad deja el estado anterior intacto y el
    staging se limpia al arrancar o al reiniciar la transferencia.
  - El líder mantiene una sesión de transferencia por peer (`snapshot_id`,
    offset, intentos) y envía un chunk por ronda; si hay timeout reintenta
    el mismo chunk con backoff acotado; si cambia el término o aparece un
    snapshot más nuevo, aborta la sesión. No se mantiene el lock de consenso
    durante el envío.
  - El timeout de cada chunk usa un presupuesto configurable de snapshot
    (no el timeout corto de heartbeat) y el chunk se dimensiona para caber en
    él; el runtime sigue atendiendo heartbeats entre chunks.
- **Compatibilidad y rolling upgrade.** El `/status` de la réplica anuncia
  una capacidad (`snapshot_chunks: true`). El líder usa chunks solo si el
  peer la anuncia; si no, conserva el `InstallSnapshot` completo legacy para
  snapshots pequeños. El receptor acepta ambos formatos. Documentar que la
  recuperación de snapshots > límite legacy requiere que todas las réplicas
  estén actualizadas; los snapshots pequeños siguen funcionando durante un
  rolling upgrade mixto.
- El formato del snapshot de estado no cambia (sigue siendo el JSON
  cifrado en reposo); el digest se calcula sobre los bytes del snapshot antes
  de cifrar/transportar.

### 1.4 FSM: visibilidad pública y freebusy, conflictos, idempotencia y replay

**Visibilidad pública vs. share freebusy.** Hoy `_can_view_event` en API y
FSM devuelve `False` si el usuario tiene un share `freebusy`, incluso si el
evento es `visibility: public`. Eso produce una inconsistencia: un usuario
sin relación ve los detalles de un evento público, mientras que un usuario al
que se le compartió el calendario como `freebusy` ve solo el bloque enmascarado.
Decisión de diseño: el orden de resolución es

1. organizador o participante → vista completa (con redacción de campos solo
   del propietario);
2. evento `public` → detalles para cualquier usuario autenticado (siempre
   redactando campos solo del propietario);
3. share `details` o `edit` sobre el calendario del evento → detalles;
4. share `freebusy` sobre el calendario del evento → evento enmascarado
   (solo inicio/fin/disponibilidad/owner/masked);
5. en caso contrario → oculto.

Es decir, un share `freebusy` añade disponibilidad enmascarada pero no quita
el acceso a un evento que el propietario marcó público; para restringir
detalles hay que marcar el evento como privado. Se aplica la misma regla en
`api._visible_snapshot` y en `fsm.sync_for`/`_can_view_event`, y se
actualiza la prueba existente que usaba un evento `public` para comprobar el
enmascarado (pasará a usar `private` y se añade una prueba de que un evento
público sigue siendo visible para un destinatario `freebusy`).

**Freebusy y calendarios personalizados.** Unificar la comprobación de
disponibilidad en un único helper del FSM
(`_can_view_user_availability(owner, viewer)`): el propietario siempre puede;
otro usuario puede si tiene cualquier share `freebusy`, `details` o `edit`
sobre cualquier calendario del propietario. Ese helper se usa tanto para
decidir si se incluye al usuario en `availability()` como para exponer sus
ventanas manuales `BUSY_UPDATE` en `_is_busy`. El cálculo de eventos sigue
respetando que un share `freebusy` solo cuenta eventos del calendario
compartido (`event_calendar_shares`) y las reglas de `hide_from_freebusy`.
Así un share sobre un calendario personalizado no deja de mostrar las
ventanas manuales ni produce resultados distintos entre `/availability` y el
snapshot.

**Conflicto al editar como editor.** En la actualización de un evento por un
usuario con permiso `edit` distinto del organizador, el conflicto de agenda
se comprueba contra el calendario del **organizador** (dueño del evento), no
contra el del editor. En creación, el organizador es `sender_id`; en
`REANCHOR`, el organizador es el `sender_id`; en `REPLY`/`COUNTER` se sigue
comprobando el calendario del asistente. Añadir pruebas de editor con
conflicto propio y sin conflicto del organizador, y viceversa.

**Registro de cuentas idempotente.** `REGISTER_ACCOUNT` en el FSM acepta de
forma idempotente un registro idéntico (mismos `user_id`, `password_salt`,
`password_hash`, `password_kdf`) devolviendo 200 con
`deduplicated: true`; si el usuario existe con credenciales distintas,
devuelve 409 `user_id_taken`. En la API `/v1/auth/register`, antes de
proponer un alta, se consulta la cuenta existente (lectura confirmada): si
existe y `verify_password(password, account)` es correcto, se devuelve la
misma sesión que un login correcto (idempotencia lógica ante reintentos de
red); si no coincide, 409. La carrera entre dos altas concurrentes se
resuelve en el FSM (una gana, la otra recibe 409; la API puede reintentar la
comprobación para devolver idempotencia si la contraseña coincide). El coste
de KDF se mantiene y el rate limit de registro sigue activo.

**Replay de `SHARE_CALENDAR` tras evictar `seen`.** Se añade al FSM una
secuencia monotónica por propietario y calendario
(`calendar_share_sequences[owner][calendar]`), persistida en snapshot.
`SHARE_CALENDAR` usa `envelope.sequence` como secuencia monotónica: la
primera operación (crear, actualizar o revocar con lista vacía) usa 1; el
servidor acepta cualquier `sequence > última` y avanza la secuencia a ese
valor (no exige `+1` estricto, para que un cliente que se resincroniza pueda
salir de un hueco), y rechaza `sequence <= última` con `409 stale_sequence`
(o `deduplicated` si el `msg_id` aún está en `seen`, sin reaplicar). Así un
replay antiguo no puede recrear un share revocado aunque `seen` se haya
evitado. `from_snapshot` inicializa secuencias ausentes a 0 para snapshots
antiguos.

El snapshot de `sync_for` expone `share_sequences: {calendar: última}` para
el usuario propietario, de modo que un cliente nuevo, con
`localStorage` limpio o con un share anterior a la actualización pueda
arrancar la secuencia sin adivinar. La UI que envía shares se actualiza en la
misma etapa (y se reconstruye `ui/dist`): mantiene la secuencia por
usuario/calendario en `localStorage`, la sincroniza con
`max(local, servidor)` al recibir el snapshot y la incrementa al
guardar/revocar; los shares pendientes del outbox conservan su secuencia.
Un item `STALE` de share no se reintenta con el mismo número: la UI ofrece
“Recargar y reaplicar” (actualiza la secuencia desde el snapshot y encola un
comando nuevo con `actual + 1` y `msg_id` nuevo) o “Descartar”; un reintento
normal solo aplica a fallos transitorios con la secuencia original.

**Límites de estado (caps).** Constantes documentadas y probadas:

- `MAX_DEVICE_KEYS_PER_USER = 8`.
- `MAX_BUSY_WINDOWS_PER_USER = 256` en `BUSY_UPDATE` (y validación de que
  cada ventana ya cumple el formato actual).
- `MAX_SHARE_CALENDARS_PER_OWNER = 100`, `MAX_SHARE_RECIPIENTS = 100`.
- `MAX_EVENT_PARTICIPANTS = 100` (participantes normalizados únicos).
- `MAX_REVOKED_TOKENS = 10_000` para la lista de revocación de tokens (ver
  abajo), podando expirados antes de rechazar por límite.
- Los límites existentes (`MAX_SEEN_PER_SENDER`, `MAX_HISTORY_ENTRIES`,
  `MAX_SYNC_LIMIT`, tamaño de cuerpo) se mantienen. Los rechazos usan
  `422`/`409` con razones estables (`*_limit`, `invalid_*`).

### 1.5 Autenticación: revocación de tokens y verificación de contraseña

**Tokens revocables.**

- `TokenSigner.issue` añade claims `iat`, `jti` (identificador aleatorio) y
  `ver` (versión de token de la cuenta, por defecto 0). Los tokens legacy sin
  `ver`/`jti` se interpretan como `ver=0` sin `jti` para no romper sesiones
  existentes; la revocación global (incrementar versión) los invalida.
- El registro de cuenta en el FSM guarda `token_version` (por defecto 0) y un
  conjunto acotado `revoked_tokens` (`(user_id, jti) -> expires_at`) en el
  estado replicado. Comandos internos deterministas:
  - `REVOKE_TOKEN` con `user_id`, `jti`, `expires_at` y `now` (el `now` lo
    pone la API en el comando; el FSM poda entradas con `expires_at <= now`
    antes de insertar y rechaza con 503/`revocation_store_full` si tras podar
    supera `MAX_REVOKED_TOKENS`).
  - `REVOKE_ALL_TOKENS` para el usuario incrementa `token_version` (se usa
    para logout de tokens legacy o revocación global; ver abajo).
- `authenticated_user` valida HMAC/expiración como hoy. Si el token es un
  token firmado (no estática de `SDCAL_API_TOKENS`), consulta un estado de
  autenticación **por usuario** (no la tabla completa de cuentas ni la lista
  global de revocaciones) desde el líder confirmado: un nuevo endpoint
  interno `auth_material(user_id, jti)` devuelve
  `{exists, token_version, revoked, device_keys}` (claves públicas del
  usuario, nunca hashes de contraseña ni entradas de otros usuarios). La API
  exige que la cuenta exista, que `ver == token_version` y que `jti` no esté
  revocado. Los tokens estáticos de configuración siguen validándose solo
  contra el registro estático; su revocación es cambiar la
  configuración/desplegar.
- **Fan-out por petición.** La dependencia de autenticación construye un
  contexto de petición (`AuthContext` con `user_id`, `device_keys`, etc.) a
  partir de una única lectura confirmada de `auth_material`, y
  `_verify_command_signature` reutiliza ese contexto en lugar de volver a
  consultar `/keys`. `accounts_snapshot` se mantiene para login, registro y
  validación de usuarios registrados (no para cada comando); las rutas que
  necesitan validar destinatarios/participantes pueden usar una lectura de
  cuentas propia o un endpoint acotado, pero un `POST /v1/commands` normal no
  debe encadenar tres barreras independientes. El coste de la lectura
  confirmada se mide en pruebas de integración; no se cachea entre peticiones
  inicialmente.
- **Logout y tokens legacy.** `POST /v1/auth/logout` autenticado revoca el
  token firmado actual con `REVOKE_TOKEN` cuando el token trae `jti`. Para un
  token firmado legacy sin `jti` (emitido antes de este cambio), los tokens
  legacy se siguen aceptando hasta su expiración, pero el logout propone
  `REVOKE_ALL_TOKENS` para incrementar `token_version`: el logout es efectivo
  y cierra también las demás sesiones de esa cuenta (los otros dispositivos
  deberán iniciar sesión de nuevo). La UI informa de que se cerraron todas
  las sesiones de la cuenta cuando corresponda y limpia la sesión local; para
  tokens estáticos el endpoint devuelve 200 indicando que la revocación es
  por configuración.
- `accounts`/`revoked_tokens`/`token_version` se incluyen en snapshot y
  restore, y `CoordinatorState`/`RaftCluster` exponen las lecturas
  necesarias (`auth_material`, `accounts_snapshot`).

**Verificación de contraseña sin atajos por tipo.**

- `verify_password` no retorna antes de ejecutar el trabajo de KDF cuando la
  cuenta no existe, el registro está malformado o la contraseña no es una
  cadena: en esos casos ejecuta un cálculo dummy equivalente (mismo coste
  scrypt) y devuelve `False`. Un KDF desconocido también realiza trabajo
  dummy antes de rechazar.
- Las cuentas legacy `pbkdf2-sha256` que inician sesión correctamente se
  actualizan de forma transparente a `scrypt` mediante un comando interno
  determinista (`UPGRADE_ACCOUNT_PASSWORD`) que valida que el usuario existe
  y reemplaza sal/hash/KDF por los nuevos (calculados en la API). Si la
  actualización falla por falta de quórum, el login correcto sigue
  devolviendo token (no se bloquea el acceso) y se reintentará en el
  siguiente login; se registra el fallo. Los registros nuevos ya usan scrypt.
- Se mantiene la comparación en tiempo constante y el límite de longitud de
  contraseña.

### 1.6 Límites de tasa para mutaciones y claves

- Extender el `SlidingWindowLimiter` existente (con evicción acotada) a:
  - `POST /v1/commands`: límite configurable por usuario+IP (por defecto
    p. ej. 120 por 60 s, `SDCAL_COMMAND_RATE_LIMIT` /
    `SDCAL_COMMAND_RATE_WINDOW_S`).
  - `POST /v1/keys`: límite configurable por usuario+IP (por defecto p. ej.
    10 por 60 s, `SDCAL_KEY_RATE_LIMIT` / `SDCAL_KEY_RATE_WINDOW_S`).
  - `GET /v1/sync`: límite más alto configurable (p. ej. 240 por 60 s,
    `SDCAL_SYNC_RATE_LIMIT` / `SDCAL_SYNC_RATE_WINDOW_S`) para evitar abuso
    del snapshot/polling.
- Las rutas de auth mantienen su limitador actual. La clave del limitador
  incluye ruta + usuario (cuando se autentica) o IP del cliente; no se confía
  en `X-Forwarded-For` salvo configuración explícita futura.
- Respuesta `429` con `Retry-After` (segundos) y
  `{"detail": {"reason": "rate_limited"}}`; la UI mostrará un mensaje
  específico y reintentará más tarde.
- Pruebas: límites independientes, evicción sin fallar abiertamente, 429 con
  cabecera, y que una ruta no consume el cupo de otra.

### 1.7 Almacenamiento legacy estricto y seguridad de claves

- `pkg/security.decrypt_text` deja de pasar texto plano legacy por defecto:
  un valor sin prefijo `enc:v1:` lanza un error de formato/legacy. Igual para
  `decrypt_bytes`/`load_snapshot`: un snapshot sin prefijo `SDCE1` no se
  acepta como texto plano por defecto.
- Se ofrece una migración explícita:
  - `SQLiteStorage(..., allow_legacy_plaintext=True)` o comando
    `python -m server.cmd.sdcalctl migrate-storage --config ... --id nX`
    (replica parada) que abre el almacén en modo migración, valida el JSON
    legacy, reescribe log y snapshot cifrados de forma atómica y verifica la
    lectura cifrada. Después, la réplica arranca en modo estricto.
  - La migración exige una clave explícita: si ya existe una clave (sidecar o
    `data_key_file`/`SDCAL_DATA_ENCRYPTION_KEY_FILE`) se usa esa; si no
    existe, el operador debe pasar `--generate-key` (o crear la clave con
    permisos `0600` antes) y el comando indica qué archivo se creó y que debe
    respaldarse. La migración nunca genera una clave de forma silenciosa y
    el modo `--allow-legacy-plaintext` solo está activo durante ese comando.
  - `client/outbox.py`: función/CLI explícita de migración
    (`migrate_legacy=True`) que cifra filas legacy y luego exige cifrado; la
    lectura normal rechaza texto plano legacy con un error claro.
- Seguridad de clave por réplica: si el archivo `<db>.key` no existe pero la
  base SQLite ya existe y contiene datos (log/snapshot), `SQLiteStorage` no
  crea una clave nueva silenciosamente: falla indicando que hay que restaurar
  la clave. Solo auto-crea clave para una base nueva/vacía. La comprobación
  se hace antes de abrir/crear la clave y se prueba con una base existente
  sin sidecar.
- **Clave compartida configurada por entorno.** Si
  `SDCAL_DATA_ENCRYPTION_KEY_FILE` está definido, `key_from_environment` no
  debe crear el archivo si falta: la clave compartida debe existir y ser
  válida; si falta o no se puede leer, el proceso falla al arrancar con un
  error claro (y `sdcalctl validate` lo detecta antes). Solo los despliegues
  nuevos de `up-native.sh` generan ese archivo; una réplica/API nunca lo
  auto-provisiona. Esto aplica también a montajes de solo lectura.
- `deploy/up-native.sh` (etapa 2) aplica la misma regla a la clave compartida:
  no generar si hay volúmenes/datos existentes.

### 1.8 Paridad de snapshot/restore y adaptadores

- Todo campo nuevo del FSM (`calendar_share_sequences`, `token_version`,
  `revoked_tokens`) se serializa en `snapshot()` y se restaura con defaults
  compatibles en `from_snapshot()`. `read_snapshot()` no necesita exponer
  datos de autenticación, pero las consultas de cuentas/revocaciones deben
  estar disponibles en `CoordinatorState` y `RaftCluster`/`NativeRaftCluster`
  por la misma ruta de líder confirmado.
- `api._visible_snapshot` y `fsm.sync_for` deben aplicar exactamente las
  mismas reglas de visibilidad/redacción (pruebas cruzadas API/FSM).

## 8. Diseño elegido: Etapa 2 — Despliegue multi-host y operación

### 2.1 Validación de `cluster.yaml` (`sdcalctl validate`)

- Añadir `data_key_file` opcional al esquema de `cluster.yaml` (ruta a la
  clave compartida de 32 bytes). Validar que existe, que decodifica como
  clave AES-256 y que sus permisos no son de grupo/mundo (`0600`), igual que
  el resto de secretos.
- Validación de certificados con `cryptography`, no solo existencia:
  - la CA debe ser una CA válida (BasicConstraints) y estar vigente;
  - cada hoja debe encadenar con la CA configurada, estar vigente, tener
    clave pública coincidente con su clave privada y SAN/CN compatible con el
    host de `advertise_url` (incluyendo IP/hostname y puerto si aplica);
  - EKU/KeyUsage adecuados: `serverAuth` para servidores y `clientAuth`
    cuando el certificado se usa como cliente mTLS (las APIs que hablan con
    réplicas HTTPS y las réplicas que se llaman entre sí); los certificados
    generados por `gen-certs` deben incluir ambos usos;
  - claves privadas con permisos restrictivos (`0600`).
- Coherencia TLS: si alguna réplica usa `https://`, **todas** las APIs deben
  tener `tls_cert_file` y `tls_key_file` (cliente mTLS hacia réplicas y
  servidor HTTPS para clientes) y su `advertise_url` debe ser `https://`. Un
  API con bind no loopback no puede quedar en HTTP plano (misma regla que
  aplica `sdcald` al arrancar); los ejemplos locales loopback pueden usar
  HTTP solo con perfil local y se documenta.
- Validar longitudes/formatos de secretos: `internal_token` no vacío y de
  longitud suficiente (mínimo 32 caracteres), `auth_secret_file` ≥32 bytes,
  `api_tokens_file` JSON válido con tokens ≥32 caracteres; sin imprimir
  valores.
- `validate` debe devolver errores accionables antes de arrancar procesos y
  cubrirse con pruebas unitarias de cada caso (sin Docker).

### 2.2 Clave de datos compartida segura en `deploy/up-native.sh`

- `up-native.sh` no genera `data-encryption.key` si detecta datos existentes:
  si existe algún volumen `sdcal-data-*` o un directorio/DB de datos, y la
  clave falta, aborta con un mensaje que indique restaurar la clave o usar
  una inicialización explícita (p. ej. `SDCAL_INIT_DATA_KEY=1` solo para un
  despliegue nuevo confirmado). Si no hay datos y la clave falta, la genera
  con `0600` como hoy.
- Si la clave existe, se valida (32 bytes, permisos `0600`) y no se
  sobrescribe ni se cambia su contenido.
- `SDCAL_DATA_ENCRYPTION_KEY_FILE` puede apuntar a una clave externa; el
  script la monta en solo lectura en las réplicas y falla si no es válida.
- Pruebas con fixture de Docker/volúmenes simulados: no genera con volumen
  existente, genera en despliegue limpio, falla si la clave es inválida.

### 2.3 Secretos por archivo y publicación de APIs en `up-native.sh`

- Añadir soporte en el backend para leer secretos desde archivo mediante
  variables `SDCAL_AUTH_SECRET_FILE`, `SDCAL_API_TOKENS_FILE` y
  `SDCAL_INTERNAL_TOKEN_FILE` (el valor directo sigue funcionando para
  desarrollo/tests; si ambos existen, el archivo tiene prioridad y se
  documenta). Reutilizar para `cluster.yaml` y para contenedores.
- `up-native.sh` escribe los secretos proporcionados por el operador en
  archivos bajo `deploy/.secrets/` (permisos `0600`, directorio `0700`) o
  acepta rutas `*_FILE`, y monta esos archivos en solo lectura dentro de los
  contenedores. Deja de pasar `SDCAL_AUTH_SECRET`, `SDCAL_API_TOKENS` y
  `SDCAL_INTERNAL_TOKEN` por `-e` en `docker run` (evita exposición en
  `docker inspect`); el contenedor recibe solo las rutas `*_FILE`.
- El token interno se persiste en `deploy/.secrets/internal-token` (o se
  reutiliza el existente) para que `verify_cluster.py` y reinicios puedan
  usarlo; si el operador pasa uno, se escribe/valida en el archivo.
- Publicación de APIs: por defecto `-p 127.0.0.1:$port:8080` (loopback). Para
  publicar en otra interfaz se exige `SDCAL_API_BIND_HOST` y, si se publica
  HTTP plano fuera de loopback, `SDCAL_ALLOW_INSECURE_HTTP=1` explícito con
  aviso; la alternativa recomendada en LAN/WAN es TLS/multihost con
  `cluster.yaml` o un proxy TLS. Actualizar mensajes finales de `up-native.sh`
  y docs para reflejar el bind real.

### 2.4 Paridad de `sdcalctl` Docker/native/systemd

- `docker_run_command` debe montar también `data_key_file` (si está
  configurado) en solo lectura y pasar
  `SDCAL_DATA_ENCRYPTION_KEY_FILE=<ruta>`; verificar que las rutas de
  `cluster.yaml`, certificados y secretos montadas coinciden con las que usa
  el proceso dentro del contenedor. Documentar que `--network host` es Linux
  y que en Docker el bind de réplicas/APIs usa las direcciones del host.
- `systemd_unit` debe incluir el entorno necesario para la clave de datos
  compartida (`Environment=SDCAL_DATA_ENCRYPTION_KEY_FILE=...`) y cualquier
  variable de perfil/rutas que use el comando nativo; no debe incluir valores
  de secretos en el unit. Verificar con pruebas de renderizado.
- `--config` es autoritativo: si existen variables de entorno ambientales
  `SDCAL_INTERNAL_TOKEN`, `SDCAL_AUTH_SECRET` o `SDCAL_API_TOKENS` cuando se
  carga `cluster.yaml`, los valores del archivo deben prevalecer y el entorno
  no debe sobrescribirlos silenciosamente (limpiar/ignorar con aviso o
  rechazar si difieren; decisión: archivo gana y se registra un warning sin
  imprimir el valor). Probar con entorno contaminado.

### 2.5 Verificación remota (`verify_cluster.py`) y multihost con APIs

- `verify_cluster.py --config cluster.yaml` deja de exigir localhost:
  - carga el `ClusterConfig`, usa `advertise_url` de réplicas y APIs, CA,
    certificados cliente/servidor y archivos de token (sin imprimir
    secretos);
  - verifica `/health`/`/ready` y `/status` de cada réplica (con mTLS/token
    cuando corresponda), líder único, quórum y convergencia de
    `applied_index`;
  - verifica cada API por su URL anunciada: `/health`, `/ready`,
    `/v1/status` y una lectura autenticada (`/v1/sync` o `/v1/auth/me` con
    un token de `api_tokens_file`), comprobando que todas ven el mismo
    líder/índice;
  - por defecto es de solo lectura; una bandera explícita `--write-test`
    puede crear/consultar un evento de prueba y limpiarlo, nunca por defecto
    sobre datos reales;
  - mantiene el modo Docker actual cuando no se pasa `--config`, con la
    misma distinción de secretos.
- `validate_multihost.py`: extender el fixture para arrancar también las 3
  APIs (`sdcald --config ... --api-id ...`) con TLS y tokens, y ejercitar
  lecturas/escrituras a través de APIs durante los escenarios de fallo
  (pérdida de líder, partición, latencia, pérdida de paquetes), verificando
  respuestas 503/reintentos y consistencia eventual. Si algún escenario de
  API requiere privilegios, se documenta y se mantiene el skip existente;
  las pruebas unitarias no dependen de root/Docker.

### 2.6 HAProxy/Caddy y documentación operativa

- `haproxy_config`: usar `advertise_url` (host/puerto reales, no
  `bind_host`), añadir comprobaciones de salud por HTTPS cuando el upstream
  sea HTTPS y `ssl verify required` con `ca-file` del clúster; el frontend
  debe bindearse a una dirección configurable (no `*` por defecto en
  ejemplos) y documentar TLS de entrada. `caddy_config` debe confiar en la CA
  del clúster para upstreams HTTPS y usar los `advertise_url`.
- Ejemplos ejecutables en `deploy/examples/`: al menos un
  `cluster-localhost.yaml` que funcione con `gen-certs`/`validate`/`up` y
  plantillas para 3 hosts (2-2-1) y 5 hosts (1-1-1-1-1), con rutas y
  marcadores claramente indicados y validadas tras sustituir.
- Matrices en la documentación:
  - **colocación**: 5 hosts (1-1-1-1-1) tolera perder 2 réplicas/hosts
    cualesquiera; 3 hosts (2-2-1) tolera perder 1 host (3 réplicas siguen
    formando quórum), pero perder el host con 2 réplicas y otro con 1 deja
    solo 2; cualquier host con >2 réplicas pierde quórum al caer;
  - **puertos/firewall**: APIs (8081-8083 o los del YAML) TCP desde clientes
    o proxy TLS hacia APIs; 8090 TCP solo entre hosts de réplicas (malla
    mTLS); 22/admin para operación; nada de 6379/8265 (Ray eliminado); en
    Docker, réplicas en red interna sin publicar 8090; loopback por defecto
    en desarrollo;
  - **backup/restore** con clave compartida: respaldar una sola vez el
    archivo de clave compartida (no `n*.db.key`), o el sidecar por réplica
    si no hay clave compartida; restaurar base y clave correspondientes,
    verificar integridad/descifrado y documentar que un restore de las 5
    réplicas es una operación de desastre separada. Actualizar el runbook
    para detectar qué layout usa el clúster.
- Corregir README (y referencias obsoletas) donde diga que `/status` es
  público: solo `/health` es público; `/status`, `/metrics`, `/keys`, etc.
  requieren token interno/mTLS. Actualizar `manual-deployment.md`,
  `operations-runbook.md` y `docs/MIGRATION_LOG.md`.

### 2.7 `deploy/down.sh` seguro y con errores visibles

- Validar `SDCAL_REPLICAS` y `SDCAL_APIS` como enteros positivos (mismo
  criterio que `up-native.sh`) antes de construir nombres con `seq`.
- No ignorar fallos: eliminar contenedores/volúmenes/red por nombre,
  distinguiendo “no existe” (idempotente) de errores reales; si un volumen no
  se puede borrar (p. ej. en uso), informar y salir con código distinto de 0
  sin ocultar el fallo. La red solo se elimina si ya no quedan contenedores
  conectados; si no, se informa.
- Mantener el comportamiento destructivo documentado de `down.sh` (borra
  volúmenes) y no ejecutarlo contra datos reales en pruebas.

## 9. Diseño elegido: Etapa 3 — UI/UX, accesibilidad y pruebas

### 3.1 Sesión offline, errores tipados y timeouts

- `ui/src/lib/api.ts` introduce un tipo de error (`ApiError` con `status`,
  `reason`, `retryable`, `retryAfterSeconds`) y un `fetchWithTimeout`
  (AbortController, p. ej. 8 s configurable). Todas las llamadas (`auth`,
  `validateSession`, `applyCommand`, `sync`, `availability`, `getStatus`,
  `registerDeviceKey`) lo usan.
- `validateSession` distingue:
  - 401/403 → sesión inválida: se limpia `SESSION_KEY` y se pide login;
  - error de red/timeout/5xx → **no** se borra la sesión: se conserva la
    sesión y los datos locales, se marca offline/“sin conexión” y se
    reintenta al volver la red.
- Al arrancar sin red, la app muestra el calendario cacheado del usuario con
  la sesión conservada; si el usuario pulsa “Sincronizar” se reintenta.
- `AuthScreen`/login/register muestran mensajes específicos para 401, 422,
  429 (`rate_limited`, con “espera unos segundos”) y error de red/timeout;
  se añade `role="alert"` y asociación `aria-describedby` en los errores.

### 3.2 Estado de red/errores visible y outbox recuperable

- `TopBar` muestra estados distintos y accionables: `Online`, `Offline`
  (modo manual), `Sin conexión` (red/timeout/5xx), `Sesión vencida`
  (401), `Limitado` (429) y error de servidor; `syncError` se renderiza de
  forma persistente (banner/toast con detalle y botón de reintento/cierre),
  no solo como tooltip.
- `applyCommand`/`sync` devuelven errores tipados. Reglas de outbox:
  - `PENDING` → se envía; éxito → `SENT`.
  - `409 stale_sequence` → `STALE` (requiere revisión del usuario).
  - `409`/`422` deterministas de negocio → `Rejected` con razón visible.
  - `401/403` → no se marca `Rejected`: se pausa el envío, se conserva el
    outbox y se muestra sesión vencida; tras reautenticar se reanuda.
  - `408/429/5xx`/red/timeout → `503 Retry` (o `Retry`) con `attempts`,
    backoff exponencial acotado y respeto de `Retry-After`; no se pierde el
    comando. Se evita que un fallo transitorio bloquee eventos distintos
    (se mantiene el bloqueo por `uid` para respetar secuencias).
- El inspector (`DistributedInspector`) muestra por cada item estado,
  error, intentos y acciones **Reintentar** (vuelve a `PENDING`, resetea
  intentos/backoff) y **Descartar** (elimina el item; si era una creación
  optimista sin confirmar, revierte el evento local o lo marca para
  reconciliación). Los items terminales (`SENT`, `Rejected`, `STALE`) se
  muestran de forma acotada y el badge de pendientes cuenta solo los
  accionables (no `SENT`); se añade limpieza de terminales antiguos con
  límite (p. ej. 200) sin borrar los que requieren acción.
- Los eventos optimistas rechazados no desaparecen en silencio: se mantienen
  marcados como “No sincronizado/Rechazado” con el error y acciones de
  reintentar/descartar/editar, y se reconcilian con el snapshot del servidor.

### 3.3 Secuencias locales y reconciliación correctas

- Centralizar en un reducer/helper (`applyLocalEnvelope` o equivalente) las
  reglas de secuencia del FSM para el estado optimista:
  - `REPLY` usa la secuencia actual del evento y **no** la incrementa;
  - `REQUEST` de actualización, `COUNTER`, `DECLINECOUNTER`, `REANCHOR`,
    `CANCEL`, `CLOSE_POLL`, `REOPEN` usan `actual + 1` y actualizan
    `event.sequence` al enviarse/encolarse;
  - `REQUEST` de creación usa 1; `SHARE_CALENDAR` usa la secuencia por
    calendario descrita en 1.4;
  - tras un `REPLY`, `COUNTER` o `CANCEL`, el siguiente comando del mismo
    evento debe construir el envelope con la secuencia esperada por el
    servidor (no con el `currentDetailEvent.sequence` obsoleto). El outbox
    bloquea por `uid` hasta que el comando anterior se resuelva y al
    reintentar usa la secuencia original del item.
- **Sincronización de shares y recuperación de `STALE`.** El snapshot de
  `sync_for` incluye `share_sequences` del propietario; al reconciliar, la UI
  actualiza su mapa local con el máximo y, si hay un share `STALE`, ofrece
  recargar el snapshot y reaplicar con la secuencia actual + 1 y un `msg_id`
  nuevo, o descartarlo; nunca reintenta el mismo número. Los shares
  pendientes conservan su secuencia y se ordenan por calendario.
- Al llegar el snapshot/sync del servidor se reemplaza la secuencia local
  por la del servidor para eventos confirmados; los pendientes conservan su
  secuencia y se ordenan por `uid`.
- Pruebas unitarias del reducer para cada tipo de comando, incluyendo
  `REPLY` seguido de `CANCEL`, `COUNTER` seguido de `REANCHOR`, errores
  `stale_sequence` y bootstrap/reaplicación de secuencia de shares en un
  cliente nuevo.

### 3.4 Sincronización incremental y almacenamiento eficiente

- El polling de 3 s deja de descargar el snapshot completo cada vez:
  - en carga inicial, cambio de usuario o recuperación se pide
    `include_snapshot=true`;
  - el polling normal pide páginas incrementales (`include_snapshot=false`)
    desde el cursor y solo pide snapshot si el servidor lo indica (historia
    compactada/cursor antiguo) o si hay un error de reconciliación;
  - si no hay entradas nuevas ni cambios de snapshot, no se reescriben
    `EVENTS_KEY`/`SHARES_KEY` ni se re-renderiza estado innecesariamente;
  - se pausa o reduce la frecuencia con la pestaña oculta
    (`visibilitychange`) y se aplica backoff exponencial ante errores de
    red/5xx/429; al volver online se sincroniza inmediatamente;
  - se limita el tamaño del log reconciliado en memoria/`entries` para no
    crecer indefinidamente.
- `getStatus`/availability se ajustan para no competir con el sync y
  manejar errores tipados; el estado `online` se deriva del resultado real
  de red/servidor.

### 3.5 Outbox por usuario y almacenamiento seguro

- Claves de outbox por despliegue y usuario:
  `sd-calendar-outbox:<deployment>:<user>`. `getOutbox(user)`,
  `enqueue(user, envelope)`, `updateOutbox(user, msgId, patch)` y helpers
  asociados; la UI y el inspector usan solo el outbox del usuario activo.
- Migración única del formato global `sd-calendar-outbox`: al cargar, se
  reparten los items por `envelope.sender_id` en sus claves por usuario (sin
  perder items) y se elimina la clave legacy solo cuando todos se migraron
  correctamente; si hay datos corruptos se conserva una copia/aviso en lugar
  de borrar silenciosamente.
- Cursor y datos de eventos/shares siguen por usuario (como hoy); el outbox
  no permite que un usuario envíe comandos firmados por otro.
- Todos los accesos a `localStorage` pasan por helpers seguros que capturan
  `QuotaExceededError`/`SecurityError`, muestran un aviso no bloqueante y
  ofrecen limpiar items `SENT`/caché; nunca rompen el render.

### 3.6 Accesibilidad, teclado y responsive

- Componente/hook compartido de modal: `role="dialog"`, `aria-modal`,
  `aria-labelledby`/`aria-describedby`, foco inicial, trampa de foco,
  cierre con `Escape`, clic en backdrop y restauración del foco al cerrar.
  Aplicar a `EventModal`, `EventDetailModal`, `CreateCalendarModal`,
  `ShareCalendarModal` y el diálogo de borrado de calendario.
- Popovers de `TopBar` con `aria-expanded`, `aria-controls`,
  `aria-haspopup`, cierre con `Escape`, foco gestionado y navegación por
  teclado; botones con `type="button"` y etiquetas accesibles.
- `CalendarGrid`:
  - eventos como elementos focusables/activables por teclado (Enter/Espacio)
    con etiquetas accesibles que incluyan título/hora/estado;
  - selección/creación por puntero con Pointer Events (ratón, táctil, lápiz)
    y `touch-action` adecuado, manteniendo la creación rápida;
  - layout de solapamientos: agrupar eventos solapados por día y repartir
    columnas/ancho para que no se oculten unos a otros, con z-index y
    duración mínima legible; tooltips/expansión en vistas mensual/agenda;
  - navegación por teclado en vistas mes/año/agenda y estados de foco
    visibles.
- CSS responsive:
  - breakpoints para tablet/móvil: sidebar como drawer superpuesto con
    backdrop, topbar compacta/wrap, controles táctiles ≥40 px, grid con
    scroll horizontal controlado o vista agenda priorizada en pantallas
    estrechas;
  - modales con `max-width: calc(100vw - 2rem)`, `max-height: 90vh`,
    `overflow-y: auto`; popovers dentro del viewport; sin recortes de
    formularios/botones;
  - respeto de `prefers-reduced-motion` en animaciones existentes.

### 3.7 Límites de error, cuota y errores asíncronos

- Añadir `ErrorBoundary` en la raíz con pantalla de recuperación (recargar,
  limpiar caché local/outbox con confirmación) y registro del error sin
  exponer secretos.
- Revisar handlers asíncronos (`savePersonal`, `saveGroup`, `sendReply`,
  `sendSimpleCommand`, `queueEnvelope`, `saveCalendarShare`,
  `deleteCustomCalendar`, etc.): todos esperan/atienden errores y muestran
  feedback; no quedan promesas sin manejar que pierdan fallos de guardado.
- Manejo de cuota de `localStorage`/`IndexedDB` (si aplica) y de datos
  corruptos: helpers devuelven estado seguro, avisan al usuario y ofrecen
  limpieza; no se borra el outbox pendiente sin confirmación.

### 3.8 Correcciones menores de UI

- `Sidebar`: el indicador de “tiene shares” del calendario personal usa
  `props.shares` real (no el `existingShare` del modal cerrado); revisar los
  indicadores de grupo/calendarios personalizados con la misma lógica.
- `conflicts.ts`/`CalendarGrid`/`EventModal`: `localConflict` excluye el
  propio evento (`uid`) y eventos `CANCELLED`/`EXPIRED`, y se usa de forma
  coherente para marcar conflictos y avisar al crear/editar (sin
  auto-conflictos ni funcionalidad muerta); la comprobación de disponibilidad
  del modal sigue usando la API/estado real.
- Etiquetas legibles en español para estados (`CONFIRMED`, `PROPOSED`,
  `CANCELLED`, `EXPIRED`, `NOT_CONFIRMED`, `LATE_*`), `partstat`, reglas de
  confirmación, permisos de share y tipos de comando; no mostrar enums crudos
  al usuario final.
- Título consistente “SD Calendar” en `index.html` y marca (corregir
  “DS Calendar”).
- Mensajes de 429/red/timeout en login/registro y en la app; textos de error
  claros y sin jerga innecesaria.

### 3.9 Arnés de pruebas de UI

- Añadir `vitest`, `@testing-library/react`, `@testing-library/user-event`
  y `jsdom` como devDependencies; configurar entorno jsdom y setup
  (`ui/vitest.config.ts` o configuración en Vite) y scripts
  `"test": "vitest run"`, `"test:watch": "vitest"`.
- Cobertura mínima:
  - libs: `api` (timeouts, errores tipados 401/429/red, logout),
    `outbox` (por usuario, migración legacy, reintentos/descarte, límites),
    reducer de secuencias, reconciliación de sync, helpers de conflicto y
    almacenamiento seguro;
  - componentes: sesión offline conservada, banner de error/reintento,
    outbox con acciones, modal (foco/Escape/aria), popovers, estados de
    red, mensajes 429 y etiquetas legibles.
- `npm run build` debe seguir pasando y `ui/dist/` se reconstruye en cada
  etapa que toque UI. No se añade dependencia de pruebas E2E con navegador
  real ni de backend en ejecución para los tests unitarios.

## 10. Estrategia de pruebas y verificación

### Etapa 1

- Pruebas nuevas/actualizadas en `server/tests/`:
  - firma: fallo de consulta de claves → 503 sin proponer; modo estricto;
    clave no registrada; índice de unicidad y límite de claves;
  - lecturas: líder sin quórum → 503; líder obsoleto que pierde mayoría no
    sirve lecturas; lectura confirmada tras recuperar quórum; timeout de
    barrera; un nodo;
  - snapshots: snapshot > límite de cuerpo transferido por chunks,
    reanudación/idempotencia, crash a mitad sin corromper estado, cambio de
    término aborta, compatibilidad con `InstallSnapshot` legacy y detección
    de digest inválido;
  - FSM: visibilidad pública vs freebusy en API y FSM, freebusy con
    calendarios personalizados/ventanas manuales, conflicto de editor vs
    organizador, registro idempotente, replay de `SHARE_CALENDAR` tras
    evicción de `seen`, bootstrap de `share_sequences` en snapshot, huecos
    aceptados y `stale_sequence` rechazado, caps de
    claves/ventanas/shares/participantes, snapshot/restore de campos nuevos;
  - auth: tokens revocados/versión, logout individual y logout de token
    legacy que revoca todas las sesiones de la cuenta, tokens legacy,
    upgrade de PBKDF2 a scrypt, tiempos/errores de contraseña,
    `auth_material` acotado y sin hashes, rate limits de
    commands/keys/sync con 429 y `Retry-After`;
  - storage: texto plano legacy rechazado por defecto, migración explícita
    de Raft y outbox (con clave existente o `--generate-key`), base existente
    sin clave falla cerrado, `SDCAL_DATA_ENCRYPTION_KEY_FILE` ausente falla
    al arrancar sin crear el archivo.
- Ejecutar `pytest` completo con `/tmp/opencode/sdcal-venv/bin/pytest`.
- Actualizar `docs/MIGRATION_LOG.md` con la etapa 1.

### Etapa 2

- Pruebas de `ctl.py`/config para validación de TLS (cadena, SAN, EKU,
  clave, permisos), requisito de TLS de APIs, `data_key_file`, precedencia
  de `cluster.yaml` sobre entorno, render de Docker/systemd/HAProxy/Caddy.
- Pruebas de `up-native.sh`/`down.sh` con fixtures falsos de Docker/curl
  (sin contenedores reales): generación de clave solo en limpio, secretos por
  archivo, bind loopback, validación de counts y fallos de volúmenes.
- Pruebas de `verify_cluster.py` con configuración no localhost y TLS
  simulados; pruebas de `validate_multihost.py` para topologías/API sin
  requerir root en CI.
- Verificar que los ejemplos de `cluster.yaml` son coherentes con el esquema
  (y que el ejemplo localhost pasa `validate` tras `gen-certs` en un
  directorio temporal de prueba si el entorno lo permite; si no, prueba de
  carga/validación del YAML).
- Ejecutar `pytest` completo y actualizar `docs/MIGRATION_LOG.md` con la
  etapa 2.

### Etapa 3

- `cd ui && npm test` (Vitest) y `npm run build`; reconstruir `ui/dist/`.
- Ejecutar también `pytest` completo para confirmar que no se rompió nada
  del backend por cambios de contrato (p. ej. logout, secuencia de shares).
- Actualizar `docs/MIGRATION_LOG.md` con la etapa 3 y, si aplica,
  README/AGENTS para documentar `npm test`.

## 11. Orden de implementación, commits y compatibilidad

1. **Etapa 1** en commits atómicos por bloque (firma/claves, lecturas,
   snapshots, FSM, auth/rate limits, storage legacy), cada uno con sus
   pruebas; al cerrar la etapa, suite completa verde y changelog.
2. **Etapa 2** en commits por bloque (validación/config, up-native/down.sh,
   ctl Docker/systemd/HAProxy, verifier/multihost, docs/ejemplos); suite
   completa y changelog.
3. **Etapa 3** en commits por bloque (API/errores/outbox, secuencias/sync,
   accesibilidad/responsive, fixes menores, arnés Vitest y pruebas); build
   de UI, `npm test`, `pytest` completo, changelog y `ui/dist/`.

La UI se actualiza en la etapa 1 solo en lo mínimo necesario para el contrato
de `SHARE_CALENDAR` (secuencia por calendario) y la llamada a logout; el
resto del trabajo de UI se concentra en la etapa 3. Si durante la
implementación aparece un cambio de contrato adicional, se incluye en la
misma etapa que lo exige y se documenta en el changelog. Cada etapa se
commitea y se pushea a `origin` antes de comenzar la siguiente.

## 12. Lo que queda a decisión del builder

- Nombres exactos de mensajes/campos del protocolo de chunks y de las
  tablas/archivos de staging, siempre que cumplan la atomicidad, el límite
  de cuerpo y la compatibilidad descrita.
- Mecánica exacta de la barrera ReadIndex dentro del runtime (coalescing de
  lecturas concurrentes, tiempo de espera por defecto y cómo se expone en
  `/status`), respetando que no se mantiene el lock durante RPC y que se
  devuelve 503 si no hay quórum.
- Constantes concretas de caps/rate limits dentro de los órdenes de magnitud
  indicados y nombres de variables de entorno, documentándolos.
- Diseño visual concreto de banners/toasts, inspector de outbox, drawer
  móvil y layout de solapamientos, manteniendo el estilo actual.
- Elección exacta de utilidades/estructura de tests Vitest y helpers de
  almacenamiento seguro.
- Detalles de los ejemplos `cluster.yaml` y de las plantillas de
  documentación, siempre que sean válidos contra el esquema y no incluyan
  secretos reales.

## 13. Criterios de aceptación

- No queda ninguna ruta de seguridad que acepte una petición cuando falla
  una comprobación de clave/autenticación o cuando el líder no confirma
  quórum.
- Un snapshot grande se replica y recupera de forma fiable, con pruebas de
  fallo/reanudación; los snapshots pequeños siguen siendo compatibles.
- El FSM y la API aplican las mismas reglas de visibilidad/freebusy, los
  conflictos usan al organizador al editar, el registro y los shares son
  idempotentes/anti-replay (con `share_sequences` expuesto para bootstrap y
  recuperación de `STALE`), y los límites acotan el estado.
- La autenticación usa un `auth_material` por usuario (sin exponer hashes ni
  revocaciones ajenas), una sola barrera confirmada por petición de comando,
  y el logout revoca de forma efectiva: por `jti` en tokens nuevos y
  revocando todas las sesiones de la cuenta si el token es legacy sin `jti`.
- El almacenamiento legacy exige migración explícita con clave existente o
  `--generate-key`, nunca genera una clave nueva sobre datos existentes, y
  una clave compartida configurada por `SDCAL_DATA_ENCRYPTION_KEY_FILE` que
  falta hace fallar el arranque en lugar de crearse.
- `sdcalctl validate` detecta TLS/claves/secretos inválidos; `up-native.sh`
  no regenera la clave con datos existentes, no pasa secretos por `-e` y
  publica en loopback por defecto; Docker/native/systemd/HAProxy tienen
  paridad y la documentación (incluido README y backup/restore) es correcta.
- `verify_cluster.py` y `validate_multihost.py` cubren APIs/TLS/topologías
  remotas; `down.sh` valida counts y no oculta fallos.
- La UI conserva sesión offline, distingue y muestra 401/429/red/5xx, permite
  reintentar/descartar outbox, mantiene secuencias correctas, sincroniza de
  forma incremental, aísla outbox por usuario, es accesible/teclado/táctil/
  responsive, tiene ErrorBoundary/cuota manejados y pruebas Vitest.
- `pytest` completo y `cd ui && npm run build` (y `npm test` desde la etapa
  3) pasan antes de declarar terminada cada etapa; `docs/MIGRATION_LOG.md`
  refleja cada etapa.
