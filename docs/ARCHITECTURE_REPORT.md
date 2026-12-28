# Informe de arquitectura — SD Calendario sin Ray

**Proyecto:** SD Calendario — Sistema Distribuido de Calendario Compartido  
**Entrega:** hito del 1 de enero de 2027 (informe de arquitectura sin Ray)  
**Evidencia de cierre:** 2026-12-28 UTC  
**Alcance:** arquitectura, garantías, operación de extremo a extremo y prueba reproducible de caída simultánea de dos nodos lógicos.

> **Límite de alcance de la evidencia.** La topología lógica de producción son
> cinco nodos con una réplica Raft cada uno (`n0..n4`) y tres APIs en tres
> nodos distintos. Las pruebas de este informe ejecutan esos nodos lógicos con
> red, datos y ciclo de vida propios sobre un único host Linux (namespaces de
> red y procesos separados). Los perfiles `lan` y `wan` son **emulaciones
> locales** de latencia, jitter y pérdida aplicadas con `tc netem` sobre esos
> namespaces; **no** se ejecutó ninguna prueba en una LAN o WAN física ni en
> máquinas separadas. Por tanto, la evidencia demuestra tolerancia al fallo de
> dos nodos lógicos bajo perfiles de red simulados, pero **no** tolerancia al
> fallo del host físico que aloja todos los procesos ni al comportamiento de
> una red física real. Esta limitación se repite en las conclusiones de cada
> escenario.

---

## 1. Servicio y garantías

### 1.1 Servicio ofrecido

SD Calendario es un calendario compartido con cuentas de usuario, eventos
personales y de grupo, invitaciones y ciclo de vida de eventos, disponibilidad,
detección de conflictos, compartición de calendarios con invitaciones y
respuesta, y sincronización incremental. El cliente web y el cliente Python
offline pueden crear y modificar eventos, consultar disponibilidad y
sincronizar el estado.

La arquitectura separa dos planos:

- **Plano de servicio:** tres APIs FastAPI sin estado persistente, cada una
  capaz de atender cualquier petición y de redirigir las escrituras al líder
  Raft vigente.
- **Plano de consenso y datos:** cinco réplicas Raft `n0..n4`; cada réplica
  mantiene su propia base SQLite cifrada, su término y voto persistentes, su
  log replicado y una copia determinista del estado del calendario.

La fuente de verdad es el log replicado por consenso. Las APIs no guardan
estado del calendario: pueden reiniciarse o perderse sin afectar al consenso.
La UI prueba las bases `/api/1`, `/api/2` y `/api/3` y conmuta a otra cuando una
API falla o devuelve `5xx`.

### 1.2 Garantías de seguridad y consistencia

| Garantía | Implementación actual | Evidencia y límite |
| --- | --- | --- |
| Un solo líder por término | Elección Raft con pre-voto, voto persistente y solo votos para logs al menos tan actualizados; el líder exige quórum de votos. | `server/ray_app/consensus/node.py`; monitor `one-leader-per-term` con `0` violaciones en T17 y en los escenarios `two-host-loss` con perfiles LAN/WAN emulados localmente (9 y 21 barridos, respectivamente). |
| Las escrituras confirmadas se aplican en orden y una sola vez | El líder persiste la entrada antes de replicarla; solo confirma entradas del término actual replicadas en mayoría; la FSM es determinista y deduplica por `(sender_id, msg_id)`. | `server/ray_app/consensus/node.py`, `server/ray_app/fsm.py`; `no-duplicate-writes` y comprobación de historial único en `two-host-loss`. |
| Lecturas sin quórum no se sirven como si el clúster estuviera sano | `NativeRaftCluster.status()` confirma líder en dos barridos, exige `alive_replicas >= quorum_size` y `quorum_confirmed` reciente en el líder. `call_leader()` rechaza la lectura con `NoLeaderError("raft: leader has no confirmed quorum")`; la API la traduce a `503`. | `server/native/cluster.py`, `server/native/replica.py`, `server/ray_app/api.py`; pruebas `test_native_cluster_rejects_leader_reads_without_quorum_confirmation` y `test_native_cluster_rejects_unconfirmed_leader_quorum_and_writes`. |
| Tolerancia a pérdida de hasta dos réplicas | Quórum 3 de 5. Con `1-1-1-1-1` la pérdida de dos nodos deja tres réplicas y permite elegir líder y confirmar escrituras. | `two-host-loss` con perfiles LAN/WAN emulados localmente; T17 histórico (también emulado localmente) `host-loss`, `minority-partition`, `isolated-leader` y `rolling-restart`. |
| Tolerancia a pérdida de hasta dos APIs | Las tres APIs son sin estado; la UI conmuta entre bases y el cliente puede reintentar otra API. | `ui/src/lib/api.ts`; documentación y pruebas de failover; el script histórico `caos-any-two.sh` cubrió las 28 parejas de contenedores (cobertura histórica, no reejecutada en esta entrega). |
| Durabilidad local | SQLite con `journal_mode=WAL` y `synchronous=FULL`; log y snapshots cifrados con AES-256-GCM; log escrito antes de mutar el estado en memoria; snapshots y compactación. | `server/ray_app/consensus/storage.py`, `pkg/security.py`; pruebas `test_encryption.py`, T17 `replica-restart` y `empty-data-replacement`. |
| Integridad de la identidad y de los comandos | Tokens Bearer firmados con `SDCAL_AUTH_SECRET`; contraseñas con scrypt y sal por cuenta; claves de dispositivo Ed25519 y verificación de firma cuando existe clave registrada; `SDCAL_REQUIRE_SIGNATURES=1` para modo estricto. | `server/ray_app/auth.py`, `pkg/protocol/envelope.py`, `server/ray_app/api.py`; pruebas de autenticación y endurecimiento. |
| Confidencialidad y autenticación entre componentes | mTLS con CA propia entre APIs y réplicas, y entre réplicas; `X-SDCAL-Internal-Token` en endpoints internos; TLS obligatorio en listeners públicos fuera de loopback salvo opt-in explícito de desarrollo. | `server/native/tls.py`, `server/native/auth.py`, `server/cmd/sdcald.py`, `server/cmd/sdcal_replica.py`; pruebas mTLS y seguridad. |

**Matiz sobre lecturas.** La comprobación actual evita que un líder aislado o
sin confirmación reciente de quórum responda lecturas, y exige dos barridos de
estado para confirmar líder y término. No es un protocolo de *read-index* con
barrera de log: es una lectura del estado aplicado en el líder con confirmación
reciente de mayoría dentro de la ventana de timeout de elección. El informe no
afirma una garantía formal de linealizabilidad más fuerte que esa comprobación.

### 1.3 Garantías de disponibilidad y modelo de fallos

- **Liveness bajo quórum:** si al menos 3 de 5 réplicas están alcanzables y
  los timeouts del perfil permiten elegir líder, el sistema vuelve a aceptar
  escrituras y lecturas. Si no hay quórum, `/ready` devuelve `503`, las
  escrituras no se confirman y las lecturas no se sirven como válidas.
- **Fallos cubiertos:** caída de proceso o de nodo lógico, fallo del líder,
  pérdida o partición de red, latencia y pérdida de paquetes, reinicio de una
  réplica desde su SQLite, sustitución con directorio vacío y reintentos de
  comandos.
- **Fallos no cubiertos por la implementación:** comportamiento bizantino,
  corrupción simultánea de una mayoría, pérdida de más de dos réplicas sin
  quórum, pérdida de la clave de cifrado sin respaldo, fallo del host físico
  único y comportamiento en una LAN/WAN física en máquinas separadas (solo se
  emulan perfiles de red localmente). Los payloads de eventos no tienen cifrado
  extremo a extremo: el servidor debe leerlos para aplicar reglas de negocio.

---

## 2. Arquitectura sin Ray

### 2.1 Vista de componentes y flujo

```text
 Navegador / UI React + Vite                         Cliente Python offline
        │  /api/1, /api/2, /api/3                           │ outbox SQLite
        ▼                                                    ▼ HTTPS/HTTP
 ┌────────────────────┐  ┌────────────────────┐  ┌────────────────────┐
 │ api-1 (FastAPI)    │  │ api-2 (FastAPI)    │  │ api-3 (FastAPI)    │
 │ sin estado         │  │ sin estado         │  │ sin estado         │
 └─────────┬──────────┘  └─────────┬──────────┘  └─────────┬──────────┘
           └───────────────────────┼───────────────────────┘
                                   │ NativeRaftCluster: /status, /propose,
                                   │ /state, /sync, /accounts, /keys
                 HTTPS/mTLS + X-SDCAL-Internal-Token
                                   ▼
        ┌──────────────┬──────────────┬──────────────┬──────────────┬──────────────┐
        │ n0           │ n1           │ n2           │ n3           │ n4           │
        │ RaftReplica  │ RaftReplica  │ RaftReplica  │ RaftReplica  │ RaftReplica  │
        │ FastAPI HTTP │ FastAPI HTTP │ FastAPI HTTP │ FastAPI HTTP │ FastAPI HTTP │
        │ CalendarFSM  │ CalendarFSM  │ CalendarFSM  │ CalendarFSM  │ CalendarFSM  │
        │ n0.db + key  │ n1.db + key  │ n2.db + key  │ n3.db + key  │ n4.db + key  │
        └──────────────┴──────────────┴──────────────┴──────────────┴──────────────┘
                 uno por nodo lógico en LAN/WAN (1-1-1-1-1)
```

Las réplicas intercambian los mensajes Raft entre sí mediante `POST /message`
con codec JSON versionado y mTLS. No existe un nodo coordinador, head, GCS,
dashboard ni actor Ray. El líder es
una de las cinco réplicas Raft y puede ser reemplazado por elección. Cada
réplica es un proceso Python independiente con un hilo de ticks y un pool de
envío HTTP; cada API es un proceso independiente que construye un
`NativeRaftCluster` apuntando a las cinco réplicas.

### 2.2 Ausencia de Ray y compatibilidad de nombres

- `pyproject.toml` solo declara `fastapi`, `uvicorn`, `cryptography` y `PyYAML`
  como dependencias de ejecución; no contiene `ray` ni `ray[client]`.
- `server/ray_app/` conserva el nombre histórico del paquete para no romper
  imports y pruebas, pero no contiene runtime Ray ni importa Ray. El runtime
  nativo vive en `server/native/` y el consenso reutilizable en
  `server/ray_app/consensus/`.
- `server/ray_app/raft_actor.py` define `RaftReplica`, una clase Python normal;
  no es un actor Ray. `server/native/replica.py` la envuelve en
  `ReplicaRuntime`, que serializa ticks y mensajes con un lock y libera el lock
  durante los envíos HTTP.
- Las pruebas `test_ray_removed.py` y `test_deploy_native.py` comprueban que
  los módulos y artefactos Ray fueron eliminados y que el despliegue usa las
  imágenes y procesos nativos.

### 2.3 Topología, aislamiento lógico y placement estricto

La configuración multihost (`cluster.yaml`) es la fuente de verdad para los
perfiles `lan` y `wan`:

- exactamente cinco réplicas con IDs estables `n0..n4`;
- exactamente tres APIs `api-1..api-3`;
- en `lan`/`wan`, **una réplica por nodo lógico** y las **tres APIs en tres
  nodos distintos**.

`ClusterConfig.placement_violations()` implementa esa regla y
`validate_cluster()` de `server/native/ctl.py` rechaza la configuración con
`CtlError` antes de iniciar el despliegue. El perfil `local` mantiene la
convivencia de varios componentes en un mismo host para desarrollo. El harness
`deploy/validate_multihost.py` solo construye la distribución `1-1-1-1-1`; la
distribución histórica `2-2-1` de T17 ya no es aceptada por la validación
estricta y solo queda registrada como resultado histórico en
`docs/MIGRATION_LOG.md` (sus JSON brutos no están en el repositorio).

El harness crea cinco namespaces de red y nombres lógicos `host-a..host-e`,
un bridge `sdcal17br`, un par veth por host, certificados mTLS de proyecto,
token interno y procesos `sdcal_replica` uno por namespace. Aplica latencia y
pérdida con `tc netem` y particiones con `iptables`, y puede reejecutarse en
un espacio de usuario/red no privilegiado con `unshare -Urnm`. Los hosts
`api-node-1..api-node-3` son etiquetas lógicas distintas para las APIs en la
configuración del harness; el host físico sigue siendo uno.

### 2.4 Flujo de escritura, lectura, sincronización y recuperación

1. **Escritura:** la API autentica el Bearer, valida identidad del remitente,
   comprueba la firma Ed25519 si procede y construye/recibe el comando. Para
   `REQUEST` de grupo y `SHARE_CALENDAR` valida además que los usuarios
   referenciados existan consultando el snapshot de cuentas. `SHARE_CALENDAR`
   acepta permisos `freebusy`, `details` o `edit` y deja a los destinatarios
   como invitación pendiente hasta que respondan; `RESPOND_CALENDAR_SHARE`
   solo acepta (`ACCEPTED`/`DECLINED`) una invitación pendiente del remitente.
   Después llama a `cluster.propose(command)`.
2. **Descubrimiento del líder:** `NativeRaftCluster.propose()` obtiene el líder
   mediante dos barridos consecutivos de `/status`; exige coincidencia de
   líder y término y que ninguna réplica reporte un término mayor. Si no hay
   líder confirmado falla de inmediato; si falla una petición al líder,
   reintenta hasta tres intentos.
3. **Propuesta y commit:** la réplica líder recibe `POST /propose`, añade la
   entrada al log, la persiste cifrada en SQLite, la replica con
   `AppendEntries` por HTTP y confirma cuando una mayoría del término actual
   la ha replicado. Al aplicar el log, `CalendarState` ejecuta la FSM
   determinista y devuelve el resultado; el cliente recibe `200` con
   `applied_index`, o `503` si no hubo quórum.
4. **Reintentos idempotentes:** un reintento con el mismo `sender_id` y
   `msg_id` devuelve el resultado original con `deduplicated: true` y no crea
   una segunda entrada en el estado. La FSM mantiene una ventana acotada de
   historial y de IDs vistos.
5. **Lectura y consultas sobre estado aplicado:** `/v1/kv/{key}`,
   `/v1/availability`, `/v1/conflicts`, `/v1/sync`, `GET /v1/users/search`,
   `POST /v1/users/validate`, la comprobación de cuentas en `POST
   /v1/auth/login` y las validaciones de usuarios/claves que preceden a una
   escritura usan el snapshot del líder cuando el clúster está configurado.
   La fachada exige quórum confirmado antes de llamar al líder y la API
   convierte `NoLeaderError` en `503`. `GET /v1/status` devuelve el estado
   agregado (incluido `quorum_available`) sin exigir quórum y `GET
   /v1/auth/me` solo valida el Bearer; `/ready` sí responde `503` sin quórum.
6. **Sincronización incremental:** `/v1/sync` devuelve entradas aplicadas
   posteriores al cursor y, opcionalmente, un snapshot; el cliente offline
   guarda un `sync_state` y reconcilia eventos remotos. La UI mantiene una
   cola local de comandos y reintenta los fallos transitorios. Las consultas
   incrementales esperan hasta 2 s por una entrada aplicada y se despiertan
   al avanzar el índice Raft; si no hay cambios, responden al vencer el plazo.
7. **Snapshots y recuperación:** al superar el umbral de entradas aplicadas se
   toma un snapshot y se compacta el prefijo del log. Una réplica que se
   reinicia restaura snapshot + meta + log desde SQLite; si está vacía o
   atrasada, el líder le envía entradas faltantes o `InstallSnapshot`.
8. **Mantenimiento de certificados y claves:** `gen-certs` crea la CA del
   proyecto y certificados hoja por réplica/API; la rotación de hoja y la
   rotación completa de CA están documentadas en el runbook. Cada réplica usa
   por defecto su propia clave en `n*.db.key` junto a su base, o una clave
   compartida configurada con `SDCAL_DATA_ENCRYPTION_KEY_FILE` o
   `SDCAL_DATA_ENCRYPTION_KEY`; la clave correspondiente debe respaldarse
   junto con la base.

### 2.5 Justificación de Python frente a Go

**Decisión:** se mantiene Python 3.10+ para el plano de control y las APIs.

Razones concretas de la entrega:

- El prototipo Ray anterior, la FSM del calendario, el protocolo de
  sobres, la autenticación, las pruebas y las herramientas de operación ya
  estaban implementados y probados en Python. Reescribir en Go habría
  duplicado dos veces la lógica crítica de consenso y FSM, con riesgo de
  divergencia semántica y sin presupuesto de pruebas suficiente para una
  segunda implementación.
- Las dependencias actuales son acotadas y verificables: FastAPI/Uvicorn para
  HTTP, `cryptography` para primitivas criptográficas, `sqlite3` de la
  biblioteca estándar para persistencia local y PyYAML para configuración.
  Ninguna de ellas implementa Raft, elección, replicación, detección de
  conflictos ni control de concurrencia por nosotros.
- El modelo de ejecución es principalmente E/S y serialización: cada réplica
  usa un lock de consenso para ordenar ticks y RPC, y libera el lock durante
  los envíos HTTP. El GIL no impide el paralelismo de E/S; las pruebas
  ejecutadas localmente con perfiles emulados muestran elección, escrituras y
  recuperación dentro de los timeouts de los perfiles LAN (timeout de
  transporte 0.3 s, elección 1.5–3 s) y WAN (1.0 s, 3–6 s).
- La mantenibilidad y la trazabilidad didáctica pesan más que el rendimiento
  máximo: el código de consenso y la FSM son legibles, inspeccionables y
  cubiertos por una suite amplia.

**Límite honesto:** no se ha ejecutado un benchmark comparativo contra Go. Si
el objetivo futuro fuera mayor throughput de CPU, latencia muy baja o
aislamiento estricto de múltiples núcleos sin GIL, Go sería un candidato
razonable para reescribir el plano de consenso; para esta entrega, el coste y
el riesgo de una segunda implementación superan el beneficio.

### 2.6 Librerías que no ocultan operaciones distribuidas

| Librería / componente | Uso real | Qué queda implementado en el proyecto |
| --- | --- | --- |
| FastAPI + Uvicorn | Enrutado HTTP, validación de entrada y servidor ASGI de APIs y réplicas. | Todas las rutas, autenticación, control de acceso, verificación de firmas, propagación de errores y endpoints internos. |
| `cryptography` | Primitivas X.509/ECDSA, Ed25519 y AES-256-GCM. | Formato de sobres, entrada canónica de firma, flujo de registro/verificación de claves, formato cifrado `enc:v1:`/`SDCE1`, gestión de AAD y claves. |
| `sqlite3` (stdlib) | Motor local transaccional por réplica y outbox cliente. | Esquema de meta/log/snapshot, WAL/full sync, cifrado de columnas/blob, bloqueo exclusivo sidecar, backup y recuperación. |
| PyYAML | Carga de `cluster.yaml`. | Validación de esquema, resolución de rutas, reglas de placement, validación de secretos y certificados. |
| React + Vite | Interfaz web y proxy de desarrollo. | Conmutación de APIs, manejo de errores, proyección local/outbox, clientes HTTP y tipos de protocolo. |
| `client/outbox.py` | Cliente offline con SQLite. | Cola persistente, cifrado de comandos/errores, reconciliación de conflictos, reintentos y estado de sincronización. |
| Consenso | **No hay librería Raft, actor framework ni coordinador externo.** | `server/ray_app/consensus/`: pre-voto, elección, términos/votos persistentes, `AppendEntries`, `InstallSnapshot`, commit por mayoría, compactación y aplicación de la FSM. |

### 2.7 Tabla de decisiones Ray frente a nativo

| Área | Prototipo Ray histórico (`be70bbd`, Ray 2.61.0) | Decisión nativa actual | Motivo / evidencia | Límite o consecuencia |
| --- | --- | --- | --- | --- |
| Runtime de réplicas | Actores Ray con placement y descubrimiento por GCS. | Cinco procesos Python normales `RaftReplica`/`ReplicaRuntime`. | Elimina head/GCS/dashboard y dependencias pesadas; el ciclo de vida queda en `sdcalctl`/Docker/systemd. | El operador debe supervisar procesos; no hay recolocación automática de actores. |
| Transporte | `RayTransport`/llamadas a actores. | HTTP(S) síncrono con codec JSON versionado y longitud/acceso controlados; `NativeTransport` con cooldown de fallos. | Protocolo explícito, inspeccionable y probado con particiones y latencia inyectadas localmente mediante `tc`/`iptables` en namespaces de red. | HTTP añade sobrecarga de serialización; los timeouts se ajustan por perfil. |
| Coordinador / líder | Cluster wrapper sobre réplicas y consultas de cluster Ray. | `NativeRaftCluster` descubre líder por doble barrido de `/status`; lecturas exigen quórum confirmado. | No hay coordinador externo; las APIs pueden hablar con cualquier réplica y las lecturas no se sirven sin quórum. | Si no hay líder estable o quórum, la petición devuelve `503`. |
| Placement | `raft_placement.py` estricto/auto/off sobre nodos Ray. | `cluster.yaml` + `placement_violations()`: `1-1-1-1-1` y tres APIs en tres nodos para LAN/WAN. | Regla explícita, validada antes del arranque, alineada con el modelo de fallos de dos nodos. | `2-2-1` solo queda registrado como resultado histórico de T17; no es un placement válido actualmente. |
| Estado y persistencia | `SQLiteStorage` por réplica. | Se conserva y se refuerza: WAL, `synchronous=FULL`, cifrado AES-256-GCM, bloqueo exclusivo. | Durable y auditable sin servicio de almacenamiento externo. | La clave debe respaldarse con la base; no hay rotación automática de clave. |
| API | FastAPI sobre coordinador/ray_app. | Misma API FastAPI, sin estado, conectada a `NativeRaftCluster`; `sdcald --config` por API. | Reutiliza rutas, autenticación y contrato ya probados. | Las APIs deben recibir la lista de réplicas y secretos; el cliente debe conocer las APIs. |
| Observabilidad | Métricas orientadas a Ray. | `ReplicaMetrics` locale con ticks, espera de lock, gaps de heartbeat, cambios de término/líder y errores de transporte; `/metrics` autenticado. | Diagnóstico directo de consenso sin GCS ni dashboard. | No hay trazas distribuidas ni agregador central; el operador consulta cada réplica. |
| Pruebas y validación | Suite Ray y actores. | Suite nativa, integración de procesos locales, harness local con perfiles LAN/WAN emulados y operaciones T19 históricas. | Cobertura del comportamiento real sin depender de Ray; la validación actual suma 541 pruebas (519 no-integration + 22 integration), frente a las 520 de T20 histórico. | La evidencia de 5 nodos sigue siendo local en un único host físico. |

---

## 3. Ficha por componente

Cada ficha indica responsabilidad, ubicación, entradas/salidas, estado,
dependencias, protocolo, decisiones y comportamiento ante fallo propio o de
sus dependencias.

### 3.1 UI web React + Vite

- **Responsabilidad:** presentar calendario, eventos, disponibilidad,
  conflictos, compartición, estado distribuido y autenticación; mantener la
  sesión y reintentar operaciones desde la cola local.
- **Ubicación:** `ui/src/App.tsx`, `ui/src/components/`, `ui/src/lib/api.ts`,
  `ui/src/lib/outbox.ts`, `ui/src/lib/crypto.ts`, `ui/vite.config.ts`.
- **Entradas/salidas:** peticiones HTTP JSON del navegador; órdenes del
  usuario; respuestas JSON de APIs; eventos de teclado/UI y estado local en
  `localStorage`.
- **Estado:** estado de UI y proyección local; outbox local de comandos y
  claves de dispositivo en el navegador; no es fuente de verdad del servidor.
- **Dependencias:** APIs `/api/1..3` (proxy Vite en desarrollo/preview) y
  Web Crypto/localStorage del navegador.
- **Protocolo:** HTTP/JSON; Bearer para `/v1/*`; envelope de comandos con
  `msg_id`, `sequence`, `sender_id`, `payload` y firma Ed25519 cuando
  corresponde.
- **Decisiones:** probar las tres bases en orden circular desde
  `activeApiIndex` y conservar la última sana; reintentar solo errores
  transitorios; conservar sesión ante `5xx` salvo `401/403`; registrar clave
  de dispositivo antes de vaciar la cola.
- **Fallo propio/de dependencias:** si una API falla, conmuta; si todas fallan,
  conserva la proyección local y encola; un `401/403` invalida la sesión; un
  fallo del navegador pierde el estado local no sincronizado salvo que esté en
  el almacenamiento local del navegador.

### 3.2 API HTTP FastAPI (`api-1..api-3`)

- **Responsabilidad:** autenticar usuarios, autorizar y validar comandos,
  ejecutar consultas de lectura, exponer `/health` y `/ready`, y traducir
  errores del consenso a códigos HTTP.
- **Ubicación:** `server/ray_app/api.py`, `server/cmd/sdcald.py`,
  `server/ray_app/auth.py`, `server/ray_app/http_security.py`,
  `server/ray_app/ratelimit.py`.
- **Entradas/salidas:** peticiones HTTP JSON; tokens Bearer; cuerpos JSON con
  límite de tamaño; salidas JSON de eventos, disponibilidad, conflictos,
  sincronización y estado; cabeceras de seguridad.
- **Estado:** sin estado persistente; en memoria mantiene el limitador de
  intentos de autenticación, el cliente HTTP con pool de conexiones y los
  secretos cargados desde `cluster.yaml` si se inició con `--config`.
- **Dependencias:** `NativeRaftCluster` en modo clúster; `Coordinator` local en
  modo `--no-ray`; `TokenSigner`, `TokenRegistry`, `cryptography` y
  `SDCAL_AUTH_SECRET`.
- **Protocolo:** HTTP/JSON; `/v1/commands` acepta comandos del protocolo
  (`REQUEST`, `REPLY`, `COUNTER`, etc.); los endpoints internos de réplica
  usan `X-SDCAL-Internal-Token` y, en despliegue, mTLS.
- **Decisiones:** no confiar en identidad declarada por el cliente
  (`sender_id` debe coincidir con el usuario autenticado); validar usuarios
  referenciados contra el snapshot de cuentas; no exponer detalles internos;
  mapear ausencia de líder/quórum a `503`; limitar intentos de login/registro.
- **Fallo propio/de dependencias:** una API puede caer sin afectar al clúster;
  si todas caen, el cliente no puede hablar con el plano de servicio; si el
  clúster no tiene líder/quórum devuelve `503`. Si no hay líder confirmado,
  `propose` falla de inmediato; si cambia el líder o falla una petición al
  líder, redescubre y reintenta hasta tres intentos.

### 3.3 Fachada `NativeRaftCluster`

- **Responsabilidad:** ofrecer a la API las mismas operaciones que el clúster
  Raft (propose, snapshot, accounts, keys, availability, conflicts, sync,
  status) sobre réplicas HTTP; descubrir líder y comprobar quórum.
- **Ubicación:** `server/native/cluster.py`.
- **Entradas/salidas:** mapa de URLs de réplicas, token interno y TLS;
  comandos y consultas; respuestas JSON de `/status`, `/propose`, `/state`,
  `/accounts`, `/keys`, `/sync`; `NoLeaderError` o `TransportError`.
- **Estado:** pool de conexiones HTTP keep-alive por origen y última conexión
  activa; no guarda estado del calendario.
- **Dependencias:** `PooledHttpClient`, `pkg`, `TransportError` de
  `server.ray_app.consensus.transport`, y `NoLeaderError`/`_run_calendar_query`
  de `server.ray_app.raft_cluster`.
- **Protocolo:** HTTP(S)/JSON con `X-SDCAL-Internal-Token`; dos barridos de
  `/status` para confirmar líder y término; `POST /propose` para escrituras.
- **Decisiones:** descartar líder obsoleto si otra réplica reporta término
  mayor; exigir `quorum_available` y `quorum_confirmed` también en lecturas;
  sin líder confirmado fallar de inmediato y reintentar fallos de petición
  hasta tres intentos; reutilizar conexiones y reintentar una vez un socket
  keep-alive cerrado por el servidor.
- **Fallo propio/de dependencias:** si no hay quórum devuelve `NoLeaderError`
  y la API responde `503`; si una réplica cae, el barrido tolera su ausencia;
  si el líder cambia, la siguiente iteración redescubre; si todas las réplicas
  son inalcanzables, el error se propaga como `503`.

### 3.4 Coordinador local de desarrollo

- **Responsabilidad:** permitir ejecutar la API en un único proceso sin Raft
  (`--no-ray`, `--embedded` o `--raft-replicas 0`) para desarrollo y pruebas.
- **Ubicación:** `server/ray_app/coordinator.py`, `server/ray_app/state.py`.
- **Entradas/salidas:** comandos/consultas de la API; respuestas de
  `CalendarFSM`; estado local en memoria.
- **Estado:** un `CalendarFSM` en memoria del proceso API; no persiste entre
  reinicios.
- **Dependencias:** `CalendarFSM` y el paquete `pkg`; no depende de réplicas
  ni de red.
- **Protocolo:** llamadas Python directas (`resolve(call_coordinator(...))`).
- **Decisiones:** mantener el mismo contrato de comandos que la FSM replicada
  para que las pruebas y la API no cambien; marcar el estado como
  `middleware: "local"`.
- **Fallo propio/de dependencias:** pérdida del proceso = pérdida total del
  estado local; no ofrece tolerancia a fallos ni consenso. No debe usarse como
  despliegue de producción.

### 3.5 Runtime de réplica y superficie HTTP interna

- **Responsabilidad:** alojar una réplica Raft en un proceso, ejecutar ticks
  periódicos, serializar acceso al estado de consenso, enviar RPCs fuera del
  lock y exponer los endpoints internos.
- **Ubicación:** `server/native/replica.py`, `server/ray_app/raft_actor.py`,
  `server/cmd/sdcal_replica.py`.
- **Entradas/salidas:** `POST /message` (codec JSON versionado),
  `POST /propose` (JSON), `GET /state`, `/accounts`, `/keys`, `/sync`,
  `/status`, `/metrics`, `POST /snapshot`, `POST /metrics/reset`; `GET /health`
  público; respuestas JSON/binarias.
- **Estado:** `RaftReplica` (`RaftNode`, log en memoria, `CalendarFSM`),
  `ReplicaRuntime` (hilo de tick, lock, pool de envío, métricas), SQLite
  local y lock sidecar `n*.db.lock`.
- **Dependencias:** `RaftNode`, `SQLiteStorage`, `CalendarState`,
  `NativeTransport`, `InternalAuth`, TLS opcional, `ReplicaMetrics`.
- **Protocolo:** HTTP(S); codec de mensajes Raft con versión 1; mTLS y token
  interno; el hilo de tick propone `EVALUATE` cuando hay eventos expirados en
  el líder.
- **Decisiones:** persistir la entrada antes de mutar memoria; liberar el lock
  durante la red; ordenar envíos por prioridad de peers degradados; no exponer
  estado sin autenticación interna (salvo `/health`); rechazar un segundo
  proceso sobre la misma base con `DatabaseLock`.
- **Fallo propio/de dependencias:** si la réplica cae, la base local conserva
  su log/snapshot; al reiniciar recupera estado y se pone al día. Si falla
  SQLite, la réplica no puede persistir ni participar correctamente. Si el
  lock está tomado, el proceso se niega a arrancar. Un fallo de red solo
  afecta a los peers inalcanzables; el líder mantiene el quórum si conserva
  mayoría.

### 3.6 Núcleo de consenso Raft

- **Responsabilidad:** implementar pre-voto, elección, términos, votos,
  replicación de log, commit por mayoría, instalación de snapshots y
  transiciones de rol.
- **Ubicación:** `server/ray_app/consensus/node.py`, `log.py`, `messages.py`,
  `codec.py`, `transport.py`, `clock.py`.
- **Entradas/salidas:** mensajes `PreVote`, `RequestVote`, `AppendEntries`,
  `InstallSnapshot` y respuestas; comandos propuestos; estado de rol, término,
  líder, índices y entradas.
- **Estado:** término y voto persistidos en meta; log en memoria y persistido;
  índices `commit_index`, `last_applied`, `snapshot_index/term`; cola de
  mensajes salientes cuando está activo el envío diferido.
- **Dependencias:** `Storage` (SQLite), `Clock`, transporte y callbacks de
  aplicación/snapshot/restauración de la FSM.
- **Protocolo:** mensajes Raft con codec JSON versionado, sin pickle; quórum
  calculado como `(n // 2) + 1`; pre-voto evita elecciones disruptivas;
  `quorum_confirmed` cuenta ACKs recientes del término actual dentro de un
  mínimo de timeout de elección.
- **Decisiones:** persistir meta y log antes de responder/avanzar; solo
  confirmar entradas del término actual; usar no-op interno al asumir
  liderazgo si hay entradas no aplicadas; exponer `quorum_confirmed` para que
  la fachada no sirva lecturas sin mayoría reciente.
- **Fallo propio/de dependencias:** un líder aislado deja de confirmar y no
  logra commit; una mayoría elige otro líder en un término superior; al
  recuperar, el líder antiguo pasa a follower. Un fallo de disco impide
  persistir y el nodo no debe considerarse sano. No hay recuperación de
  corrupción bizantina.

### 3.7 Máquina de estados del calendario (`CalendarFSM`)

- **Responsabilidad:** aplicar comandos del protocolo de forma determinista:
  cuentas, claves de dispositivo, eventos personales/grupales, invitaciones,
  contadores, reanclaje, cierre/reapertura, cancelación, compartición y
  respuesta a sus invitaciones, disponibilidad, conflictos, historial y
  sincronización.
- **Ubicación:** `server/ray_app/fsm.py`, `server/ray_app/state.py`,
  `pkg/protocol/`.
- **Entradas/salidas:** comandos `REGISTER_ACCOUNT`,
  `REGISTER_DEVICE_KEY` o sobres `Envelope`; resultados `{code, ...}` y
  proyecciones filtradas por usuario.
- **Estado:** cuentas, claves, eventos, asistencia, contadores, shares e
  invitaciones de compartición, busy, `seen` para deduplicación, historial
  acotado y `applied_index`.
- **Dependencias:** `pkg/protocol/envelope.py`, `canonical.py`; no usa relojes
  ni aleatoriedad durante `apply`.
- **Protocolo:** validación estricta de campos, tipos, secuencias y
  visibilidad; deduplicación por `(sender_id, msg_id)`; reglas de conflicto y
  permisos; snapshot/restore deterministas.
- **Decisiones:** mantener el estado total (las excepciones se convierten en
  rechazo determinista), no guardar el historial completo en snapshots,
  redactar campos privados por usuario, y usar `EVALUATE` con `now` pasado en
  el comando para expiración reproducible.
- **Fallo propio/de dependencias:** un comando inválido produce rechazo sin
  corromper el estado; una divergencia de implementación entre réplicas
  rompería la consistencia, por lo que la FSM es un componente crítico y se
  prueba con snapshots y restauración. No tiene estado propio fuera del log
  aplicado.

### 3.8 Persistencia, cifrado en reposo y bloqueo

- **Responsabilidad:** almacenar meta, log y snapshot de forma durables y
  cifradas; evitar dos escritores sobre la misma base.
- **Ubicación:** `server/ray_app/consensus/storage.py`, `pkg/security.py`,
  `server/native/lock.py`.
- **Entradas/salidas:** operaciones de carga/guardado de meta, log y snapshot;
  bytes de comandos/snapshots; clave de 32 bytes; archivo sidecar de lock.
- **Estado:** archivo SQLite (`n*.db`), WAL/SHM, archivo de clave
  (`n*.db.key` o `SDCAL_DATA_ENCRYPTION_KEY_FILE`), lock `n*.db.lock`.
- **Dependencias:** `sqlite3`, `cryptography` AES-GCM, sistema de archivos y
  `fcntl`/`msvcrt`.
- **Protocolo:** AES-256-GCM con nonce aleatorio, prefijo `SDCE1`/`enc:v1:` y
  AAD por contexto; `PRAGMA journal_mode=WAL`, `synchronous=FULL`,
  `secure_delete=ON`; transacciones atómicas.
- **Decisiones:** cifrar log y snapshot en reposo, aceptar lectura de filas
  legacy en texto plano (se reescriben cifradas en el siguiente guardado de
  snapshot, no durante la carga); crear claves con modo `0600`; fallar si la
  clave no mide 32 bytes o la autenticación falla.
- **Fallo propio/de dependencias:** corrupción o pérdida de clave hace
  ilegibles log/snapshots; un lock ocupado impide arrancar una segunda
  réplica; un fallo de disco puede impedir persistencia y por tanto el avance
  seguro del consenso.

### 3.9 Transporte HTTP nativo (`NativeTransport`)

- **Responsabilidad:** enviar RPCs Raft entre réplicas por HTTP(S), codificar
  y decodificar mensajes, aplicar timeouts y cooldown de peers fallidos.
- **Ubicación:** `server/native/transport.py`.
- **Entradas/salidas:** `source`, `target`, mensaje Raft; URL de peers, token
  interno y TLS; respuesta decodificada o `TransportError`.
- **Estado:** contadores de fallos por peer, ventana de bloqueo/cooldown,
  `error_count` y configuración de timeout/umbral/cooldown.
- **Dependencias:** `urllib.request`, `ssl`, codec de consenso, TLS y auth
  internos.
- **Protocolo:** POST a `/message` con `application/octet-stream`, cabecera
  `X-SDCAL-Internal-Token` y mTLS cuando está configurado; sin proxy HTTP(S)
  ambiental para peers directos.
- **Decisiones:** no ocultar fallos de red: al superar el umbral el peer entra
  en cooldown y los envíos fallan rápido; el runtime ordena peers sanos antes
  que degradados; los errores incrementan métricas.
- **Fallo propio/de dependencias:** un peer caído o una partición producen
  `TransportError` y el consenso continúa si queda quórum; un fallo de TLS o
  token afecta a todas las comunicaciones con ese peer y se registra como
  error de transporte.

### 3.10 Autenticación, autorización, TLS y protocolo

- **Responsabilidad:** autenticar usuarios y dispositivos, proteger endpoints
  internos y públicos, y validar la integridad de comandos.
- **Ubicación:** `server/ray_app/auth.py`, `server/native/auth.py`,
  `server/native/tls.py`, `server/ray_app/http_security.py`,
  `server/ray_app/ratelimit.py`, `pkg/protocol/envelope.py`,
  `pkg/protocol/canonical.py`, `pkg/security.py`.
- **Entradas/salidas:** credenciales de registro/login; Bearer tokens; claves
  públicas Ed25519; firmas; certificados y claves TLS; cabeceras HTTP.
- **Estado:** cuentas y claves de dispositivo replicadas en la FSM; secretos
  de sesión/tokens en memoria del API; CA y certificados en archivos; límites
  de tasa en memoria.
- **Dependencias:** `cryptography`, `hashlib.scrypt`, HMAC-SHA256, TLS de
  Python y `pkg/security.py`.
- **Protocolo:** Bearer HMAC-SHA256 con expiración de 30 días; envelope
  canónico JSON + firma Ed25519; TLS 1.2+ con verificación de CA y
  certificado de cliente en réplicas; headers de seguridad y límite de cuerpo.
- **Decisiones:** no almacenar tokens en claro; usar comparación de tiempo
  constante; hash de contraseña con scrypt y fallback PBKDF2 para cuentas
  legacy; no permitir HTTP plano en bindings no loopback sin opt-in; exigir
  `X-SDCAL-Internal-Token` salvo modo dev explícito; validar `sender_id`,
  usuarios referenciados y firmas antes de proponer.
- **Fallo propio/de dependencias:** un secreto ausente o corto impide
  arrancar; un certificado inválido impide TLS; un token caducado o firma
  inválida devuelve `401/403/422`; la pérdida de una CA o clave privada de
  cifrado puede inutilizar el despliegue si no hay respaldo.

### 3.11 Configuración, CLI y operaciones

- **Responsabilidad:** definir y validar `cluster.yaml`, generar
  certificados, iniciar/parar réplicas y APIs, consultar estado, hacer
  rolling restart, backup/restore y verificar placement.
- **Ubicación:** `server/native/config.py`, `server/native/ctl.py`,
  `server/native/profiles.py`, `server/cmd/sdcalctl.py`,
  `server/cmd/sdcal_replica.py`, `server/cmd/sdcald.py`.
- **Entradas/salidas:** YAML de configuración, archivos de secretos/TLS,
  argumentos CLI, `cluster.yaml`; procesos, salida JSON de estado y códigos de
  error.
- **Estado:** archivos de configuración y certificados; PIDs de procesos
  nativos; no mantiene estado de consenso.
- **Dependencias:** `PyYAML`, `cryptography`, módulos nativos, `subprocess`,
  Docker opcional.
- **Protocolo:** CLI y archivos; `sdcalctl validate` falla con `CtlError` si
  hay violación de placement, certificados/secretos inválidos o conteos
  incorrectos; requiere que certificados y archivos de secretos ya existan
  (por eso `gen-certs` se ejecuta antes de `validate`). Los perfiles `local`,
  `lan` y `wan` fijan timeouts.
- **Decisiones:** no permitir `2-2-1` en LAN/WAN; exigir 5 réplicas y 3 APIs;
  `up` inicia los procesos del host sin esperar salud y `status` consulta el
  estado agregado; `rolling-restart` comprueba que no se pierda quórum y
  espera la recuperación de cada réplica; Docker usa `restart: unless-stopped`;
  el runtime nativo deja el ciclo de vida al operador.
- **Fallo propio/de dependencias:** una configuración inválida se rechaza
  antes de arrancar; un fallo de `sdcalctl` no modifica el consenso más allá
  de los procesos que alcance a detener; el operador debe respetar el límite
  de dos réplicas caídas.

### 3.12 Cliente offline Python (`client/outbox.py`)

- **Responsabilidad:** persistir comandos pendientes, reintentar envíos y
  reconciliar respuestas de sincronización sin perder operaciones.
- **Ubicación:** `client/outbox.py`.
- **Entradas/salidas:** comandos de calendario; respuestas del API; SQLite
  local `outbox.db`; eventos remotos y estado de sincronización.
- **Estado:** `outbox` (PENDING/SENT/CONFLICT/REJECTED), `sync_state`,
  `remote_events`; claves de cifrado local.
- **Dependencias:** `sqlite3`, `pkg/security.py` para AES-GCM y archivo de
  clave; el consumidor inyecta la función de envío al API.
- **Protocolo:** comandos del mismo envelope; deduplicación por `msg_id`;
  `send_pending` marca intento, éxito, conflicto o rechazo permanente.
- **Decisiones:** cifrar payloads y errores en reposo; mantener conflictos
  para reconciliación; separar rechazos permanentes (`400/403/404/410/422`) de
  fallos transitorios; reenviar el mismo `msg_id` para aprovechar la
  deduplicación del servidor.
- **Fallo propio/de dependencias:** un fallo de red deja el comando PENDING y
  reintentable; un conflicto no se descarta; si se pierde la base local o su
  clave se pierde la cola no sincronizada; depende de que el API/consenso
  confirmen o rechacen de forma explícita.

### 3.13 Métricas y observabilidad de réplica

- **Responsabilidad:** medir el comportamiento interno de cada réplica:
  duración de ticks, espera/tenencia del lock, espera de RPC, gaps de
  heartbeat, cambios de término/líder y errores de transporte.
- **Ubicación:** `server/native/metrics.py`, endpoints `/metrics` y
  `/metrics/reset` de `server/native/replica.py`.
- **Entradas/salidas:** eventos del runtime; snapshot JSON por réplica.
- **Estado:** listas de muestras en memoria por proceso (la implementación
  actual no impone un tope de tamaño); se reinician con `POST /metrics/reset`.
- **Dependencias:** `ReplicaRuntime`; sin dependencia de Ray ni de un
  colector externo.
- **Protocolo:** HTTP(S)/JSON autenticado con `X-SDCAL-Internal-Token` y mTLS.
- **Decisiones:** medir sin añadir un servicio central; percentiles por
  nearest-rank; `term_changes` como señal principal de inestabilidad y
  `leader_changes` como señal secundaria.
- **Fallo propio/de dependencias:** las métricas se pierden al reiniciar el
  proceso y no son fuente de verdad; en ejecuciones largas las listas de
  muestras crecen sin tope, por lo que es telemetría de diagnóstico y no un
  sistema de métricas acotado de producción; si la réplica no responde, el
  operador debe usar `sdcalctl status` o sondas de red para distinguir caída de
  red de proceso.

---

## 4. Operación de extremo a extremo

### 4.1 Preparación y arranque

Desde la raíz del repositorio, con Python 3.10+ y dependencias instaladas:

```bash
python3 -m pip install -e ".[test]"

# 1) Crear los archivos de secretos referenciados por cluster.yaml
#    (auth_secret_file, internal_token_file, api_tokens_file) con al menos
#    32 caracteres y permisos restrictivos; distribuir cluster.yaml y secretos.

# 2) Generar la CA del proyecto y los certificados hoja de réplicas y APIs
python3 -B -m server.cmd.sdcalctl gen-certs --config cluster.yaml

# 3) Validar archivos, conteos y placement estricto
python3 -B -m server.cmd.sdcalctl validate --config cluster.yaml

# 4) Arrancar las réplicas de cada host lógico (réplica n0..n4)
python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-a --runtime native
# repetir para host-b..host-e según cluster.yaml

# 5) Arrancar las tres APIs en sus nodos lógicos
python3 -B -m server.cmd.sdcald --config cluster.yaml --api-id api-1
python3 -B -m server.cmd.sdcald --config cluster.yaml --api-id api-2
python3 -B -m server.cmd.sdcald --config cluster.yaml --api-id api-3

# 6) Estado agregado (leader, término, applied_index, quórum)
python3 -B -m server.cmd.sdcalctl status --config cluster.yaml
```

`validate` exige que los archivos de secretos y los certificados ya existan,
por eso se ejecuta después de crearlos y de `gen-certs`, y antes de `up`: en
`lan`/`wan` rechaza cualquier configuración que no sea una réplica por nodo
lógico o que no tenga tres APIs en tres nodos distintos. `up` arranca los
procesos del host sin esperar salud; el operador comprueba `sdcalctl status`,
`/ready` y `/health`. Los secretos y certificados indicados por el YAML se
distribuyen a cada host; las claves privadas se escriben con permisos `0600`.
La clave de cifrado en reposo debe respaldarse con las bases.

Alternativa de desarrollo de un solo host con Docker: `./deploy/up-native.sh`
levanta cinco réplicas y tres APIs en contenedores, con la red interna
`sdcal`, sin publicar el puerto 8090 y sin Ray. Es una referencia de
desarrollo/pruebas; el host físico único no ofrece alta disponibilidad ante su
propia caída.

### 4.2 Autenticación y API pública

```bash
curl http://localhost:8081/health
curl http://localhost:8081/ready
```

`/health` es liveness; `/ready` exige `SDCAL_AUTH_SECRET`, líder y quórum (en
modo clúster). El registro y el login devuelven un Bearer firmado:

```bash
curl -X POST http://localhost:8081/v1/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"alice","password":"calendario123"}'

curl -X POST http://localhost:8081/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"alice","password":"calendario123"}'
```

Las rutas de calendario requieren `Authorization: Bearer ...`; las rutas
internas de réplica requieren `X-SDCAL-Internal-Token` y mTLS en despliegue
con TLS. Los endpoints de réplica incluyen `/health` (público en la red
interna), `/status`, `/metrics`, `/metrics/reset`, `/message`, `/propose`,
`/snapshot`, `/state`, `/accounts`, `/keys` y `/sync`.

### 4.3 Flujo de una escritura y una lectura

1. El cliente/UI construye un comando `REQUEST` con `msg_id` estable y lo
   envía a `POST /v1/commands`.
2. La API autentica, valida y llama a `NativeRaftCluster.propose`.
3. La fachada confirma líder por doble barrido y envía `POST /propose` a la
   réplica líder.
4. El líder persiste la entrada cifrada en su SQLite, la replica por HTTP a
   los peers y confirma al recibir mayoría en el término actual.
5. La FSM aplica la entrada y devuelve el resultado; la API responde al
   cliente. Si el cliente reintenta con el mismo `msg_id`, recibe
   `deduplicated: true` en lugar de duplicar el evento.
6. Para leer, el cliente llama, por ejemplo, `GET /v1/kv/*`,
   `GET /v1/sync?since=...`, `GET /v1/availability?...` o
   `GET /v1/conflicts?...`. La fachada exige líder confirmado y quórum antes
   de solicitar el snapshot al líder; si no lo hay, la API responde `503`.
7. La UI mantiene su cola local y conmuta entre `/api/1..3`; el cliente
   offline `client/outbox.py` conserva los comandos pendientes cifrados y
   reintenta hasta éxito, conflicto o rechazo permanente.

### 4.4 Operación de fallos y mantenimiento

- **Antes de parar algo:** `sdcalctl status --config cluster.yaml`; nunca
  detener o particionar más de dos réplicas sanas a la vez sin asumir pérdida
  de quórum.
- **Comportamiento esperado con 1–2 réplicas caídas:** quórum 3/5 o 4/5;
  `/ready` sigue listo; el líder se elige si cae; las escrituras se confirman
  y las lecturas se sirven con quórum confirmado.
- **Sin quórum (3+ réplicas caídas):** `/ready` devuelve `503`, no se
  confirman escrituras y no se sirven lecturas como válidas; los datos ya
  confirmados permanecen en disco y el servicio se reanuda al recuperar
  quórum.
- **Sustitución de host:** se detiene el host viejo con
  `sdcalctl down --config ... --host ... --runtime native`, se conserva el ID
  de réplica, se actualiza `host`/`data_dir` en `cluster.yaml`, se valida el
  nuevo placement, se arranca solo el host nuevo y se comprueba
  `applied_index` hasta igualar al líder. El runbook detalla el
  procedimiento completo.
- **Backup/restore de una réplica:** `POST /snapshot` autenticado en un
  follower, backup consistente con `sqlite3.Connection.backup`, copia de la
  clave de cifrado, parada de la réplica, restauración de base y clave,
  arranque y verificación de `applied_index`. El restore de las cinco
  réplicas a la vez es una operación de desastre separada y no está ejecutada
  en esta entrega.
- **Rolling restart:** `sdcalctl rolling-restart` reinicia followers antes que
  el líder, rechaza si se perdería quórum y espera salud tras cada réplica.
- **Rotación de TLS:** hoja por hoja bajo la misma CA con
  `generate_replica_certificate` + rolling restart; rotación completa de CA
  con parada planificada y `gen-certs --force`. El runbook documenta ambos
  procedimientos y sus límites.
- **Límite operativo:** la ejecución local con namespaces no prueba la caída
  del host físico; para eso se necesita despliegue en máquinas físicas o
  virtuales separadas con el mismo `cluster.yaml` y placement estricto.

---

## 5. Dos fallos y recuperación

### 5.1 Par de componentes elegido y justificación

El par de componentes que se prueba simultáneamente es:

> **la réplica líder y una segunda réplica en otro nodo lógico** (`n0..n4`),
> bajo la distribución `1-1-1-1-1`.

Se elige este par porque:

1. Las réplicas son el componente que guarda el estado y el log; su fallo
   simultáneo es el caso más exigente para la seguridad y la disponibilidad
   del consenso.
2. Incluir al líder en la caída obliga a una elección real de nuevo líder y
   a un cambio de término, no solo a tolerar un follower ausente.
3. Con `1-1-1-1-1` cada réplica está en un nodo lógico distinto; perder dos
   nodos deja exactamente el quórum mínimo de 3/5. El fallo de dos réplicas
   en el mismo nodo se estudia en el histórico `2-2-1`, pero ya no es una
   topología válida para LAN/WAN.
4. El par es independiente del plano de APIs: las APIs sin estado pueden
   seguir atendiendo mientras el consenso elija líder. Como caso
   complementario, se discute también la caída simultánea de dos APIs.

**Límite:** el experimento demuestra tolerancia a fallos de dos nodos
lógicos (procesos y namespaces) en un mismo host físico. No demuestra
tolerancia al apagado del host físico, ni a la pérdida simultánea de tres
réplicas, ni el comportamiento en una LAN/WAN física con máquinas separadas.

### 5.2 Escenario ejecutado `two-host-loss` y resultados

El harness `deploy/validate_multihost.py` ejecuta el escenario
`two-host-loss` con:

- cinco namespaces `host-a..host-e` unidos por bridge y veth, con `n0..n4`
  uno por host;
- certificados mTLS de proyecto, token interno y perfil `lan` o `wan`
  emulado con `tc netem` (LAN: 1 ms ± 1 ms; WAN: 50 ms ± 25 ms y 1% de pérdida
  por enlace en el modo base);
- caída simultánea del host del líder y de otro host distinto (se enlaza
  `link down` en ambos y se detienen forzadamente sus procesos);
- escritura previa `two-host-loss-before`, escritura durante el fallo
  `two-host-loss-during` sobre el nuevo líder y espera de commit/aplicación en
  las tres réplicas restantes;
- recuperación de ambos hosts, espera de salud, verificación de que las dos
  escrituras están en el estado del líder y de que cada una aparece
  exactamente una vez en el historial de sincronización;
- monitor continuo de un único líder por término durante todo el escenario.

Resultados registrados:

| Dato | LAN | WAN |
| --- | --- | --- |
| Distribución / perfil | `1-1-1-1-1` / `lan` | `1-1-1-1-1` / `wan` |
| Hosts caídos | `host-d`, `host-a` | `host-b`, `host-a` |
| Réplicas caídas | `n3`, `n0` | `n1`, `n0` |
| Líder inicial → término | `n3` → término `1` | `n1` → término `1` |
| Nuevo líder → término | `n4` → término `2` | `n3` → término `2` |
| Réplicas restantes | `n1`, `n2`, `n4` | `n2`, `n3`, `n4` |
| Líder final | `n4` | `n3` |
| `applied_index` escritura previa / durante fallo | `1` / `2` | `1` / `2` |
| Monitor `one-leader-per-term` | `9` barridos, `0` violaciones | `21` barridos, `0` violaciones |
| Líderes por término observados | `1:[n3]`, `2:[n4]` | `1:[n1]`, `2:[n3]` |
| Duración del escenario / total | `9.108 s` / `11.52 s` | `17.984 s` / `23.397 s` |
| Resultado | `passed` | `passed` |

Evidencia saneada versionada:

- `docs/evidence/two-host-loss-lan.json`
- `docs/evidence/two-host-loss-wan.json`

Los JSON conservan distribución, perfil, resultado, duración, hosts, réplicas
perdidas, líderes y términos, escrituras, monitor de líder único y comando de
reproducción. Se omitieron rutas temporales, PIDs, comandos de red y cualquier
secreto; se comprobó que no contienen tokens, contraseñas, claves privadas ni
certificados.

### 5.3 Seguimiento de la misma petición durante fallo y recuperación

La petición seguida es la escritura **`two-host-loss-during`**, con un
`msg_id` estable generado antes del fallo.

1. **Antes del fallo:** se confirma `two-host-loss-before` en el líder inicial
   (`n3` en LAN, `n1` en WAN) y se espera a que todas las réplicas la apliquen.
   El líder y el término se registran (`t1`). La réplica líder y otro host se
   desconectan y se detienen.
2. **Durante el fallo:** las tres réplicas restantes detectan la pérdida,
   celebran una elección y eligen un líder en término `2` (`n4` LAN, `n3`
   WAN). El harness propone `two-host-loss-during` al nuevo líder y reintenta
   la misma petición si encuentra `503`, `409` o un error de red. El líder la
   persiste, la replica a las otras dos réplicas restantes y la confirma por
   mayoría 3/5. La respuesta es `code: 200` con `applied_index: 2`.
3. **Recuperación:** se levantan los enlaces y se reinician las réplicas
   caídas desde su SQLite. El nuevo líder establece contacto y les replica las
   entradas que faltan (o `InstallSnapshot` si hiciera falta). El harness
   espera a que las cinco réplicas estén sanas, comprueba que el líder final
   es estable y espera la aplicación de `two-host-loss-during` en todas.
4. **Verificación de estado e idempotencia:** el estado (`/state`) contiene
   los eventos `before` y `during`; el historial de sincronización (`/sync`)
   contiene exactamente una entrada con cada `msg_id`. No hay duplicados
   aunque haya habido reintentos.
5. **Monitor de seguridad:** durante todo el escenario se consultan los
   estados de las réplicas; nunca se observaron dos líderes en el mismo
   término (`0` violaciones en 9 barridos LAN y 21 WAN).

**Qué observa el cliente:**

- En el harness, el cliente interno de réplica ve la pérdida de conexión o
  errores `5xx/409` mientras el líder antiguo está caído, y luego un `200` con
  la escritura confirmada en el nuevo líder. Los reintentos usan el mismo
  `msg_id`.
- En el camino de API/SDK, `NativeRaftCluster.propose` hace dos barridos de
  `/status` para confirmar líder y término; si no hay líder confirmado falla
  de inmediato con `NoLeaderError` (la API lo expone como `503`), y si falla
  la petición al líder lo redescubre y reintenta hasta tres intentos; un `503`
  con `raft: command not committed` devuelve `None` sin reintento y la API
  responde `503`. La UI prueba las tres APIs y conserva la operación en su
  cola local hasta que una API responde; el outbox Python mantiene el comando
  `PENDING` y lo reenvía con el mismo `msg_id`.
- La lectura posterior de `/v1/sync` o `/v1/kv/*` solo se acepta si hay líder
  confirmado y quórum confirmado; si el cliente consulta justo durante la
  elección, puede recibir `503` y debe reintentar o esperar. Una vez
  recuperado el quórum, observa el evento una sola vez.

**Cómo comprobarlo:**

```bash
python3 -B deploy/validate_multihost.py \
  --distribution 1-1-1-1-1 --profile lan --scenarios two-host-loss \
  --windows 1 --window-seconds 1 \
  --workdir /tmp/sdcal-two-host-loss-lan \
  --output /tmp/sdcal-two-host-loss-lan/results.json

python3 -B deploy/validate_multihost.py \
  --distribution 1-1-1-1-1 --profile wan --scenarios two-host-loss \
  --windows 1 --window-seconds 1 \
  --workdir /tmp/sdcal-two-host-loss-wan \
  --output /tmp/sdcal-two-host-loss-wan/results.json
```

El harness puede reejecutarse con un usuario no privilegiado si el kernel
permite `unshare -Urnm`; en otro caso requiere los privilegios necesarios
para namespaces de red, `tc` e `iptables`. Para comprobar el estado de un
despliegue real se usan `sdcalctl status --config cluster.yaml`, `/ready` en
las APIs, `/status` y `/sync` autenticados en las réplicas, y la comparación
de `applied_index` entre réplicas.

### 5.4 Registro experimental (10 campos)

| Campo | `two-host-loss` LAN | `two-host-loss` WAN |
| --- | --- | --- |
| **1. Escenario** | Caída simultánea del host del líder (`host-d`, `n3`) y de `host-a` (`n0`) en `1-1-1-1-1`, con recuperación posterior. | Caída simultánea del host del líder (`host-b`, `n1`) y de `host-a` (`n0`) en `1-1-1-1-1`, con recuperación posterior. |
| **2. Workload** | Escritura `two-host-loss-before` antes del fallo; escritura `two-host-loss-during` con `msg_id` estable durante el fallo; lectura de estado e historial tras recuperar. | Mismo workload con nombres e IDs de ejecución propios en perfil WAN. |
| **3. Afirmación bajo prueba** | Con 3/5 réplicas y el líder caído, el clúster elige un líder nuevo, confirma una escritura y, al volver los dos nodos, conserva la escritura sin duplicados ni dos líderes en un término. | La misma afirmación con latencia/jitter/pérdida base de WAN. |
| **4. Predicción** | Elección en término superior, nueva escritura confirmada con `3/5`, `0` violaciones de líder único por término, estado e historial con una sola entrada por `msg_id`. | Igual, con tiempos de elección/escritura mayores por el perfil WAN. |
| **5. Configuración** | `distribution=1-1-1-1-1`, `profile=lan`, 5 réplicas en 5 namespaces, mTLS, token interno; `windows=1`, `window_seconds=1`. | `distribution=1-1-1-1-1`, `profile=wan`, 5 réplicas en 5 namespaces, mTLS, token interno; `windows=1`, `window_seconds=1`. |
| **6. Trigger del fallo** | `link down` en `host-d` y `host-a` + `SIGKILL`/stop forzado de `n3` y `n0`. | `link down` en `host-b` y `host-a` + stop forzado de `n1` y `n0`. |
| **7. Evidencia recogida** | `docs/evidence/two-host-loss-lan.json`: `duration_s=11.52`, escenario `9.108 s`, `old_leader=n3 t1`, `new_leader=n4 t2`, `remaining=[n1,n2,n4]`, `writes.before=1`, `writes.during=2`, `one_leader_per_term={sweeps:9, violations:[], leaders_by_term:{1:[n3],2:[n4]}}`. | `docs/evidence/two-host-loss-wan.json`: `duration_s=23.397`, escenario `17.984 s`, `old_leader=n1 t1`, `new_leader=n3 t2`, `remaining=[n2,n3,n4]`, `writes.before=1`, `writes.during=2`, `one_leader_per_term={sweeps:21, violations:[], leaders_by_term:{1:[n1],2:[n3]}}`. |
| **8. Resultado observado** | `result=passed`; el nuevo líder `n4` en término `2` confirmó la escritura durante el fallo; al recuperar, ambas escrituras estaban en el estado y una sola vez en el historial; `0` violaciones. | `result=passed`; el nuevo líder `n3` en término `2` confirmó la escritura durante el fallo; al recuperar, ambas escrituras estaban en el estado y una sola vez en el historial; `0` violaciones. |
| **9. Conclusión** | La topología `1-1-1-1-1` tolera la pérdida simultánea de dos nodos lógicos, incluido el líder, manteniendo seguridad y disponibilidad con quórum 3/5 bajo el perfil LAN emulado localmente. | La misma conclusión se sostiene bajo el perfil WAN emulado localmente, con mayor latencia y duración pero sin violaciones de líder único. |
| **10. Incertidumbre restante** | No prueba la caída del host físico único, ni 3 réplicas caídas, ni un fallo bizantino; la etiqueta LAN es un perfil emulado con `tc netem`, no una red física; la evidencia es de una ejecución con `windows=1`; no sustituye una campaña estadística amplia ni la comparación Ray/nativo de la fase final. | Igual que LAN, más la variabilidad de red WAN simulada con `tc netem` frente a una WAN real. |

En el campo 7, los valores `applied_index` 1 y 2 son índices de
commit/aplicación registrados por el harness, y la comprobación de una sola
entrada por `msg_id` se realiza sobre las entradas devueltas por `/sync`.

### 5.5 Fallos complementarios y límites de seguridad

- **Dos APIs caídas:** las APIs no tienen estado persistente; perder dos de
  tres deja una API sana y el consenso intacto. La UI conmuta a la base
  restante tras error de red o `5xx`; el cliente puede reintentar otra API.
  El script histórico `deploy/caos-any-two.sh` recorrió las 28 parejas de
  componentes y la suite/documentación mantienen esa cobertura. Este caso no
  se reejecutó en esta sesión con la misma evidencia nueva que
  `two-host-loss`; se reporta como cobertura histórica y de pruebas, no como
  ejecución nueva de este informe.
- **Caída de tres réplicas (sin quórum):** no se puede confirmar ninguna
  escritura; `/ready` devuelve `503`, las propuestas no se confirman y las
  lecturas no se sirven como válidas por la fachada. Los datos ya confirmados
  permanecen en disco y se recuperan cuando vuelve el quórum. Es una garantía
  de seguridad (no confirmar sin mayoría), no de disponibilidad. Este caso no
  se ejecutó en T17 ni en esta entrega; el rechazo de lecturas y escrituras
  sin quórum está cubierto por las pruebas unitarias de quórum y de la
  fachada.
- **Líder aislado:** no puede confirmar ni servir lecturas como válidas; la
  mayoría elige un líder en término superior. El líder antiguo no puede
  producir dos líderes en el mismo término por el voto persistente y la regla
  de log actualizado.
- **División de red minoritaria:** las réplicas aisladas no confirman; al
  curarse la partición, reciben entradas o snapshot y convergen.
- **Fallo del host físico:** fuera del alcance de la evidencia local. El
  diseño permite reducir el riesgo colocando una réplica por host físico y
  tres APIs en hosts distintos, pero la prueba ejecutada usa un solo host con
  nodos lógicos aislados y así debe declararse en la defensa.
- **Fallo de la máquina cliente:** la UI puede perder la sesión o la cola
  local del navegador; el cliente Python conserva la cola cifrada solo si su
  archivo local y su clave sobreviven.

### 5.6 Reproducibilidad y trazabilidad mínima

- **Código de producción:** `server/native/`, `server/ray_app/`,
  `server/cmd/`, `pkg/`, `client/`, `ui/src/`.
- **Pruebas unitarias y de contrato:** `server/tests/`; en la validación de
  esta entrega pasan sin fallos las 519 pruebas `-m "not integration"` y las
  22 pruebas `-m integration` (541 passed, 0 failed; 1 aviso de deprecación
  de terceros; ver `docs/MIGRATION_LOG.md`).
- **Pruebas de lectura sin quórum:** `server/tests/test_native_cluster.py`.
- **Pruebas de placement estricto:** `server/tests/test_cluster_config.py`,
  `server/tests/test_sdcalctl.py`, `server/tests/test_multihost_validation.py`.
- **Harness local con perfiles LAN/WAN emulados:** `deploy/validate_multihost.py`
  (distribución `1-1-1-1-1`, escenario `two-host-loss`, perfiles `lan` y `wan`
  emulados con `tc netem` en namespaces locales).
- **Evidencia en el repositorio:** `docs/evidence/two-host-loss-lan.json` y
  `docs/evidence/two-host-loss-wan.json`.
- **Operación y fallos históricos:** `deploy/operations-runbook.md`,
  `deploy/manual-deployment.md`, `docs/MIGRATION_LOG.md` (T17, T19, T20).
- **Diferencia entre evidencia nueva y cobertura histórica:** la evidencia
  nueva de esta entrega es el escenario `two-host-loss` ejecutado en
  namespaces locales con perfiles LAN/WAN emulados y las pruebas de
  quórum/placement; los datos T17 (`2-2-1` y `1-1-1-1-1`), T19 y la campaña
  T20 se conservan como resultados históricos y no se presentan como
  ejecuciones nuevas de esta sesión. De T17 y T19 solo queda el registro
  documental en `docs/MIGRATION_LOG.md` y el runbook: sus JSON brutos y el log
  temporal de T19 no están en el repositorio ni en el entorno actual. Ninguna
  de estas ejecuciones usó una LAN o WAN física ni máquinas separadas.
