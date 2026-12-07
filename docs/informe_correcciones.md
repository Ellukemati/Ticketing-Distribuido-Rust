# Informe de Correcciones Post-Defensa — Grupo BestEffort

Este documento resume, **punto por punto**, las correcciones realizadas a partir
de la devolución de la cátedra tras la defensa oral. Su objetivo es facilitar la
revisión directa sin necesidad de releer todo el
[`docs/informe_final.md`](informe_final.md) (que igualmente se mantuvo actualizado
para reflejar la arquitectura vigente).

## Resumen de correcciones

| Observación de la cátedra | Solución implementada | Evidencia / Archivos clave | Estado |
| :--- | :--- | :--- | :--- |
| **1. Analytics de lectura bloquean operaciones sobre el evento** | Eliminación de pedidos históricos (`reservas_activas`) + caché perezosa *single-flight* [`CacheAnalytics`](../src/concurrencia/cache_analytics.rs) (TTL `250 ms` configurable, sin hilos extra). | [`03_analytics/reporte.md`](experimentos/03_analytics/reporte.md), `src/concurrencia/cache_analytics.rs`, `src/concurrencia/foto_eventos.rs`, `src/red/sesion_cliente.rs` | Implementado y medido |
| **2. Falta consenso completo con 5 o más nodos** | Separación persistido vs. comprometido (`commit_seq`, `AvanzarCommit`), no reutilización de `seq` (`OperacionIncierta`), *fencing* por `epoca` persistida y truncado de sufijo no comprometido (`Divergencia`), sin implementar Raft. | [`09_reentrega_persistencia_quorum_sharding.md`](diseno/09_reentrega_persistencia_quorum_sharding.md), `src/persistencia/wal_evento.rs`, `src/cluster/sincronizador_wal.rs`, `tests/test_reentrega_persistencia_cluster.rs` | Implementado y verificado |
| **3. Todos los nodos tienen toda la data de todos los eventos** | Sharding determinístico por evento sobre el anillo ([`UbicacionShard`](../src/cluster/ubicacion_shard.rs)) con `factor_replicacion` configurable (`3` por defecto), carga parcial, replicación por grupo, vista dinámica `(ronda, vivos)` con quórum de mayoría en `NodoControl`, failover de cualquier líder de shard por heartbeat, caché de líder por evento en `ClienteCarga` y *scatter-gather* (`PedirResumen`). | [`09_reentrega_persistencia_quorum_sharding.md`](diseno/09_reentrega_persistencia_quorum_sharding.md), [`11_vista_dinamica_y_cache_lider.md`](desarrollo/11_vista_dinamica_y_cache_lider.md), `src/cluster/ubicacion_shard.rs`, `src/cluster/nodo_control.rs`, `src/cluster/vista_control.rs`, `src/red/cliente_carga.rs` | Implementado y verificado |
| **4. Lock del evento durante cualquier operación** | **En memoria:** [`MotorDesacoplado`](../src/concurrencia/motor_desacoplado.rs) separa `Mutex<Evento>` (asientos) de [`RegistroTickets`](../src/concurrencia/registro_tickets.rs) **100 % *lock-free*** (molinetes). **En WAL:** estados tentativos + actor [`EscritorWal`](../src/persistencia/escritor_wal.rs) con *group commit* + lecturas *lock-free* en [`GestorWal`](../src/persistencia/gestor_wal.rs); ningún lock cruza I/O de disco ni de red. | [`02_concurrencia/reporte.md`](experimentos/02_concurrencia/reporte.md), `src/concurrencia/motor_desacoplado.rs`, `src/dominio/motor_transaccional.rs`, `src/persistencia/escritor_wal.rs`, `src/persistencia/motor_con_wal.rs` | Implementado y verificado |
| **Nota: Idempotencia y almacenamiento de pedidos históricos** | Se reemplazó `Evento.pedidos` por `reservas_activas`: al confirmar una venta el pedido se elimina de memoria (`contar_por_estado` pasa a $O(\text{activas})$). | [`04_reglas_dominio.md`](diseno/04_reglas_dominio.md), `src/dominio/evento.rs` | Implementado y medido |
| **Nota: Claridad del modelo de concurrencia de eventos** | Mapa único y explícito por capa (eventos en RAM vs. actores del plano de control vs. red Tokio vs. prototipos de comparación). | Sección 6 de este documento, [`informe_final.md`](informe_final.md) y [`09_mapa_tecnico_del_sistema.md`](desarrollo/09_mapa_tecnico_del_sistema.md) | Documentado |

---

## 1. Analytics de lectura no bloquean operaciones sobre el evento

### Diagnóstico (evidencia del baseline)

Para cuantificar el problema real antes de tocar código, extendimos
`benchmark_analytics` con un escenario de estadio al 80 % de ocupación:
**50.000 asientos con 40.000 ventas confirmadas precargadas** (1 asiento por
pedido). Sobre el código previo a las correcciones
([`resumen_baseline_con_vendidas.md`](experimentos/03_analytics/resumen_baseline_con_vendidas.md)):

- Cada llamada a `listar_eventos` recorría los 40.000 pedidos históricos del
  `HashMap` bajo `Mutex<EstadoEvento>`, tardando **`188 µs`** (más de 7× lo que
  costaba recorrer el `Vec` de 50.000 asientos).
- Con **1 solo lector sin pausa**, el throughput de ventas de `MotorMutex` colapsó
  de **3.468.471 a 76 ventas/s (−100,0 %, p99 = `976,7 ms`)**.
- Incluso con **4 lectores a ritmo fijo (1 consulta/ms)** las ventas cayeron
  **−62,8 %** (`mutex`) y **−66,0 %** (`mpsc`).

### Corrección implementada

1. **Eliminación de pedidos confirmados en `Evento` (`reservas_activas`):**
   `Evento::confirmar` remueve la reserva cerrada y `Evento::contar_por_estado`
   recorre únicamente las reservas temporales activas ($O(|\text{reservas activas}|)$).
   Solo con este cambio, la lectura directa al motor bajó de **`188 µs` a
   `0,32 µs`** (~588× más rápida) y la caída a ritmo fijo desapareció.
2. **Desacople de lecturas con [`CacheAnalytics`](../src/concurrencia/cache_analytics.rs):**
   envuelve `ConsultarAnalytics` y `ListarEventos` en `SesionCliente` mediante una
   foto compartida [`FotoEventos`](../src/concurrencia/foto_eventos.rs)
   (`Arc<Vec<ResumenEvento>>` + `tomada_en: Instant`), sin hilos extra:
   - Dentro del TTL (`cache_analytics_ms = 250 ms` por defecto, configurable en
     `.ini` y `--cache-analytics-ms`, desactivable con `0`), los lectores solo
     toman `RwLock::read()`, clonan el `Arc` y sueltan el lock antes de serializar.
   - Al vencer el TTL, exactamente un lector gana el turno con
     `refrescando.compare_exchange(false, true, AcqRel, Acquire)` (*single-flight*,
     blindado contra pánicos con `catch_unwind`) y refresca contra el motor; el
     resto de los lectores concurrentes sigue sirviendo la foto anterior sin
     esperar.
   - La frescura de la foto se informa al cliente en el campo `edad_ms` de
     `AnalyticsResponseJson` y en la salida de `cliente_analytics`.

### Resultados antes vs. después (50.000 asientos, 40.000 vendidas previas)

| Escenario | Antes (`mutex` baseline) | Después solo `reservas_activas` | Después `desacoplado+cache(250ms)` |
| :--- | :--- | :--- | :--- |
| 0 lectores (base) | 3.468.471 ventas/s (p99 `9,7 µs`) | 3.365.595 ventas/s (p99 `9,7 µs`) | **3.504.399 ventas/s** (p99 `9,7 µs`) |
| 1 lector sin pausa | **76 ventas/s** (−100,0 %, p99 `977 ms`) | 2.593.725 ventas/s (−22,9 %, p99 `10,9 µs`) | **3.463.916 ventas/s (−1,2 %, p99 `9,7 µs`, 5,33 M consultas/s)** |
| 4 lectores (1/ms) | 1.288.820 ventas/s (−62,8 %, p50 cons. `192,6 µs`) | 3.479.240 ventas/s (+3,4 %, p50 cons. `0,70 µs`) | **3.421.890 ventas/s (−2,4 %, p50 cons. `0,26 µs`)** |
| 8 lectores sin pausa | **28 ventas/s** (−100,0 %, p99 `1,0 s`) | 912.592 ventas/s (−72,9 %, p99 `24,2 µs`) | **2.754.874 ventas/s (−21,4 %\*, p99 `12,6 µs`, 7,86 M consultas/s)** |

\* Con 8 lectores sin pausa + 4 vendedores hay 12 hilos girando al 100 % de CPU en
un procesador de 6 núcleos físicos / 12 hilos SMT (11,6 núcleos medios): la caída
residual es saturación de CPU, no bloqueo sobre `Evento`.

Detalle completo en [`docs/experimentos/03_analytics/reporte.md`](experimentos/03_analytics/reporte.md).

---

## 2. Consistencia con 5 o más nodos (sin implementar Raft)

### Diagnóstico

En el diseño anterior, con 5 nodos (quórum de 2 ACKs de réplicas), si solo una
réplica contestaba ACK antes del timeout, el líder truncaba su WAL y reutilizaba
el mismo `seq` en la siguiente operación. Como esa réplica ya había aplicado el
registro viejo en RAM y disco, descartaba el nuevo `seq` por idempotencia basada
únicamente en el número de secuencia y quedaba divergente de forma silenciosa y
permanente. Además, la elección por `total_seq` favorecía justamente a esa réplica
con registros no comprometidos.

### Corrección implementada

Siguiendo la indicación de la cátedra de resolver la falla de diseño sin
implementar Raft completo (`RequestVote`, timeouts aleatorios ni elección por
log), conservamos la elección Chang-Roberts en anillo e incorporamos cuatro
garantías de *primary-backup* con quórum:

1. **Persistir en disco no es aplicar en RAM (`commit_seq`):** cada `SyncWal`
   transporta `commit_seq` y `AvanzarCommit` propaga avances cuando no hay
   tráfico nuevo. Las réplicas escriben en disco y responden `Ack`, pero solo
   aplican en RAM los registros con `seq <= commit_seq`. En el catch-up,
   `RegistrosSync` también incluye `commits` para aplicar registros que la réplica
   ya tenía persistidos.
2. **Nunca revocar ni reutilizar `seq`:** si no se alcanza quórum dentro del
   timeout, el líder no trunca su WAL ni reutiliza ese número de secuencia;
   responde `ErrorReserva::OperacionIncierta` y el registro queda pendiente hasta
   comprometerse o resolverse ante un cambio de líder.
3. ***Fencing* por época e idempotencia por `(seq, epoca)`:** cada
   `RegistroWalEvento` lleva `epoca` (la ronda de vista del cluster). Cada evento
   persiste `epoca_maxima` en `epoca_evento_{id}.meta` y rechaza mensajes de
   épocas obsoletas (`ErrorPersistencia::EpocaObsoleta`). En el sufijo no
   comprometido (`seq > commit_seq`), si llega el mismo `seq` con una época mayor,
   la réplica trunca ese sufijo (que nunca tocó RAM) y adopta el registro nuevo.
4. **Reincorporación con `Divergencia` y desacople de `total_seq`:** `PedirSync`
   envía `(ultimo_seq, epoca_ultimo)` por evento. Si el líder tiene una época
   estrictamente mayor sobre un sufijo divergente, responde
   `RespuestaControl::Divergencia { evento_id, commit_seq }`; la réplica trunca
   hasta `commit_seq` y reconstruye en RAM solo ese evento. Al asumir un nuevo
   líder dentro de la barrera `promoviendo`, sincroniza con las réplicas vivas y
   ejecuta `comprometer_pendientes_locales`. `nodo_backend` dejó de pasar
   `total_seq` a `NodoControl`.

Verificado en `tests/test_reentrega_persistencia_cluster.rs` (escenario de 5 nodos
con 1 solo ACK, rechazo por época obsoleta y truncado de sufijo en líder depuesto).

---

## 3. Particionamiento de eventos entre nodos (sharding)

### Cómo funciona el flujo y la replicación parcial

En lugar de que todos los nodos carguen y repliquen el 100 % de la cartelera, los
eventos se particionan de forma determinística con factor de replicación
configurable (`[cluster] factor_replicacion` o `--factor-replicacion`, **`3` por
defecto**, con $R_{\text{efectivo}} = \min(R, N)$ para mantener compatibilidad
con clusters de 1 y 2 nodos):

```mermaid
flowchart LR
    C["Clientes / Analytics"] -->|"Compra evento E"| N["Nodo cualquiera"]
    N -->|"Si no es líder de E:\nNoSoyLider { evento_id, dir }"| L["Líder del shard de E\n(1ª réplica viva del grupo)"]
    L -->|"SyncWal (quórum R/2 + 1)"| R1["Réplica 1 de E"]
    L -->|"SyncWal (quórum R/2 + 1)"| R2["Réplica 2 de E"]
    N -.->|"PedirResumen (scatter-gather)\npara ListarEventos / Analytics"| L
```

- **Asignación determinística ([`UbicacionShard`](../src/cluster/ubicacion_shard.rs)):**
  ordenando los nodos del anillo por `id`, las réplicas de un evento `e` son los
  $R_{\text{efectivo}}$ nodos consecutivos empezando en `e mod N`. Por ejemplo, en
  un cluster de 5 nodos con `R = 3`, cada nodo almacena en memoria y en disco solo
  **3/5 de los eventos**. El **líder del shard** de `e` es la primera réplica del
  grupo presente en la vista de nodos vivos.
- **Carga parcial y replicación por grupo:** `nodo_backend` abre y persiste
  únicamente los eventos donde el nodo es réplica. `ReplicadorCluster::con_sharding`
  envía `SyncWal` solo a las réplicas del grupo del evento exigiendo quórum
  $R_{\text{efectivo}} / 2 + 1$, y `PedirSync` filtra por los eventos locales del
  nodo.
- **`PedidoId` por evento y enrutamiento:** cada `Evento` mantiene su propio
  contador `ultimo_pedido` (reconstruido desde su WAL), evitando colisiones de
  `TX-{evento}-P{pedido}` cuando conviven múltiples líderes de shard. Si un nodo
  recibe una escritura de un evento ajeno, responde
  `RespuestaServidor::NoSoyLider { lider, direccion, evento_id }`, que los
  clientes siguen automáticamente.
- **Listado de cartelera y analytics (*scatter-gather*):** `SesionCliente`
  combina los resúmenes locales (desde `CacheAnalytics`) con `PedirResumen`
  enviado a los líderes remotos con timeout acotado, marcando `[no disponible]` si
  el líder de algún shard no responde.

- **Vista dinámica `(ronda, vivos)`, failover por shard y caché de líder:**
  - `Eleccion` y `Coordinador` propagan `vivos: Vec<u32>` y solo cierran vista si
    `UbicacionShard::tiene_quorum_vista` valida mayoría estricta (evitando
    *split-brain*). `SesionCliente` valida quórum de vista
    (`lider_con_quorum_vista`) antes de aceptar escrituras.
  - `nodo_backend` recibe `VistaControl` (anterior y nueva), actualiza
    `epoca = ahora.ronda` y dispara promoción por shard
    (`UbicacionShard::liderazgo_recien_asumido`), absorbiendo el historial de sus
    réplicas y ejecutando `ResolutorHuerfanas` solo para los eventos recién
    asumidos.
  - Una caída confirmada por `MonitorHeartbeat` (`MiembroCaidoHeartbeat`) de
    cualquier miembro en `vivos` dispara elección para recomputar la vista y
    hacer failover del shard que lideraba (distinguiéndola de fallos puntuales de
    `EnlaceSucesor` para evitar tormentas de elecciones bajo carga).
  - `ClienteCarga` cachea la dirección del líder por `evento_id`
    (`Mutex<HashMap<u32, String>>`, TCP siempre fuera del lock, con invalidación
    y reintento automático si el líder cae). Detalle completo en
    [`docs/desarrollo/11_vista_dinamica_y_cache_lider.md`](desarrollo/11_vista_dinamica_y_cache_lider.md).

---

## 4. Eliminación del lock único del evento durante cualquier operación

### 4.1 Capa en memoria: `MotorDesacoplado` + `RegistroTickets` *lock-free*

En el diseño anterior (`MotorMutex`), un único `Mutex<EstadoEvento>` serializaba
asientos, reservas, tickets y validaciones en molinetes. Se implementó
[`MotorDesacoplado`](../src/concurrencia/motor_desacoplado.rs) (ya conectado en
[`MotorRecuperado`](../src/red/motor_recuperado.rs) y
[`nodo_backend`](../src/bin/nodo_backend.rs)), que separa ambos dominios por evento:

- **Asientos y `reservas_activas`:** `Mutex<Evento>` acotado únicamente a
  operaciones breves en RAM (`sugerir`, `reservar`, `confirmar`, `liberar`).
- **Tickets y molinetes ([`RegistroTickets`](../src/concurrencia/registro_tickets.rs)):**
  estructura **100 % *lock-free*** sin `unsafe` basada en arreglos contiguos por
  asiento (`estados: Vec<AtomicU8>`, `duenos: Vec<AtomicU64>`, `ingresados:
  AtomicUsize` — **9 bytes por asiento**):
  - `emitir` solo habilita desde `NO_EMITIDO` (`dueno.store(Relaxed)` seguido de
    `estado.store(EMITIDO, Release)` antes de soltar `Mutex<Evento>`), evitando
    reactivar tickets usados en replays.
  - `puede_ingresar` y `validar_ingreso` jamás tocan `Mutex<Evento>` ni alocan
    memoria (parseo canónico en cero alocaciones con validación de evento, rango
    `1..=N`, `PedidoId == 0` y rechazo de ceros a la izquierda, signos u overflow).
  - `validar_ingreso` consume con un único `compare_exchange(EMITIDO, USADO,
    AcqRel, Acquire)` garantizando exactamente un ganador entre N molinetes
    concurrentes; solo el ganador incrementa `ingresados`.
  - `listar_eventos` lee `tickets.ingresados()` **antes** de adquirir
    `Mutex<Evento>`, garantizando siempre `ingresados <= vendidos` por relación
    *happens-before*.

Resultados empíricos (100.000 llamadas, promedio de 5 corridas en Ryzen 5 5600):

| Escenario | Hilos | `MotorMutex` | `MotorMpsc` | **`MotorDesacoplado`** | Mejora sobre `mutex` |
| :--- | ---: | ---: | ---: | ---: | :--- |
| E1 (evento caliente) | 4 | 3.593.809 ops/s (p50 `0,29 µs`) | 486.516 ops/s | **5.481.383 ops/s** (p50 `0,24 µs`) | **+52,5 %** throughput, −52 % ctx vol. |
| E1 (evento caliente) | 16 | 2.172.869 ops/s (p50 `1,96 µs`) | 581.167 ops/s | **3.423.385 ops/s** (p50 `0,44 µs`) | **+57,5 %** throughput, p50 **4,5× menor** |
| E1 (evento caliente) | 64 | 2.184.331 ops/s (p50 `2,91 µs`, `12,8 MiB`) | 578.659 ops/s (`14,3 MiB`) | **3.426.010 ops/s** (p50 `0,44 µs`, `10,0 MiB`) | **+56,8 %** throughput, p50 **6,6× menor**, **−22 % RAM** |
| E2 (50 eventos) | 64 | 22.735.218 ops/s (p99 `3,75 µs`, `12,9 MiB`) | 768.556 ops/s (`27,5 MiB`) | **29.702.405 ops/s** (p99 `1,10 µs`, `9,9 MiB`) | **+30,6 %** throughput, p99 **−71 %**, **−23 % RAM** |

Sobre por qué se conservó `Mutex<Evento>` (y no `RwLock<Evento>`) para asientos:
una vez sacados los molinetes (*lock-free*) y analytics (`CacheAnalytics`), sobre
`Evento` solo quedan escrituras breves de nanosegundos y `sugerir_asientos`; para
secciones críticas tan cortas, `Mutex` evita el overhead y el riesgo de *writer
starvation* de `pthread_rwlock` en Linux.

Detalle completo en [`docs/experimentos/02_concurrencia/reporte.md`](experimentos/02_concurrencia/reporte.md).

### 4.2 Capa de persistencia (`MotorConWal` sin locks durante I/O)

En la versión anterior, `MotorConWal` retenía un `Mutex` por evento mientras
escribía en disco (`sync_data`) y esperaba los ACKs de red, y `GestorWal` retenía
`Mutex<WalEvento>` bloqueando lecturas de catch-up.

Se rediseñó la capa de persistencia con **estados tentativos + actor escritor con
*group commit***:

1. **Estados tentativos en memoria ([`MotorTransaccional`](../src/dominio/motor_transaccional.rs)):**
   `EstadoAsiento` incorpora `PendienteReserva`, `Confirmando` y `Liberando`, y
   `RegistroTickets` incorpora `ESTADO_VALIDANDO` mediante CAS atómico. Mientras
   un recurso está en estado tentativo, ninguna otra operación puede tocarlo; así
   dos operaciones concurrentes sobre el mismo evento jamás comparten recursos y
   **conmutan** en el WAL.
2. **Actor [`EscritorWal`](../src/persistencia/escritor_wal.rs) con *group commit*:**
   único dueño de los archivos `WalEvento` (se eliminó `Mutex<WalEvento>`). Drena
   hasta 64 escrituras pendientes por pasada, mueve los payloads sin clonar y
   ejecuta un único `write_all` + `sync_data` por evento. Las lecturas de
   [`GestorWal`](../src/persistencia/gestor_wal.rs) operan en streaming
   *lock-free* sin esperar al `fsync`.
3. **Pipeline `preparar → WAL → replicar → completar` ([`MotorConWal`](../src/persistencia/motor_con_wal.rs) + [`AplicadorCommits`](../src/persistencia/aplicador_commits.rs)):**
   `preparar` toma un lock corto (o CAS en molinetes) y lo suelta antes del WAL y
   de la replicación TCP. Para evitar desordenamiento tras el *group commit*,
   `EscritorWal` asigna un `turno` monotónico por evento y
   [`CoordinadorOrdenReplicacion`](../src/cluster/coordinador_orden_replicacion.rs)
   encola hacia [`ReplicadorCluster`](../src/cluster/replicador_cluster.rs) en
   orden estricto sin sostener locks durante I/O; cada worker de par agrupa hasta
   64 `SyncWal` contiguos en un `SyncWalLote` (1 RTT + 1 `fsync` en la réplica),
   `WalEvento::avanzar_commit` opera en $O(\text{recién comprometidos})$ en RAM y
   al alcanzarse quórum `completar` aplica la transición final de forma
   infalible.

Verificado con un test de disco lento simulado en
`tests/test_reentrega_persistencia_cluster.rs` que comprueba que lecturas en RAM y
lecturas del WAL completan en milisegundos mientras una escritura espera un
`fsync` artificialmente demorado. Detalle de diseño en
[`docs/diseno/09_reentrega_persistencia_quorum_sharding.md`](diseno/09_reentrega_persistencia_quorum_sharding.md).

---

## 5. Nota sobre idempotencia y eliminación de pedidos históricos

En la versión presentada inicialmente, `Evento` retenía indefinidamente todos los
pedidos confirmados en un `HashMap` para devolver `PedidoYaConfirmado` ante
reintentos. Esto tenía dos problemas señalados por la cátedra:

1. Mezclaba la idempotencia del cobro externo con el estado del inventario en
   memoria, haciendo crecer el `HashMap` sin límite con las ventas del evento.
2. Degradaba severamente las consultas de estado (`188 µs` con 40.000 ventas).

Cambio aplicado en [`src/dominio/evento.rs`](../src/dominio/evento.rs) y
[`docs/diseno/04_reglas_dominio.md`](diseno/04_reglas_dominio.md):

- `Evento` ahora mantiene únicamente `reservas_activas`: solo los pedidos
  temporales pendientes de confirmar o liberar.
- Al confirmar una venta, los asientos pasan a `Vendido`, se emiten los tickets y
  la entrada del pedido se elimina de `reservas_activas`.
- Se eliminó la variante muerta `ErrorReserva::PedidoYaConfirmado`: un reintento
  de `confirmar` sobre un pedido ya cerrado devuelve `ReservaNoVigente`, y
  `liberar` sobre un pedido cerrado o inexistente es *no-op* (`Ok(())`) sin tocar
  asientos `Vendido`.
- La idempotencia frente a reintentos de cobro y *failover* sigue resuelta donde
  corresponde: en el `transaccion_id` determinista (`TX-{evento}-P{pedido}`)
  junto al caché de idempotencia y modo `solo_consulta` de `mock_pagos`, mientras
  que el historial de compras confirmadas vive en el WAL
  ([`EstadoCompraWal`](../src/persistencia/estado_compra_wal.rs), usado por
  `ResolutorHuerfanas::resolver_con_wal`) y ya no ocupa memoria en `Evento`.

---

## 6. Claridad del modelo de concurrencia del sistema

Para despejar cualquier ambigüedad sobre los modelos usados en cada parte del
servidor (y por qué en la presentación convivían referencias a *mutex* y *actores*):

| Capa del sistema | Modelo de concurrencia | Componentes concretos |
| :--- | :--- | :--- |
| **Inventario y molinetes en RAM** | **Memoria compartida desacoplada + atómicos *lock-free*** | `MotorDesacoplado`: `Mutex<Evento>` por evento (asientos y `reservas_activas`) + `RegistroTickets` *lock-free* (molinetes). |
| **Analytics y cartelera** | **Foto compartida con refresco perezoso *single-flight* + *scatter-gather*** | `CacheAnalytics` + `FotoEventos` (`RwLock` + `AtomicBool`) combinados con `PedirResumen` hacia líderes de otros shards. |
| **Persistencia WAL y replicación** | **Actores con canales `mpsc` (*group commit* + *batching* por par)** | `EscritorWal` (actor dueño de los WAL con *group commit* FIFO) + `CoordinadorOrdenReplicacion` + `ReplicadorCluster` (1 worker TCP persistente por réplica con `SyncWalLote` y `AvanzarCommit` coalesceado) + `GestorWal` con lecturas *lock-free*. |
| **Plano de control del cluster** | **Modelo de actores** | `NodoControl` (hilo único dueño de `EstadoCluster` con vista dinámica `(ronda, vivos)` de quórum de mayoría, elección Chang-Roberts, promoción por shard y failover ante `MiembroCaidoHeartbeat`). |
| **Red de clientes** | **I/O asíncrono sin límite artificial de conexiones** | `ServidorTcpAsync` (`Tokio` con timeouts de `60 s` y tope de `64 KiB` por línea) + `spawn_blocking` hacia `SesionCliente`. |
| **Prototipos comparados (no usados en producción)** | **Líneas base históricas y test diferencial** | `MotorMutex` y `MotorMpsc` se conservan únicamente para reproducir los benchmarks comparativos y la suite diferencial. |

---

## 7. Cómo verificar estas correcciones

```bash
# Auditoría estricta de cátedra, formato, linter, tests completos y documentación
python3 scripts/auditar_reglas.py
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo test --test test_reentrega_persistencia_cluster
cargo doc --no-deps

# Demo automática completa con analytics en vivo (3 nodos, 16 verificaciones)
./scripts/demo.sh --auto --analytics-en-linea

# Demo de 5 nodos con sharding R=3 (compras paralelas por evento y failover de shard)
./scripts/demoMultiplesEventos.sh --auto
./scripts/demoMultiplesEventos.sh --recuperacion-compra-huerfana --auto

# Reproducir benchmarks de analytics y concurrencia
cargo run --release --bin benchmark_analytics -- \
  --salida docs/experimentos/03_analytics/datos_crudos_post_correcciones.csv \
  > docs/experimentos/03_analytics/resumen_post_correcciones.md
./scripts/correr_benchmark_concurrencia.sh todo
```
