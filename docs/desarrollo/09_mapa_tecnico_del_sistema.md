# Mapa Técnico del Sistema y Concurrencia

Referencia rápida de todos los módulos del repositorio, cómo se conectan en tiempo de ejecución y dónde vive cada primitiva de sincronización (locks, canales, atómicos y cómo evitamos *deadlocks*, *race conditions* e inanición).

---

## 1. Mapa de Módulos y Responsabilidades

| Módulo (`src/`) | Qué hace | Piezas principales |
| :--- | :--- | :--- |
| **`dominio/`** | Reglas puras de negocio, sin locks ni red. | `Evento` (grilla de `Asiento`, `EstadoAsiento` Libre/Reservado/Vendido + estados tentativos `PendienteReserva`/`Confirmando`/`Liberando`, `reservas_activas`, `sugerir_asientos` en $O(N)$, `contar_por_estado` en $O(\text{reservas activas})$), `Ticket`, `MotorReserva`, `MotorTransaccional`. |
| **`concurrencia/`** | Protege el estado de cada evento en memoria y desacopla lecturas/molinetes. | `MotorDesacoplado` (**en producción**: `Mutex<Evento>` + `RegistroTickets` *lock-free* por asiento con `ESTADO_VALIDANDO`), `CacheAnalytics` + `FotoEventos` (foto compartida *single-flight* sin hilos extra), `EstadoEvento`, `MotorMutex` y `MotorMpsc` (prototipos comparados). |
| **`persistencia/`** | Durabilidad local sin locks en I/O, recuperación tras caída y reportes batch. | `WalEvento` (`wal_evento_{id}.jsonl` + `epoca_evento_{id}.meta`), `EscritorWal` (actor con *group commit* FIFO), `GestorWal` (lecturas *lock-free*), `MotorConWal`, `AplicadorCommits`, `EstadoCompraWal`, `ReconstructorWal`, `ResolutorHuerfanas`, `LoggerBatch`, `ProcesadorBatch`. |
| **`compra/`** | Orquestación de compra en 2 fases + clientes TCP a servicios externos. | `OrquestadorCompra`, `GestorPagosTcp`, `NotificadorMailEnCola` (workers + backoff), `NotificadorMailTcp`, `EstadisticasCompras`. |
| **`cluster/`** | Plano de control (anillo + vista dinámica), sharding y replicación ordenada con quórum. | `NodoControl` (actor del anillo), `VistaControl`, `UbicacionShard`, `MonitorHeartbeat`, `ServidorControl`, `CoordinadorOrdenReplicacion`, `ReplicadorCluster` (workers TCP persistentes con `SyncWalLote`), `SincronizadorWal`, `EstadoCluster`. |
| **`red/`** | Entrada/salida de clientes externos y utilidades CLI. | `ServidorTcpAsync` (`Tokio`), `SesionCliente`, `AplicadorWalNodo`, `ConfigRed`, `TrazaPeticiones`, `ClienteAnalytics`, `ClienteCarga`. |
| **`protocolo/`** | Contratos NDJSON de clientes, pagos y mails. | `SolicitudCliente`, `RespuestaServidor`, `SolicitudPagoJson`, `RespuestaPagoJson`, `SolicitudMailJson`, `RespuestaMailJson`. |
| **`mocks/`** | Servicios externos simulados por TCP. | `ServidorMockPagos` (idempotencia FIFO + `solo_consulta`), `ServidorMockMail` (fallas deterministas). |
| **`benchmark/`** | Medición de protocolos, concurrencia y analytics. | `RunnerBenchmark`, `ReporteComparativo` + binarios `benchmark_*`. |

---

## 2. Flujo de Punta a Punta en `nodo_backend`

1. **Entrada TCP (`ServidorTcpAsync`):** el loop `async` acepta conexiones sin tope artificial y crea una tarea Tokio liviana por cada conexión, leyendo líneas NDJSON con tope de `64 KiB` y timeout de `60 s`.
2. **Despacho (`SesionCliente::procesar_linea`):** se ejecuta en `tokio::task::spawn_blocking` porque debajo hay I/O síncrono (WAL, replicación, pagos).
   - **Lecturas y Analytics** (`ConsultarEstado`, `ListarEventos`, `ConsultarAnalytics`, `SugerirAsientos`): cualquier nodo sirve sus eventos locales desde `CacheAnalytics` (TTL `250 ms` por omisión) y, en modo sharding, combina los eventos que no replica mediante *scatter-gather* (`PedirResumen`).
   - **Escrituras** (`ReservarAsientos`, `ValidarIngreso`): pasan por `redireccion_para_evento()`. Si no hay líder/quórum de vista (`lider_con_quorum_vista`) o este nodo no es el líder del shard del evento, devuelve `NoSoyLider { lider_id, direccion, evento_id }`; si `promoviendo > 0`, devuelve `NoSoyLider` sin dirección hasta completar la promoción.
3. **Compra (`OrquestadorCompra::comprar`):**
   - `motor.reservar(...)` → `MotorConWal` ejecuta `preparar` (marca asientos como `PendienteReserva` bajo lock breve y **suelta el lock**), persiste `Reservar` en el actor `EscritorWal` (*group commit*), replica en orden de turno con `ReplicadorCluster` (`SyncWalLote`, quórum $R_{\text{efectivo}} / 2 + 1$) y, al alcanzar quórum, `completar` pasa los asientos a `Reservado` (si falla el quórum responde `ErrorReserva::OperacionIncierta` sin truncar ni reutilizar `seq`).
   - `pagos.cobrar(...)` → viaje TCP a `mock_pagos` **sin ningún lock tomado**.
   - Según el resultado del pago: `confirmar_reserva` (`Confirmando → WAL → quórum → Vendido` + emisión atómica de tickets en `RegistroTickets` + mail en `NotificadorMailEnCola` + `LoggerBatch` y `EstadisticasCompras`) o `liberar_reserva` (`Liberando → WAL → quórum → Libre`).
4. **Molinete (`ValidarIngreso`):** en RAM, `MotorDesacoplado` valida con CAS `EMITIDO -> ESTADO_VALIDANDO` en `RegistroTickets` sin tocar `Mutex<Evento>`, persiste/replica en WAL/quórum sin locks y completa a `USADO` al alcanzarse quórum.
5. **Failover de shard (caída de cualquier líder de shard):**
   - `MonitorHeartbeat` del predecesor detecta 3 s sin ACK y envía `MiembroCaidoHeartbeat` a `NodoControl`.
   - `NodoControl` inicia una nueva ronda Chang-Roberts propagando `vivos` y cierra vista solo con mayoría estricta (`tiene_quorum_vista`).
   - Antes de publicar la nueva `VistaControl`, el observador sube `epoca = ahora.ronda`; si el nodo asume shards nuevos (`liderazgo_recien_asumido`), incrementa `promoviendo`, sincroniza con las réplicas vivas de esos shards (catch-up histórico), compromete pendientes locales y ejecuta `ResolutorHuerfanas::resolver_con_wal` solo sobre esos eventos.

---

## 3. Sincronización, Locks y Prevención de Deadlocks

### 3.1 Mapa de primitivas de sincronización

| Componente | Primitiva | Qué protege | Alcance / Duración |
| :--- | :--- | :--- | :--- |
| `MotorDesacoplado` | `HashMap<evento_id, (Mutex<Evento>, RegistroTickets)>` | `Mutex<Evento>` protege asientos y `reservas_activas` de **un** evento. | Solo operaciones breves en RAM (ns–µs). Nunca I/O ni molinetes. |
| `RegistroTickets` | `Vec<AtomicU8>` + `Vec<AtomicU64>` + `AtomicUsize` | Emisión y consumo único de tickets por asiento (9 B/asiento). | **100 % *lock-free*** (*Release–Acquire* al emitir; `CAS AcqRel` al ingresar). |
| `CacheAnalytics` | `RwLock<Option<FotoEventos>>` + `AtomicBool` (`refrescando`) | Foto compartida `Arc<Vec<ResumenEvento>>` con TTL y refresco *single-flight*. | Lectura en ns (clon de `Arc`); refresco sin hilos extra y sin bloquear lectores. |
| `MotorConWal` / `AplicadorCommits` | `lock_ram: Mutex<()>` + `SeguidorCommit` | Aplicación ordenada de commits ya confirmados en RAM (sin I/O). | Nanosegundos; nunca cruza disco ni red. |
| `EscritorWal` | Actor único con `mpsc::channel` | Dueño exclusivo de los `WalEvento` (`wal_evento_{id}.jsonl`); *group commit* FIFO. | Sin `Mutex<WalEvento>`; `GestorWal` lee en streaming *lock-free*. |
| `SesionCliente` | `RwLock<EstadoCluster>` + `AtomicUsize` (`promoviendo`) | Lectura concurrente de la vista `(ronda, vivos)` sin contención. | Nanosegundos; el lock se suelta antes de ejecutar el pedido. |
| `SesionCliente` | `Mutex<PedidoId>` (fallback sin WAL) | Con WAL el `PedidoId` es por evento (`Evento::ultimo_pedido`). | Incremento de un `u64` (ns). |
| `EstadisticasCompras` | `Mutex<ResumenCompras>` | Contadores de cobros/ventas del nodo. | Incremento de enteros (ns). |
| `ReplicadorCluster` | `CoordinadorOrdenReplicacion` + 1 `mpsc::sync_channel(512)` por par | Encolado ordenado por turno + cola acotada hacia worker TCP con `SyncWalLote`. | Solo `try_send` en el lock; sin lock global ni bloqueo por par caído. |
| `NotificadorMailEnCola` | `Mutex<VecDeque>` + `Condvar` | Cola acotada de mails pendientes para el pool de workers. | `notificar()` solo encola y señaliza; el envío TCP va fuera del lock. |
| `LoggerBatch` | `Mutex<EstadoLogger>` | `File` abierto de ventas diarias y pagos mensuales. | Solo escritura de una línea JSONL. |
| `ServidorMockPagos` | `Mutex<(HashMap, VecDeque)>` + `AtomicUsize` (tope 256) | Idempotencia por `transaccion_id` (hasta 100.000 entradas) y tope de hilos. | Solo lookup/insert en memoria; `println!` y log van fuera del lock. |
| `ClienteCarga` | `AtomicUsize` + `(Mutex<usize>, Condvar)` + `Mutex<HashMap<u32, String>>` | Pool de 256 workers, barrera de largada y caché de líder por `evento_id`. | La caché de líder se lee/escribe en ns y nunca durante TCP. |

### 3.2 Por qué no hay deadlocks

1. **Cero locks retenidos durante I/O de disco o red:** `MotorConWal` suelta el lock breve de `preparar` antes de escribir en `EscritorWal` y antes de replicar en `ReplicadorCluster`; `CoordinadorOrdenReplicacion` solo ejecuta `try_send` no bloqueante bajo su lock.
2. **Sin locks anidados entre eventos:** `MotorDesacoplado` toma a lo sumo el lock de **un único `evento_id`** por operación (y los molinetes no toman ninguno). Se rompe *Hold and Wait* y no hay espera circular.
3. **Nunca se hace red hacia clientes/pagos/mail con locks de dominio tomados:** el cobro TCP (`OrquestadorCompra`), el envío de mails (`NotificadorMailEnCola`) y la escritura de logs en consola (`ServidorMockPagos`) se ejecutan siempre **fuera** de los locks de memoria compartida.
4. **En `MotorMpsc` (prototipo actor comparado):** cada evento tiene su hilo dueño que procesa comandos del canal `sync_channel(4096)` y responde por un canal `oneshot` (`mpsc::channel()`). El dueño nunca espera a un llamador, por lo que es estructuralmente libre de deadlocks. En `Drop`, primero se sueltan todos los emisores y luego se hace `join()` de cada hilo dueño.
5. **En `NodoControl` (actor del anillo):** el estado del cluster vive dentro de un único hilo actor alimentado por un canal de `EventoControl`. `EstadoCluster` se publica a los lectores en una copia aparte detrás de `RwLock`, que `SesionCliente` lee y suelta de inmediato.

### 3.3 Cómo evitamos *race conditions* e inanición (*starvation*)

- **Cero sobreventa / doble ingreso:** las validaciones y mutaciones de asientos (`reservar`, `confirmar`, `liberar`) ocurren dentro de `Mutex<Evento>`. En molinetes, `RegistroTickets` ejecuta un único `compare_exchange(EMITIDO, USADO, AcqRel, Acquire)` atómico por asiento, garantizando un único ganador entre N molinetes concurrentes sin locks. En `listar_eventos`, `tickets.ingresados()` se lee **antes** de tomar `Mutex<Evento>`, preservando siempre `ingresados <= vendidos`. El `transaccion_id` determinista (`TX-{evento}-P{pedido}`) + caché idempotente en `mock_pagos` evitan doble cobro en reintentos y failovers.
- **Protección contra micro-ventana de promoción:** `NodoControl::publicar_cambios` avisa al observador *antes* de publicar `RolNodo::Lider` en `publicado`, subiendo `promoviendo: AtomicUsize` antes de que ningún cliente pueda ver al nodo como líder.
- **Sin inanición de escritores por analytics:** `Evento` ya no guarda pedidos históricos confirmados (`contar_por_estado` corre en $O(|\text{reservas activas}|)$, `0,32 µs` incluso con 40.000 ventas previas) y `CacheAnalytics` atiende a todos los lectores desde una foto compartida `Arc<Vec<ResumenEvento>>` con refresco *single-flight* cada `250 ms` (protegido contra pánicos con `catch_unwind`), sin disputar el `Mutex<Evento>`. Además, `ListarEventos` lo atienden los Followers localmente.
- **Protección contra picos de carga:** canales acotados (`64` en `ReplicadorCluster`, `4096` en `MotorMpsc`), timeouts de I/O (`60 s`) y tope por línea (`64 KiB`) en `ServidorTcpAsync`, y pool acotado de `256` hilos en `ClienteCarga` evitan agotamiento de memoria y file descriptors.
