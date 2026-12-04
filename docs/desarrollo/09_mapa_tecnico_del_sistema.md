# Mapa Técnico del Sistema y Concurrencia

Referencia rápida de todos los módulos del repositorio, cómo se conectan en tiempo de ejecución y dónde vive cada primitiva de sincronización (locks, canales, atómicos y cómo evitamos *deadlocks*, *race conditions* e inanición).

---

## 1. Mapa de Módulos y Responsabilidades

| Módulo (`src/`) | Qué hace | Piezas principales |
| :--- | :--- | :--- |
| **`dominio/`** | Reglas puras de negocio, sin locks ni red. | `Evento` (grilla de `Asiento`, `EstadoAsiento` Libre/Reservado/Vendido, `reservas_activas` sin historial de ventas confirmadas, `sugerir_asientos` en $O(N)$, `contar_por_estado` en $O(\text{reservas activas})$), `Ticket`, `MotorReserva` (trait común). |
| **`concurrencia/`** | Protege el estado de cada evento en memoria y desacopla lecturas/molinetes. | `MotorDesacoplado` (**en producción**: `Mutex<Evento>` + `RegistroTickets` *lock-free* por asiento), `CacheAnalytics` + `FotoEventos` (foto compartida *single-flight* sin hilos extra), `EstadoEvento`, `MotorMutex` y `MotorMpsc` (prototipos comparados). |
| **`persistencia/`** | Durabilidad local, recuperación tras caída y reportes batch. | `WalEvento` (`evento_{id}.wal` en disco), `GestorWal`, `MotorConWal`, `ReconstructorWal`, `ResolutorHuerfanas`, `LoggerBatch`, `ProcesadorBatch`. |
| **`compra/`** | Orquestación de compra en 2 fases + clientes TCP a servicios externos. | `OrquestadorCompra`, `GestorPagosTcp`, `NotificadorMailEnCola` (workers + backoff), `NotificadorMailTcp`, `EstadisticasCompras`. |
| **`cluster/`** | Plano de control (anillo + elección) y replicación con quórum. | `NodoControl` (actor del anillo), `MonitorHeartbeat`, `ServidorControl`, `ReplicadorCluster` (workers TCP persistentes), `SincronizadorWal`, `EstadoCluster`. |
| **`red/`** | Entrada/salida de clientes externos y utilidades CLI. | `ServidorTcpAsync` (`Tokio`), `SesionCliente`, `AplicadorWalNodo`, `ConfigRed`, `TrazaPeticiones`, `ClienteAnalytics`, `ClienteCarga`. |
| **`protocolo/`** | Contratos NDJSON de clientes, pagos y mails. | `SolicitudCliente`, `RespuestaServidor`, `SolicitudPagoJson`, `RespuestaPagoJson`, `SolicitudMailJson`, `RespuestaMailJson`. |
| **`mocks/`** | Servicios externos simulados por TCP. | `ServidorMockPagos` (idempotencia FIFO + `solo_consulta`), `ServidorMockMail` (fallas deterministas). |
| **`benchmark/`** | Medición de protocolos, concurrencia y analytics. | `RunnerBenchmark`, `ReporteComparativo` + binarios `benchmark_*`. |

---

## 2. Flujo de Punta a Punta en `nodo_backend`

1. **Entrada TCP (`ServidorTcpAsync`):** el loop `async` adquiere primero un permiso del `Semaphore(1024)` (backpressure real) y recién después hace `accept()`. Cada conexión corre como tarea Tokio que lee líneas NDJSON con tope de `64 KiB` y timeout de `60 s`.
2. **Despacho (`SesionCliente::procesar_linea`):** se ejecuta en `tokio::task::spawn_blocking` porque debajo hay I/O síncrono (WAL, replicación, pagos).
   - **Lecturas** (`ConsultarEstado`, `ListarEventos`, `SugerirAsientos`): cualquier nodo (Líder o Follower) responde localmente sin redirigir. `ListarEventos` lee desde `CacheAnalytics` (TTL configurable, 250 ms por omisión).
   - **Escrituras y Analytics** (`ReservarAsientos`, `ValidarIngreso`, `ConsultarAnalytics`): pasan por `redireccion()`. Si `!estado.es_lider()` devuelven `NoSoyLider` con la dirección del líder; si `promoviendo > 0` devuelven `NoSoyLider` sin dirección hasta que termine el catch-up de promoción. `ConsultarAnalytics` en el Líder sirve la foto de inventario desde `CacheAnalytics` (reportando `edad_ms`) sin bloquear las ventas.
3. **Compra (`OrquestadorCompra::comprar`):**
   - `motor.reservar(...)` → `MotorConWal` toma el lock del evento, verifica y aplica en `MotorDesacoplado`, escribe `Reservar` en `WalEvento` (`sync_data`) y envía el registro a todos los Followers por `ReplicadorCluster` esperando a que confirme la mayoría ($\lfloor N/2 \rfloor$ ACKs remotos). Si falla el quórum, revierte RAM y trunca el WAL. **Suelta el lock.**
   - `pagos.cobrar(...)` → viaje TCP a `mock_pagos` **sin ningún lock tomado**.
   - Según el resultado del pago: `confirmar_reserva` (escribe/replica `Confirmar` antes de mutar RAM → marca asientos `Vendido`, habilita tickets atómicamente en `RegistroTickets` y borra la reserva activa → encola mail en `NotificadorMailEnCola` → registra en `LoggerBatch` y `EstadisticasCompras`) o `liberar_reserva` (si fue rechazado).
4. **Molinete (`ValidarIngreso`):** en RAM, `MotorDesacoplado::puede_ingresar` y `validar_ingreso` operan 100 % *lock-free* sobre `RegistroTickets` sin tocar `Mutex<Evento>`. En el camino con WAL, `MotorConWal` consulta `puede_ingresar`, escribe y replica `ValidarIngreso` en WAL/quórum y recién si tuvo éxito consume el ticket en RAM.
5. **Failover (caída del Líder):**
   - `MonitorHeartbeat` del predecesor detecta 3 s sin ACK y avisa a `NodoControl`.
   - `NodoControl` inicia elección Chang-Roberts congelando su `seq_ronda` (`max seq` del WAL). Gana el mayor `(seq_ronda, id_nodo)`.
   - Antes de publicar `RolNodo::Lider` en `publicado`, el callback incrementa `promoviendo` (`AtomicUsize`), corre `SincronizadorWal::sincronizar_con_pares`, toma `MotorConWal::huerfanas_activas()`, ejecuta `ResolutorHuerfanas` con `solo_consulta = true` contra `mock_pagos` y decrementa `promoviendo`. Recién ahí el nuevo Líder acepta escrituras.

---

## 3. Sincronización, Locks y Prevención de Deadlocks

### 3.1 Mapa de primitivas de sincronización

| Componente | Primitiva | Qué protege | Alcance / Duración |
| :--- | :--- | :--- | :--- |
| `MotorDesacoplado` | `HashMap<evento_id, (Mutex<Evento>, RegistroTickets)>` | `Mutex<Evento>` protege asientos y `reservas_activas` de **un** evento. | Solo operaciones breves en RAM (ns–µs). Nunca I/O ni molinetes. |
| `RegistroTickets` | `Vec<AtomicU8>` + `Vec<AtomicU64>` + `AtomicUsize` | Emisión y consumo único de tickets por asiento (9 B/asiento). | **100 % *lock-free*** (*Release–Acquire* al emitir; `CAS AcqRel` al ingresar). |
| `CacheAnalytics` | `RwLock<Option<FotoEventos>>` + `AtomicBool` (`refrescando`) | Foto compartida `Arc<Vec<ResumenEvento>>` con TTL y refresco *single-flight*. | Lectura en ns (clon de `Arc`); refresco sin hilos extra y sin bloquear lectores. |
| `MotorConWal` | `HashMap<evento_id, Arc<Mutex<HashMap<PedidoId, ...>>>>` | Orden estricto WAL ↔ replicación ↔ RAM de **un** evento. | Un evento a la vez; eventos distintos operan en paralelo. |
| `WalEvento` | `Mutex<EstadoArchivo>` (por archivo `evento_{id}.wal`) | Escritura/truncado secuencial y `ultimo_seq` del archivo. | Solo I/O de ese archivo. |
| `SesionCliente` | `RwLock<EstadoCluster>` + `AtomicUsize` (`promoviendo`) | Lectura concurrente del rol/líder actual sin contención. | Nanosegundos; el lock se suelta antes de ejecutar el pedido. |
| `SesionCliente` | `Mutex<PedidoId>` | Generación monotónica de `PedidoId`. | Incremento de un `u64` (ns). |
| `EstadisticasCompras` | `Mutex<ResumenCompras>` | Contadores de cobros/ventas del nodo. | Incremento de enteros (ns). |
| `ReplicadorCluster` | 1 `mpsc::sync_channel(64)` por Follower | Cola acotada de `TrabajoReplicacion` hacia cada worker TCP persistente. | Descarta trabajos vencidos; sin lock global entre Followers. |
| `NotificadorMailEnCola` | `Mutex<VecDeque>` + `Condvar` | Cola acotada de mails pendientes para el pool de workers. | `notificar()` solo encola y señaliza; el envío TCP va fuera del lock. |
| `LoggerBatch` | `Mutex<EstadoLogger>` | `File` abierto de ventas diarias y pagos mensuales. | Solo escritura de una línea JSONL. |
| `ServidorMockPagos` | `Mutex<(HashMap, VecDeque)>` (caché FIFO) | Idempotencia por `transaccion_id` (hasta 100.000 entradas). | Solo lookup/insert en memoria; `println!` y log van fuera del lock. |
| `ClienteCarga` | `AtomicUsize` + `(Mutex<usize>, Condvar)` | Reparto lock-free de tareas entre 256 workers + barrera de largada. | Cero contención en el dispatch; sin deadlocks de barrera. |

### 3.2 Por qué no hay deadlocks

1. **Sin locks anidados entre eventos:** tanto `MotorDesacoplado` como `MotorConWal` toman a lo sumo el lock de **un único `evento_id`** por operación (y los molinetes en `MotorDesacoplado` no toman ninguno). Dos compras sobre eventos distintos nunca compiten entre sí, y dos compras sobre el mismo evento compiten por un único lock (se rompe *Hold and Wait* y no hay espera circular).
2. **Jerarquía estricta en `MotorConWal` y `CacheAnalytics`:** cuando intervienen múltiples capas, el orden es siempre unidireccional: `CacheAnalytics` (solo refresco *single-flight*, con `RwLock` suelto antes de llamar al motor) → `MotorConWal` → `WalEvento` → `MotorDesacoplado`. Nunca se invierte ese orden.
3. **Nunca se hace red hacia clientes/pagos/mail con locks de dominio tomados:** el cobro TCP (`OrquestadorCompra`), el envío de mails (`NotificadorMailEnCola`) y la escritura de logs en consola (`ServidorMockPagos`) se ejecutan siempre **fuera** de los locks de memoria compartida.
4. **En `MotorMpsc` (prototipo actor comparado):** cada evento tiene su hilo dueño que procesa comandos del canal `sync_channel(4096)` y responde por un canal `oneshot` (`mpsc::channel()`). El dueño nunca espera a un llamador, por lo que es estructuralmente libre de deadlocks. En `Drop`, primero se sueltan todos los emisores y luego se hace `join()` de cada hilo dueño.
5. **En `NodoControl` (actor del anillo):** el estado del cluster vive dentro de un único hilo actor alimentado por un canal de `EventoControl`. `EstadoCluster` se publica a los lectores en una copia aparte detrás de `RwLock`, que `SesionCliente` lee y suelta de inmediato.

### 3.3 Cómo evitamos *race conditions* e inanición (*starvation*)

- **Cero sobreventa / doble ingreso:** las validaciones y mutaciones de asientos (`reservar`, `confirmar`, `liberar`) ocurren dentro de `Mutex<Evento>`. En molinetes, `RegistroTickets` ejecuta un único `compare_exchange(EMITIDO, USADO, AcqRel, Acquire)` atómico por asiento, garantizando un único ganador entre N molinetes concurrentes sin locks. En `listar_eventos`, `tickets.ingresados()` se lee **antes** de tomar `Mutex<Evento>`, preservando siempre `ingresados <= vendidos`. El `transaccion_id` determinista (`TX-{evento}-P{pedido}`) + caché idempotente en `mock_pagos` evitan doble cobro en reintentos y failovers.
- **Protección contra micro-ventana de promoción:** `NodoControl::publicar_cambios` avisa al observador *antes* de publicar `RolNodo::Lider` en `publicado`, subiendo `promoviendo: AtomicUsize` antes de que ningún cliente pueda ver al nodo como líder.
- **Sin inanición de escritores por analytics:** `Evento` ya no guarda pedidos históricos confirmados (`contar_por_estado` corre en $O(|\text{reservas activas}|)$, `0,32 µs` incluso con 40.000 ventas previas) y `CacheAnalytics` atiende a todos los lectores desde una foto compartida `Arc<Vec<ResumenEvento>>` con refresco *single-flight* cada `250 ms` (protegido contra pánicos con `catch_unwind`), sin disputar el `Mutex<Evento>`. Además, `ListarEventos` lo atienden los Followers localmente.
- **Protección contra picos de carga:** `Semaphore(1024)` antes de `accept()` en `ServidorTcpAsync`, canales acotados (`64` en `ReplicadorCluster`, `4096` en `MotorMpsc`) y pool acotado de `256` hilos en `ClienteCarga` evitan agotamiento de memoria y file descriptors.
