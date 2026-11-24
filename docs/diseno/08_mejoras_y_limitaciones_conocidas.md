# Mejoras Aplicadas, Limitaciones Conocidas y Trabajo Futuro

Documento de referencia para el informe final y la defensa oral. Reúne los cambios de diseño, mejoras de robustez, concurrencia y rendimiento aplicadas sobre el sistema y la única limitación conocida que queda como trabajo futuro.

---

## 1. Cambios de Diseño, Mejoras y Optimizaciones Aplicadas

### Persistencia y Crash Recovery (`src/persistencia/`, `src/mocks/`)

- **Orden estricto Memoria ↔ WAL y verdadero Write-Ahead (`MotorConWal`):** un único `Arc<Mutex<HashMap<PedidoId, (Vec<u32>, u64, u32, u64)>>>` por `evento_id` cubre la mutación en RAM, la persistencia en disco y la replicación. Evita inversiones de orden sobre el mismo asiento, elimina locks globales entre eventos, guarda `vence` para persistir re-reservas tras vencimiento, limpia `activas` si se revierte una reserva fallida y escribe/replica al WAL **antes** de mutar RAM en `confirmar_reserva`, `liberar_reserva` y `validar_ingreso` (mediante pre-validación sin consumo `MotorReserva::puede_ingresar`, implementada en `MotorMutex` y `MotorMpsc`). Se eliminó además el motor legacy `MotorReservaMock` de la semana 1 migrando los últimos tests a `MotorMutex`.
- **Reversión de WAL ante fallos (`WalEvento::truncar_hasta` / `GestorWal::revertir_ultimo`):** tanto si falla el quórum de replicación en el Líder como si falla `aplicar_ram()` en un Follower tras recibir un `SyncWal`, se trunca la entrada no comprometida todavía bajo el `Mutex` del evento (`set_len` + `sync_data`), manteniendo coherentes RAM, WAL local y Followers sin reescribir el archivo completo.
- **Crash safety y streaming $O(1)$ en `WalEvento`, `LoggerBatch` y `ProcesadorBatch`:**
  - `WalEvento` lee con `read_until(b'\n')` en streaming $O(1)$ de memoria al abrir (`escanear_ultimo_seq`) y al filtrar `leer_desde_seq`, tolera UTF-8 partido, espacios finales y líneas sin `\n`, y trunca físicamente colas corruptas al abrir.
  - `LoggerBatch` mantiene el `File` abierto (rotando por fecha/mes) y sanea colas truncadas antes de escribir; `ProcesadorBatch` tolera una última línea truncada por `kill -9` sin abortar el reporte y evita alocar claves repetidas por línea.
- **Continuidad estricta sin gaps:** tanto `WalEvento::aplicar_replicado` como `ReconstructorWal` exigen `registro.seq == ultimo_seq + 1`. Un Follower atrasado rechaza registros con salto (`SecuenciaInvalida`) y no cuenta como ACK válido de quórum hasta completar su catch-up.
- **Consulta de solo lectura y reconciliación dinámica de huérfanas (`SolicitudPagoJson::consulta` + `MotorConWal::huerfanas_activas` + `ResolutorHuerfanas`):** `ServidorMockPagos` soporta el campo opcional `solo_consulta` (`#[serde(default)]`) que consulta el caché de idempotencia sin cobrar ni cachear si la transacción no existía. Al promover un nuevo Líder, `nodo_backend` toma la instantánea real de reservas en vuelo (`MotorConWal::huerfanas_activas()`, incluyendo las recibidas por `SyncWal`) y ejecuta `ResolutorHuerfanas::resolver` automáticamente dentro de la barrera de promoción.

### Cluster, Replicación y Red (`src/cluster/`, `src/red/`, `src/bin/nodo_backend.rs`)

- **Quórum de mayoría con conexiones TCP persistentes y retorno inmediato (`ReplicadorCluster`):** cada Follower remoto cuenta con un único worker persistente alimentado por un `mpsc::sync_channel` acotado (`64`), que mantiene el socket TCP abierto (con timeout de inactividad de `60 s` en `ServidorControl`), descarta trabajos cuyo deadline ya venció, distingue rechazos de protocolo (`RespuestaControl::Error`, conservando el socket sano) de errores de transporte (reconectando una vez), evita clonar `RegistroWalEvento` al serializar y retorna `Ok(())` apenas alcanza $\lfloor N/2 \rfloor$ ACKs sin esperar a pares lentos o colgados.
- **Elección Chang-Roberts por frescura (`NodoControl`):** compara `(seq_ronda, id_nodo)` congelando `seq_ronda` al adoptar cada ronda (`adoptar_ronda`), evitando que un nodo atrasado desplace a uno al día o que un avance concurrente del WAL trabe la elección.
- **Barrera de promoción sin micro-ventana ni solapamiento (`promoviendo: Arc<AtomicUsize>`):** `NodoControl::publicar_cambios` notifica el cambio de líder *antes* de publicar `RolNodo::Lider` en `publicado`; el contador atómico (`fetch_add`/`fetch_sub`, blindado con `catch_unwind`) protege promociones consecutivas solapadas mientras corren `SincronizadorWal::sincronizar_con_pares` y `ResolutorHuerfanas`. En `SesionCliente::redireccion()`, primero se verifica `!estado.es_lider()` (para redirigir al nuevo líder si se perdió liderazgo) y luego `promoviendo > 0`.
- **Catch-up reactivo ante `SecuenciaInvalida` (`AplicadorWalNodo`):** si un microcorte provoca que un Follower pierda un `SyncWal` aislado y reciba un salto de secuencia, `AplicadorWalNodo` dispara `SincronizadorWal::sincronizar_con_lider` en segundo plano (protegido por `AtomicBool` + `catch_unwind`, evitando auto-sync si `id_lider == id_propio` y usando un aplicador sin disparador recursivo dentro de `SincronizadorWal`).
- **Lecturas en Followers (`SesionCliente`):** los Followers atienden localmente consultas de solo lectura (`ConsultarEstado`, `ListarEventos` y `SugerirAsientos`) sobre su réplica sincronizada (consistencia eventual), descargando al Líder sin riesgo de sobreventa porque toda escritura (`ReservarAsientos`, `ValidarIngreso`) y `ConsultarAnalytics` se redirigen al Líder.
- **Apagado ordenado (`SIGINT`/`SIGTERM`) y concurrencia acotada:**
  - `nodo_backend` escucha `SIGINT` (`Ctrl+C`) y `SIGTERM` mediante `tokio::signal` para detener `ServidorTcpAsync` limpiamente y drenar `NotificadorMailEnCola`.
  - `ServidorTcpAsync` aplica contrapresión real con `Semaphore(1024)` (`acquire_owned().await` antes de `accept()`, encolando excedentes en el backlog TCP sin descartar clientes), timeouts de lectura/escritura (`60 s`) y tolera errores transitorios en `accept()`.
  - `ServidorControl` acota conexiones concurrentes (`128`, blindadas con `catch_unwind`) con timeout de inactividad de `60 s`; `MotorMpsc` usa canales acotados `sync_channel(4096)` y fan-out paralelo en `listar_eventos`.
- **Hardening de mocks, clientes, constantes y CLI:**
  - `ServidorMockPagos` y `ServidorMockMail` aplican timeouts TCP (`30 s`), tope de bytes al leer, reutilizan el `File` de log, eliminan `try_clone()`, sacan `println!` del lock de caché, usan desalojo FIFO en el caché de idempotencia (`100 000` entradas) y responden error ante JSON inválido.
  - Constantes operacionales centralizadas en `src/constantes.rs`; `conexion_lineas::abrir` prueba todas las `SocketAddr` resueltas (fallback IPv6/IPv4); `ClienteCarga` usa un pool acotado (`MAX_HILOS_CLIENTE_CARGA = 128`) con compuerta `(Mutex, Condvar)` para despachar ráfagas de `10 000+` clientes sin agotar `RLIMIT_NPROC`, límites de FDs en macOS ni caer en deadlocks.
  - `ConfigRed` y `nodo_backend` aplican `ttl_reserva_segundos` al motor y respetan `--puerto` en modo cluster; `cliente_analytics --config` lee `[cluster]` sin asumir la existencia del nodo `#1`.
- **Optimizaciones de dominio y benchmarks:** `Evento::sugerir_asientos` opera en una sola pasada $O(N)$ sin alocaciones prematuras, `Evento::contar_por_estado` corre en $O(|\text{pedidos}|)$ manteniendo contador `vendidos`, `SesionCliente` mueve solicitudes sin clones innecesarios y `benchmark_protocolo` reutiliza buffers en Protobuf para una comparación justa contra NDJSON.

---

## 2. Limitación Conocida y Trabajo Futuro

1. **Consenso completo con `term` y `commit_index` (modelo Raft) para clusters de $N \ge 5$ nodos:**
   - *Situación actual:* ante fallo de quórum, el Líder revierte RAM y trunca su WAL local. En un cluster de 3 nodos (quórum = 1 ACK) esto garantiza coherencia total porque ningún Follower llegó a confirmar. En clusters de $N \ge 5$ nodos (quórum $\ge 2$ ACKs), si exactamente 1 Follower hubiera confirmado antes de perder mayoría, ese Follower conservaría esa línea no comprometida en su WAL local hasta una resincronización manual.
   - *Solución futura:* incorporar `term` / `ronda` persistente en cada registro WAL y separar *append* no commiteado de `commit_index`, agregando chequeo de prefijo (`prev_log_index`, `prev_log_term`) y truncado de sufijos divergentes al asumir un nuevo Líder (protocolo Raft).
