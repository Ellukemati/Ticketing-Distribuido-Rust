//! Constantes y valores por defecto del sistema.
//!
//! Este archivo centraliza todos los valores fijos, configuraciones por omisión,
//! puertos de red y factores matemáticos para evitar el uso de números mágicos.

// ============================================================================
// Puertos y Red
// ============================================================================

/// Puerto TCP por defecto en el que escucha el servicio Mock de Pagos.
pub const PUERTO_MOCK_PAGOS_DEFAULT: u16 = 9001;

/// Puerto TCP por defecto en el que escucha el servicio Mock de Notificaciones por Mail.
pub const PUERTO_MOCK_MAIL_DEFAULT: u16 = 9002;

/// Dirección de host local estándar para escucha de sockets TCP.
pub const HOST_LOCAL_ESCUCHA: &str = "0.0.0.0";

/// Dirección de host loopback para pruebas de cliente.
pub const HOST_LOCAL_LOOPBACK: &str = "127.0.0.1";

/// Longitud en bytes del encabezado de tamaño (length-prefix) en tramas binarias.
pub const TAMANIO_HEADER_LONGITUD_BYTES: usize = 4;

/// Puerto TCP por defecto en el que el nodo backend atiende a clientes externos.
pub const PUERTO_NODO_BACKEND_DEFAULT: u16 = 8080;

/// Duración predeterminada, en segundos, de una reserva temporal antes de vencer.
pub const TTL_RESERVA_SEGUNDOS_DEFAULT: u64 = 120;

/// Tiempo de vida por omisión, en milisegundos, de la foto cacheada de analytics y cartelera.
///
/// Las consultas dentro de esta ventana leen la última foto sin tocar el motor de reservas;
/// al vencer, un único lector refresca la foto mientras los demás leen la anterior sin esperar.
/// Con `0` la caché se desactiva y cada consulta lee directo del motor.
pub const CACHE_ANALYTICS_MS_DEFAULT: u64 = 250;

/// Tiempo máximo, en milisegundos, que se espera cada paso de un cobro (conectar, enviar y
/// recibir la respuesta) antes de darlo por incierto.
///
/// Tiene que ser bastante menor que el TTL de la reserva (`TTL_RESERVA_MS_DEFAULT`): el TTL
/// cubre la compra entera, y el cobro es una parte de ella.
pub const TIMEOUT_COBRO_MS_DEFAULT: u64 = 25_000;

/// Tiempo máximo, en milisegundos, que se espera cada paso de un envío de mail (conectar,
/// enviar y recibir la respuesta) antes de darlo por fallido.
///
/// Es menor que el del cobro porque el mail no está en el camino crítico de la compra: lo
/// envían los hilos de la cola de mails, no el worker que atiende al cliente.
pub const TIMEOUT_MAIL_MS_DEFAULT: u64 = 5_000;

/// Precio provisorio de un asiento. El enunciado no define precios: el monto de una compra
/// es este valor por la cantidad de asientos, hasta que el equipo decida otra cosa.
pub const PRECIO_ASIENTO_DEFAULT: u64 = 1000;

/// Tamaño máximo, en bytes, de una línea NDJSON recibida por el nodo backend.
pub const MAX_BYTES_LINEA_SOLICITUD: usize = 64 * 1024;

/// Límite de conexiones TCP simultáneas atendidas por el servidor de clientes.
pub const MAX_CONEXIONES_CLIENTES: usize = 1_024;

/// Timeout máximo, en segundos, por lectura o escritura en una conexión de cliente.
pub const TIMEOUT_IO_CLIENTE_SEGUNDOS: u64 = 60;

/// Pausa breve, en milisegundos, tras un error transitorio en `accept` (`EMFILE`, `ECONNRESET`).
pub const PAUSA_ERROR_ACCEPT_MS: u64 = 50;

/// Capacidad máxima de la cola acotada de comandos por hilo dueño en `MotorMpsc`.
pub const CAPACIDAD_BUZON_EVENTO: usize = 4_096;

/// Cantidad máxima de hilos simultáneos que crea `ClienteCarga` para despachar ráfagas grandes.
pub const MAX_HILOS_CLIENTE_CARGA: usize = 256;

// ============================================================================
// Cluster: plano de control
// ============================================================================

/// Tiempo máximo, en milisegundos, para conectar con el puerto de control de otro nodo.
///
/// Si se supera, el nodo se considera caído y el mensaje del anillo pasa al siguiente.
pub const TIMEOUT_CONEXION_CONTROL_MS: u64 = 500;

/// Tiempo máximo, en milisegundos, que se espera el `Ack` de un mensaje del anillo.
pub const TIMEOUT_RESPUESTA_CONTROL_MS: u64 = 1_000;

/// Tiempo máximo, en milisegundos, que puede durar una elección sin que llegue el
/// anuncio `Coordinador`. Al vencer, el nodo inicia una elección en una ronda nueva.
pub const TIMEOUT_ELECCION_MS: u64 = 5_000;

/// Período, en milisegundos, entre dos heartbeats al sucesor del anillo.
pub const INTERVALO_HEARTBEAT_MS: u64 = 1_000;

/// Tiempo máximo, en milisegundos, sin `Ack` de heartbeat del sucesor antes de
/// considerarlo caído. Es varias veces el intervalo para tolerar un heartbeat perdido.
pub const TIMEOUT_HEARTBEAT_MS: u64 = 3_000;

// ============================================================================
// Rutas de Archivos y Logs por Defecto
// ============================================================================

/// Ruta predeterminada del archivo INI de configuración del sistema.
pub const RUTA_CONFIGURACION_DEFAULT: &str = "config.ini";

/// Ruta predeterminada del log de transacciones para el proceso batch mensual de pagos.
pub const RUTA_LOG_PAGOS_DEFAULT: &str = "logs/pagos_mes.jsonl";

/// Ruta predeterminada del log de despachos de tickets digitales por correo.
pub const RUTA_LOG_MAILS_DEFAULT: &str = "logs/mails_enviados.log";

/// Directorio predeterminado para los archivos WAL y logs batch de persistencia.
pub const DIR_DATOS_DEFAULT: &str = "data";

/// Timeout máximo (en milisegundos) que espera el Líder por el quórum de ACKs de replicación.
pub const TIMEOUT_REPLICACION_MS_DEFAULT: u64 = 500;

/// Cantidad máxima de registros WAL enviados en un único lote de respuesta `RegistrosSync`.
pub const MAX_REGISTROS_SYNC_LOTE: usize = 64;

/// Presupuesto máximo, en bytes serializados, de un lote `RegistrosSync` (por debajo de `64 KiB`).
pub const PRESUPUESTO_BYTES_SYNC: usize = 48 * 1024;

/// Capacidad máxima de la cola acotada de replicación por par en `ReplicadorCluster`.
pub const CAPACIDAD_COLA_REPLICACION_PAR: usize = 256;

/// Factor de replicación por evento por defecto en sharding (R = 3, efectivo = min(R, N)).
pub const FACTOR_REPLICACION_DEFAULT: usize = 3;

/// Timeout máximo (en milisegundos) por par al recolectar resúmenes en scatter-gather (`PedirResumen`).
pub const TIMEOUT_SCATTER_GATHER_MS: u64 = 500;

/// Máximo de conexiones TCP simultáneas aceptadas en el puerto de control del cluster.
pub const MAX_CONEXIONES_CONTROL: usize = 128;

/// Timeout de inactividad, en segundos, para conexiones persistentes en el puerto de control.
pub const TIMEOUT_INACTIVIDAD_CONTROL_SEGUNDOS: u64 = 60;

/// Límite de lotes solicitados en una sesión de catch-up para evitar bucles infinitos.
pub const MAX_RONDAS_SYNC_INICIAL: usize = 512;

/// Prefijo de los archivos de Sharded WAL por evento (`wal_evento_{id}.jsonl`).
pub const PREFIJO_WAL_EVENTO: &str = "wal_evento_";

/// Prefijo de los archivos de ventas concretadas para el batch diario (`ventas_YYYY_MM_DD.jsonl`).
pub const PREFIJO_LOG_VENTAS: &str = "ventas_";

/// Prefijo de los archivos de pagos para el batch mensual (`pagos_YYYY_MM.jsonl`).
pub const PREFIJO_LOG_PAGOS: &str = "pagos_";

/// Ruta de salida para los datos crudos del benchmark de protocolos en formato CSV.
pub const RUTA_DATOS_BENCHMARK_PROTOCOLOS_CSV: &str =
    "docs/experimentos/01_protocolos/datos_crudos.csv";

// ============================================================================
// Simulación y Casos de Prueba Deterministas del Mock de Pagos
// ============================================================================

/// Latencia de red artificial simulada por omisión en el servicio de pagos (en milisegundos).
pub const LATENCIA_MS_PAGOS_DEFAULT: u64 = 30;

/// Timeout de lectura/escritura por conexión de cliente en los servidores mock (en segundos).
pub const TIMEOUT_CONEXION_MOCK_SEGUNDOS: u64 = 30;

/// Tope máximo de entradas en el caché de idempotencia de `ServidorMockPagos`.
pub const MAX_ENTRADAS_CACHE_IDEMPOTENCIA: usize = 100_000;

// ============================================================================
// Simulación del Mock de Mail
// ============================================================================

/// Latencia artificial simulada por omisión en el servicio de mail (en milisegundos).
///
/// Es cero para que, sin flags, el mock responda de inmediato.
pub const LATENCIA_MS_MAIL_DEFAULT: u64 = 0;

// ============================================================================
// Cola de Mails
// ============================================================================

/// Cantidad máxima de mails que esperan en la cola antes de descartar los nuevos.
pub const COLA_MAIL_CAPACIDAD_DEFAULT: usize = 1500;

/// Hilos que envían los mails de la cola.
pub const COLA_MAIL_HILOS_DEFAULT: usize = 4;

/// Intentos de envío por mail antes de darlo por no entregado.
pub const COLA_MAIL_INTENTOS_DEFAULT: u32 = 5;

/// Espera, en milisegundos, antes del primer reintento; se duplica en cada reintento.
pub const COLA_MAIL_ESPERA_INICIAL_MS_DEFAULT: u64 = 200;

/// Ruta predeterminada del log de mails que no se pudieron entregar.
pub const RUTA_LOG_MAILS_FALLIDOS_DEFAULT: &str = "logs/mails_fallidos.jsonl";

/// Prefijo del log de mails no entregados de cada nodo (`{prefijo}{id_nodo}.jsonl`).
///
/// Cada nodo usa su propio archivo, como el WAL usa su propio directorio, para que varios
/// nodos en la misma máquina no escriban en el mismo log.
pub const PREFIJO_LOG_MAILS_FALLIDOS_NODO: &str = "logs/mails_fallidos_nodo_";

// ============================================================================
// Parámetros Estadísticos y de Benchmarking
// ============================================================================

/// Factor divisor para calcular iteraciones de calentamiento respecto al total (10%).
pub const BENCHMARK_FACTOR_WARMUP: usize = 10;

/// Cantidad mínima de iteraciones de calentamiento en una prueba.
pub const BENCHMARK_WARMUP_MINIMO: usize = 10;

/// Cantidad máxima de iteraciones de calentamiento en una prueba.
pub const BENCHMARK_WARMUP_MAXIMO: usize = 1000;

/// Concurrencia predeterminada de hilos para pruebas secuenciales.
pub const BENCHMARK_CONCURRENCIA_MONOHILO: usize = 1;

/// Percentil 50 (mediana) para cálculo estadístico de latencias.
pub const PERCENTIL_50: f64 = 0.50;

/// Percentil 95 para cálculo estadístico de colas de latencia.
pub const PERCENTIL_95: f64 = 0.95;

/// Percentil 99 para cálculo estadístico de casos extremos de latencia.
pub const PERCENTIL_99: f64 = 0.99;

/// Factor de conversión de bytes a Megabytes (1024 * 1024).
pub const BYTES_POR_MEGABYTE: f64 = 1024.0 * 1024.0;

/// Cantidad de iteraciones por omisión para pruebas de serialización en memoria.
pub const ITERACIONES_BENCHMARK_MEMORIA_DEFAULT: usize = 50_000;

/// Cantidad de iteraciones por omisión para pruebas de roundtrip TCP en red local.
pub const ITERACIONES_BENCHMARK_TCP_DEFAULT: usize = 5_000;

/// Ancho de línea para separadores en la consola.
pub const ANCHO_SEPARADOR_CONSOLA: usize = 95;

// ============================================================================
// Datos del Dominio y Mock de Referencia
// ============================================================================

/// Identificador numérico del evento inicial precargado en el mock.
pub const EVENTO_DEFAULT_ID: u32 = 1;

/// Nombre del evento inicial precargado en el mock.
pub const EVENTO_DEFAULT_NOMBRE: &str = "Final de Sudamericana - Boca Juniors vs Atlético Mineiro";

/// Cantidad de filas por defecto en el estadio del mock de referencia.
pub const EVENTO_DEFAULT_FILAS: u32 = 10;

/// Cantidad de asientos por fila en el estadio del mock de referencia.
pub const EVENTO_DEFAULT_ASIENTOS_POR_FILA: u32 = 20;

/// Tiempo de vida por omisión de una reserva sin confirmar (en milisegundos).
///
/// Equivale a `ttl_reserva_segundos = 120` de `config.ini`.
pub const TTL_RESERVA_MS_DEFAULT: u64 = 120_000;

// ============================================================================
// Benchmark de Concurrencia
// ============================================================================

/// Cantidad de eventos del escenario "eventos repartidos" (E2).
pub const BENCH_EVENTOS_REPARTIDOS: u32 = 50;

/// Llamadas al trait que, como máximo, hace un ciclo de carga (sugerir, reservar,
/// confirmar o liberar, y validar).
pub const BENCH_LLAMADAS_POR_CICLO: usize = 4;

/// Porcentaje de las reservas aceptadas que se confirma; el resto se libera.
pub const BENCH_PORCENTAJE_CONFIRMAR: u64 = 10;

/// Máximo de asientos de una sugerencia o de una reserva (se elige entre 1 y este valor).
pub const BENCH_MAX_ASIENTOS_POR_PEDIDO: u64 = 4;

/// Cuántas veces supera la capacidad de un evento a los asientos que se prevé vender.
pub const BENCH_MARGEN_CAPACIDAD: usize = 4;

/// Capacidad mínima de un evento del benchmark.
pub const BENCH_CAPACIDAD_MINIMA: usize = 200;

/// Cantidad mínima de tickets vendidos de antemano para validar en molinete.
pub const BENCH_PREVENTA_MINIMA: usize = 100;

/// La preventa es 1/N de las llamadas (con el mínimo de `BENCH_PREVENTA_MINIMA`).
pub const BENCH_PREVENTA_DIVISOR: usize = 10;

/// Instante (ms) que reciben todas las operaciones del benchmark: nada vence.
pub const BENCH_AHORA: u64 = 0;

/// Molinete con el que se valida en el benchmark.
pub const BENCH_MOLINETE: u32 = 1;

/// Porcentaje máximo de sugerencias sin disponibilidad antes de invalidar la corrida.
pub const BENCH_MAX_AGOTAMIENTO_PORCENTAJE: usize = 1;

/// Bits del contador de pedidos de cada hilo; los bits altos identifican al hilo.
pub const BENCH_BITS_CONTADOR_PEDIDO: u32 = 40;

/// El calentamiento usa 1/N de las llamadas (con el mínimo de `BENCH_CALENTAMIENTO_MINIMO`).
pub const BENCH_CALENTAMIENTO_DIVISOR: usize = 10;

/// Cantidad mínima de llamadas del calentamiento.
pub const BENCH_CALENTAMIENTO_MINIMO: usize = 100;

/// Máximo de llamadas que acepta una corrida, para no reservar memoria sin sentido.
pub const BENCH_MAX_LLAMADAS: usize = 50_000_000;

/// Semilla por omisión de una corrida.
pub const BENCH_SEMILLA_DEFAULT: u64 = 1;

/// Máximo de fallas que se detallan en el mensaje de invariantes rotos.
pub const BENCH_MAX_FALLAS_DETALLADAS: usize = 10;

// ============================================================================
// Benchmark de Analytics
// ============================================================================

/// Asientos por fila de los eventos del benchmark de analytics.
pub const ANALYTICS_ASIENTOS_POR_FILA: u32 = 20;

/// Identificador del único evento del benchmark de analytics.
pub const ANALYTICS_EVENTO_ID: u32 = 1;

/// Cantidad de ventas confirmadas de un asiento precargadas en el escenario de estadio avanzado.
pub const ANALYTICS_VENDIDAS_PREVIAS_DEFAULT: u32 = 40_000;

/// Cantidad máxima de latencias que guarda cada hilo (las demás solo se cuentan).
///
/// Un lector sin pausa puede hacer millones de consultas por segundo: guardar todas las
/// latencias gastaría memoria y falsearía la medición de memoria.
pub const ANALYTICS_MAX_MUESTRAS_POR_HILO: usize = 1_000_000;

/// Hilos que venden en cada corrida del benchmark de analytics, si no se indica otra cosa.
pub const ANALYTICS_HILOS_DEFAULT: usize = 4;

/// Duración de la ventana medida de cada corrida, en milisegundos, si no se indica otra.
pub const ANALYTICS_DURACION_MS_DEFAULT: u64 = 1_000;

/// Repeticiones de cada combinación, si no se indica otra cantidad.
pub const ANALYTICS_REPETICIONES_DEFAULT: usize = 5;

// ============================================================================
// Traza de peticiones
// ============================================================================

/// Líneas que puede tener esperando la traza de peticiones antes de empezar a descartar.
///
/// La cola es acotada a propósito: si el terminal no da abasto, se descartan líneas (y se
/// cuentan) en vez de hacer esperar a quien atiende las peticiones.
pub const TRAZA_CAPACIDAD_COLA: usize = 10_000;

/// Cuánto espera el hilo escritor de la traza, sin que llegue ninguna petición nueva, antes de dar
/// por terminada una tanda y mostrarla, en milisegundos.
///
/// Una petición aislada sale después de esta espera; una ráfaga, en la que las peticiones llegan
/// pegadas, se sigue juntando mientras no haya una pausa.
pub const TRAZA_INACTIVIDAD_PLEGADO_MS: u64 = 10;

/// Tiempo máximo que una tanda puede seguir juntando peticiones, aunque no paren de llegar, en
/// milisegundos. Acota cuánto se demora en mostrarse la primera línea de una ráfaga larga.
pub const TRAZA_TOPE_TANDA_MS: u64 = 100;

/// Una tanda de hasta esta cantidad de peticiones se muestra entera; con más, se pliega.
pub const TRAZA_UMBRAL_PLEGADO: usize = 8;

/// Máximo de peticiones que junta el hilo escritor en una tanda antes de mostrarla.
pub const TRAZA_MAX_TANDA: usize = 10_000;
