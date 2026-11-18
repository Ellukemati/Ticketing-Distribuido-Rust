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

/// Puerto TCP por defecto reservado para la comunicación interna entre nodos.
pub const PUERTO_CLUSTER_DEFAULT: u16 = 8081;

/// Cantidad predeterminada de workers para el servidor bloqueante con ThreadPool.
pub const CAPACIDAD_THREAD_POOL_DEFAULT: usize = 16;

/// Duración predeterminada, en segundos, de una reserva temporal antes de vencer.
pub const TTL_RESERVA_SEGUNDOS_DEFAULT: u64 = 120;

/// Tamaño máximo, en bytes, de una línea NDJSON recibida por el nodo backend.
pub const MAX_BYTES_LINEA_SOLICITUD: usize = 64 * 1024;

// ============================================================================
// Rutas de Archivos y Logs por Defecto
// ============================================================================

/// Ruta predeterminada del archivo INI de configuración del sistema.
pub const RUTA_CONFIGURACION_DEFAULT: &str = "config.ini";

/// Ruta predeterminada del log de transacciones para el proceso batch mensual de pagos.
pub const RUTA_LOG_PAGOS_DEFAULT: &str = "logs/pagos_mes.jsonl";

/// Ruta predeterminada del log de despachos de tickets digitales por correo.
pub const RUTA_LOG_MAILS_DEFAULT: &str = "logs/mails_enviados.log";

/// Ruta de salida para los datos crudos del benchmark de protocolos en formato CSV.
pub const RUTA_DATOS_BENCHMARK_PROTOCOLOS_CSV: &str =
    "docs/experimentos/01_protocolos/datos_crudos.csv";

// ============================================================================
// Simulación y Casos de Prueba Deterministas del Mock de Pagos
// ============================================================================

/// Latencia de red artificial simulada por omisión en el servicio de pagos (en milisegundos).
pub const LATENCIA_MS_PAGOS_DEFAULT: u64 = 30;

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
pub const EVENTO_DEFAULT_NOMBRE: &str = "Final de Campeonato - BestEffort Arena";

/// Cantidad de filas por defecto en el estadio del mock de referencia.
pub const EVENTO_DEFAULT_FILAS: u32 = 10;

/// Cantidad de asientos por fila en el estadio del mock de referencia.
pub const EVENTO_DEFAULT_ASIENTOS_POR_FILA: u32 = 20;
