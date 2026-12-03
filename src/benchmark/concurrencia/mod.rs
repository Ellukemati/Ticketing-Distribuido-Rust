//! Benchmark de concurrencia: compara `MotorMutex`, `MotorMpsc` y `MotorDesacoplado` contra una referencia.
//!
//! Una corrida es un proceso (`benchmark_concurrencia`) que mide una combinación de
//! variante, escenario, hilos y llamadas, verifica las invariantes de consistencia y emite
//! una línea de CSV, con la CPU, los cambios de contexto y la memoria de la ventana medida.
//! El script `scripts/correr_benchmark_concurrencia.sh` repite las corridas, agrega lo que mide
//! `/usr/bin/time -v` del proceso completo y arma el resumen con `resumir_benchmark`.

pub mod azar;
pub mod barreras;
pub mod configuracion_corrida;
pub mod confirmacion;
pub mod consumo_hilo;
pub mod consumo_ventana;
pub mod ejecucion;
pub mod error_benchmark;
pub mod escenario;
pub mod informe_corrida;
pub mod muestra_recursos;
pub mod plan_de_carga;
pub mod resultado_hilo;
pub mod servicio;
pub mod servicio_motor;
pub mod servicio_referencia;
pub mod variante;
pub mod verificacion;

pub use azar::Azar;
pub use barreras::Barreras;
pub use configuracion_corrida::ConfiguracionCorrida;
pub use confirmacion::Confirmacion;
pub use consumo_hilo::ConsumoHilo;
pub use consumo_ventana::ConsumoVentana;
pub use ejecucion::{ejecutar_con_motor, ejecutar_referencia};
pub use error_benchmark::ErrorBenchmark;
pub use escenario::Escenario;
pub use informe_corrida::InformeCorrida;
pub use muestra_recursos::MuestraRecursos;
pub use plan_de_carga::PlanDeCarga;
pub use resultado_hilo::ResultadoHilo;
pub use servicio::Servicio;
pub use servicio_motor::ServicioMotor;
pub use servicio_referencia::ServicioReferencia;
pub use variante::Variante;
pub use verificacion::{verificar, verificar_que_no_se_agoto};
