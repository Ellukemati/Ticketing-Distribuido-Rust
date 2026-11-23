//! Benchmark de analytics: cuánto frena las ventas contestar consultas de analytics.
//!
//! Mide las ventas de un evento (reservar y liberar) con 0, 1, 4 u 8 hilos consultando la
//! cartelera de ese mismo evento, para decidir si recorrer los asientos en cada consulta es
//! aceptable o hace falta una estructura más compleja. Reutiliza la medición de recursos, el
//! generador de azar y las barreras del benchmark de concurrencia, pero es independiente: no
//! cambia su formato de CSV ni sus resultados.

pub mod configuracion_analytics;
pub mod ejecucion_analytics;
pub mod registro_hilo;
pub mod resultado_analytics;
pub mod resumen_analytics;

pub use configuracion_analytics::ConfiguracionAnalytics;
pub use ejecucion_analytics::{ejecutar, medir};
pub use registro_hilo::RegistroHilo;
pub use resultado_analytics::ResultadoAnalytics;
pub use resumen_analytics::resumir;
