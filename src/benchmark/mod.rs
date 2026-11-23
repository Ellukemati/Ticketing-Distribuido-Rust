//! Módulo de benchmarking versátil y desacoplado para evaluación formal de rendimiento.

pub mod analytics;
pub mod concurrencia;
pub mod configuracion_benchmark;
pub mod reporte_comparativo;
pub mod resultado_benchmark;
pub mod resumen;
pub mod runner_benchmark;

pub use configuracion_benchmark::ConfiguracionBenchmark;
pub use reporte_comparativo::ReporteComparativo;
pub use resultado_benchmark::ResultadoBenchmark;
pub use runner_benchmark::RunnerBenchmark;
