//! Configuración para la ejecución de benchmarks independientes.

use crate::constantes::{
    BENCHMARK_CONCURRENCIA_MONOHILO, BENCHMARK_FACTOR_WARMUP, BENCHMARK_WARMUP_MAXIMO,
    BENCHMARK_WARMUP_MINIMO,
};

/// Parámetros de ejecución para una sesión de benchmarking.
#[derive(Debug, Clone)]
pub struct ConfiguracionBenchmark {
    /// Nombre descriptivo del escenario evaluado.
    pub nombre_caso: String,
    /// Cantidad de iteraciones medidas formalmente.
    pub iteraciones: usize,
    /// Cantidad de iteraciones de calentamiento previas para estabilizar la JVM/CPU/Caché.
    pub warmup_iteraciones: usize,
    /// Cantidad de hilos concurrentes que ejecutarán la carga.
    pub concurrencia_hilos: usize,
}

impl ConfiguracionBenchmark {
    /// Crea una nueva configuración de benchmark con valores personalizados.
    pub fn nuevo(
        nombre_caso: impl Into<String>,
        iteraciones: usize,
        warmup_iteraciones: usize,
        concurrencia_hilos: usize,
    ) -> Self {
        Self {
            nombre_caso: nombre_caso.into(),
            iteraciones,
            warmup_iteraciones,
            concurrencia_hilos,
        }
    }

    /// Crea una configuración estándar mono-hilo para pruebas secuenciales.
    pub fn estandar(nombre_caso: impl Into<String>, iteraciones: usize) -> Self {
        let warmup = (iteraciones / BENCHMARK_FACTOR_WARMUP)
            .clamp(BENCHMARK_WARMUP_MINIMO, BENCHMARK_WARMUP_MAXIMO);
        Self::nuevo(
            nombre_caso,
            iteraciones,
            warmup,
            BENCHMARK_CONCURRENCIA_MONOHILO,
        )
    }
}
