//! Métricas resultantes tras la ejecución de un benchmark.

use crate::constantes::{BYTES_POR_MEGABYTE, PERCENTIL_50, PERCENTIL_95, PERCENTIL_99};
use std::time::Duration;

/// Almacena y computa las métricas estadísticas obtenidas en una corrida.
#[derive(Debug, Clone)]
pub struct ResultadoBenchmark {
    /// Nombre de la prueba realizada.
    pub nombre: String,
    /// Cantidad de operaciones medidas.
    pub iteraciones: usize,
    /// Tiempo total transcurrido.
    pub tiempo_total: Duration,
    /// Tasa de procesamiento (operaciones por segundo).
    pub throughput_ops_sec: f64,
    /// Latencia promedio en microsegundos.
    pub latencia_promedio_us: f64,
    /// Latencia mínima registrada en microsegundos.
    pub latencia_min_us: u64,
    /// Latencia máxima registrada en microsegundos.
    pub latencia_max_us: u64,
    /// Percentil 50 (mediana) en microsegundos.
    pub latencia_p50_us: u64,
    /// Percentil 95 en microsegundos.
    pub latencia_p95_us: u64,
    /// Percentil 99 en microsegundos.
    pub latencia_p99_us: u64,
    /// Volumen total de bytes procesados o transmitidos.
    pub bytes_totales: usize,
    /// Tasa de transferencia en Megabytes por segundo.
    pub throughput_mb_sec: f64,
}

impl ResultadoBenchmark {
    /// Construye las métricas a partir de un vector de latencias individuales y bytes acumulados.
    pub fn calcular(
        nombre: impl Into<String>,
        mut latencias: Vec<Duration>,
        tiempo_total: Duration,
        bytes_totales: usize,
    ) -> Self {
        let n = latencias.len();
        if n == 0 {
            return Self {
                nombre: nombre.into(),
                iteraciones: 0,
                tiempo_total,
                throughput_ops_sec: 0.0,
                latencia_promedio_us: 0.0,
                latencia_min_us: 0,
                latencia_max_us: 0,
                latencia_p50_us: 0,
                latencia_p95_us: 0,
                latencia_p99_us: 0,
                bytes_totales: 0,
                throughput_mb_sec: 0.0,
            };
        }

        latencias.sort();

        let suma_us: u128 = latencias.iter().map(|d| d.as_micros()).sum();
        let latencia_promedio_us = (suma_us as f64) / (n as f64);

        let latencia_min_us = latencias.first().map(|d| d.as_micros() as u64).unwrap_or(0);
        let latencia_max_us = latencias.last().map(|d| d.as_micros() as u64).unwrap_or(0);

        let p50_idx = ((n as f64) * PERCENTIL_50).min((n - 1) as f64) as usize;
        let p95_idx = ((n as f64) * PERCENTIL_95).min((n - 1) as f64) as usize;
        let p99_idx = ((n as f64) * PERCENTIL_99).min((n - 1) as f64) as usize;

        let latencia_p50_us = latencias[p50_idx].as_micros() as u64;
        let latencia_p95_us = latencias[p95_idx].as_micros() as u64;
        let latencia_p99_us = latencias[p99_idx].as_micros() as u64;

        let total_secs = tiempo_total.as_secs_f64();
        let throughput_ops_sec = if total_secs > 0.0 {
            (n as f64) / total_secs
        } else {
            0.0
        };

        let throughput_mb_sec = if total_secs > 0.0 {
            (bytes_totales as f64) / (BYTES_POR_MEGABYTE * total_secs)
        } else {
            0.0
        };

        Self {
            nombre: nombre.into(),
            iteraciones: n,
            tiempo_total,
            throughput_ops_sec,
            latencia_promedio_us,
            latencia_min_us,
            latencia_max_us,
            latencia_p50_us,
            latencia_p95_us,
            latencia_p99_us,
            bytes_totales,
            throughput_mb_sec,
        }
    }

    /// Retorna una representación tabular formateada en Markdown para reportes de laboratorio.
    pub fn a_fila_markdown(&self) -> String {
        format!(
            "| {} | {} | {:.2} ops/s | {:.2} µs | {} µs | {} µs | {:.2} MB/s |",
            self.nombre,
            self.iteraciones,
            self.throughput_ops_sec,
            self.latencia_promedio_us,
            self.latencia_p95_us,
            self.latencia_p99_us,
            self.throughput_mb_sec
        )
    }

    /// Retorna los valores estadísticos formateados como una fila CSV con datos puros.
    pub fn a_fila_csv(&self) -> String {
        format!(
            "{},{},{:.2},{:.2},{},{},{},{},{},{},{:.2}",
            self.nombre,
            self.iteraciones,
            self.throughput_ops_sec,
            self.latencia_promedio_us,
            self.latencia_min_us,
            self.latencia_p50_us,
            self.latencia_p95_us,
            self.latencia_p99_us,
            self.latencia_max_us,
            self.bytes_totales,
            self.throughput_mb_sec
        )
    }
}
