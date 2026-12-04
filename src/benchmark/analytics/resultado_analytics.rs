//! Resultado de una corrida del benchmark de analytics, en una línea de CSV.

use super::configuracion_analytics::ConfiguracionAnalytics;
use super::registro_hilo::RegistroHilo;
use crate::benchmark::concurrencia::ConsumoVentana;
use crate::constantes::{PERCENTIL_50, PERCENTIL_99};
use std::time::Duration;

/// Métricas de una corrida válida: cuánto se vendió y cuánto se consultó en la ventana.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultadoAnalytics {
    /// Qué se midió.
    pub config: ConfiguracionAnalytics,
    /// Duración real de la ventana, en segundos.
    pub duracion_s: f64,
    /// Operaciones de venta (reservar y liberar) por segundo.
    pub ventas_ops_s: f64,
    /// Latencia mediana de una operación de venta, en nanosegundos.
    pub ventas_p50_ns: u64,
    /// Latencia p99 de una operación de venta, en nanosegundos.
    pub ventas_p99_ns: u64,
    /// Consultas de analytics por segundo, entre todos los lectores.
    pub consultas_s: f64,
    /// Latencia mediana de una consulta, en nanosegundos (0 sin lectores).
    pub consulta_p50_ns: u64,
    /// Latencia p99 de una consulta, en nanosegundos (0 sin lectores).
    pub consulta_p99_ns: u64,
    /// CPU consumida por todos los hilos durante la ventana, en milisegundos.
    pub cpu_ventana_ms: Option<f64>,
    /// Pico de memoria residente durante la ventana, en KiB.
    pub rss_pico_ventana_kb: Option<u64>,
}

impl ResultadoAnalytics {
    /// Resume los registros de los vendedores y de los lectores.
    pub fn construir(
        config: &ConfiguracionAnalytics,
        duracion: Duration,
        vendedores: &[RegistroHilo],
        lectores: &[RegistroHilo],
        consumo: &ConsumoVentana,
    ) -> Self {
        let duracion_s = duracion.as_secs_f64();
        let por_segundo = |registros: &[RegistroHilo]| -> f64 {
            let total: usize = registros.iter().map(|r| r.operaciones).sum();
            if duracion_s > 0.0 {
                total as f64 / duracion_s
            } else {
                0.0
            }
        };
        let (ventas_p50_ns, ventas_p99_ns) = percentiles(vendedores);
        let (consulta_p50_ns, consulta_p99_ns) = percentiles(lectores);
        Self {
            config: *config,
            duracion_s,
            ventas_ops_s: por_segundo(vendedores),
            ventas_p50_ns,
            ventas_p99_ns,
            consultas_s: por_segundo(lectores),
            consulta_p50_ns,
            consulta_p99_ns,
            cpu_ventana_ms: consumo.cpu_ms,
            rss_pico_ventana_kb: consumo.rss_pico_kb,
        }
    }

    /// Nombres de las columnas de [`ResultadoAnalytics::a_csv`].
    pub fn encabezado_csv() -> &'static str {
        "variante,cache_ms,asientos,vendidas_previas,hilos,lectores,pausa_lector_us,duracion_s,\
         ventas_ops_s,ventas_p50_ns,ventas_p99_ns,consultas_s,consulta_p50_ns,consulta_p99_ns,\
         cpu_ventana_ms,rss_pico_ventana_kb"
    }

    /// Una línea de CSV, sin saltos de línea, con las columnas de `encabezado_csv`.
    pub fn a_csv(&self) -> String {
        format!(
            "{},{},{},{},{},{},{},{:.6},{:.2},{},{},{:.2},{},{},{},{}",
            self.config.variante.nombre(),
            self.config.cache_ms,
            self.config.capacidad(),
            self.config.vendidas_previas,
            self.config.hilos,
            self.config.lectores,
            self.config.pausa_lector_us,
            self.duracion_s,
            self.ventas_ops_s,
            self.ventas_p50_ns,
            self.ventas_p99_ns,
            self.consultas_s,
            self.consulta_p50_ns,
            self.consulta_p99_ns,
            self.cpu_ventana_ms
                .map(|ms| format!("{ms:.3}"))
                .unwrap_or_default(),
            self.rss_pico_ventana_kb
                .map(|kb| kb.to_string())
                .unwrap_or_default(),
        )
    }
}

/// Percentiles 50 y 99 de las latencias de todos los registros juntos; ceros si no hay ninguna.
fn percentiles(registros: &[RegistroHilo]) -> (u64, u64) {
    let mut latencias: Vec<u64> = registros
        .iter()
        .flat_map(|r| r.latencias_ns.iter().copied())
        .collect();
    latencias.sort_unstable();
    let en = |p: f64| -> u64 {
        let indice = (latencias.len() as f64 * p) as usize;
        latencias
            .get(indice.min(latencias.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0)
    };
    (en(PERCENTIL_50), en(PERCENTIL_99))
}
