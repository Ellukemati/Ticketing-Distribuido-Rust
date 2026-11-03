//! Resultado de una corrida, en una línea de CSV.

use super::configuracion_corrida::ConfiguracionCorrida;
use super::consumo_ventana::ConsumoVentana;
use super::resultado_hilo::ResultadoHilo;
use crate::constantes::{PERCENTIL_50, PERCENTIL_95, PERCENTIL_99};
use std::time::Duration;

/// Métricas de una corrida válida.
///
/// Las latencias van en nanosegundos: `ResultadoBenchmark` las trunca a microsegundos
/// enteros, y estas operaciones duran menos que eso. Medir cada llamada con `Instant`
/// agrega unas decenas de nanosegundos, iguales para todas las variantes.
#[derive(Debug, Clone, PartialEq)]
pub struct InformeCorrida {
    /// Motor medido.
    pub variante: &'static str,
    /// Escenario de carga.
    pub escenario: &'static str,
    /// Hilos de carga.
    pub hilos: usize,
    /// Llamadas pedidas.
    pub llamadas_objetivo: usize,
    /// Semilla de la corrida.
    pub semilla: u64,
    /// Llamadas realizadas (un ciclo no se corta, así que puede pasarse unas pocas).
    pub llamadas: usize,
    /// Duración de la ventana medida, en segundos.
    pub duracion_s: f64,
    /// Llamadas por segundo.
    pub throughput_ops_s: f64,
    /// Latencia promedio por llamada, en nanosegundos.
    pub lat_promedio_ns: f64,
    /// Latencia mediana (p50), en nanosegundos.
    pub lat_p50_ns: u64,
    /// Latencia p95, en nanosegundos.
    pub lat_p95_ns: u64,
    /// Latencia p99, en nanosegundos.
    pub lat_p99_ns: u64,
    /// Latencia máxima, en nanosegundos.
    pub lat_max_ns: u64,
    /// Reservas aceptadas.
    pub reservas_ok: usize,
    /// Reservas perdidas por conflicto con otro pedido.
    pub conflictos: usize,
    /// Sugerencias sin disponibilidad (en una corrida válida, casi cero).
    pub sin_disponibilidad: usize,
    /// Reservas liberadas.
    pub liberaciones: usize,
    /// Pedidos confirmados durante la medición.
    pub confirmaciones: usize,
    /// Tickets entregados en total: la preventa más los de las confirmaciones.
    pub tickets: usize,
    /// Tickets que entraron al validarlos.
    pub ingresos_ok: usize,
    /// CPU consumida por todos los hilos durante la ventana, en milisegundos.
    pub cpu_ventana_ms: Option<f64>,
    /// Cambios de contexto voluntarios durante la ventana.
    pub ctx_voluntarios_ventana: Option<u64>,
    /// Cambios de contexto involuntarios durante la ventana.
    pub ctx_involuntarios_ventana: Option<u64>,
    /// Pico de memoria residente durante la ventana, en KiB (incluye los datos ya cargados).
    pub rss_pico_ventana_kb: Option<u64>,
}

impl InformeCorrida {
    /// Resume los registros de todos los hilos.
    pub fn construir(
        config: &ConfiguracionCorrida,
        duracion: Duration,
        resultados: &[ResultadoHilo],
        tickets_de_preventa: usize,
        consumo: &ConsumoVentana,
    ) -> Self {
        let mut latencias: Vec<u64> = resultados
            .iter()
            .flat_map(|r| r.latencias_ns.iter().copied())
            .collect();
        latencias.sort_unstable();

        let llamadas = latencias.len();
        let suma: u128 = latencias.iter().map(|&ns| u128::from(ns)).sum();
        let duracion_s = duracion.as_secs_f64();
        let confirmaciones: usize = resultados.iter().map(|r| r.confirmaciones.len()).sum();
        let tickets_confirmados: usize = resultados
            .iter()
            .flat_map(|r| r.confirmaciones.iter())
            .map(|c| c.tickets.len())
            .sum();

        Self {
            variante: config.variante.nombre(),
            escenario: config.escenario.nombre(),
            hilos: config.hilos,
            llamadas_objetivo: config.llamadas,
            semilla: config.semilla,
            llamadas,
            duracion_s,
            throughput_ops_s: if duracion_s > 0.0 {
                llamadas as f64 / duracion_s
            } else {
                0.0
            },
            lat_promedio_ns: if llamadas > 0 {
                suma as f64 / llamadas as f64
            } else {
                0.0
            },
            lat_p50_ns: percentil(&latencias, PERCENTIL_50),
            lat_p95_ns: percentil(&latencias, PERCENTIL_95),
            lat_p99_ns: percentil(&latencias, PERCENTIL_99),
            lat_max_ns: latencias.last().copied().unwrap_or(0),
            reservas_ok: resultados.iter().map(|r| r.reservas_ok).sum(),
            conflictos: resultados.iter().map(|r| r.conflictos).sum(),
            sin_disponibilidad: resultados.iter().map(|r| r.sin_disponibilidad).sum(),
            liberaciones: resultados.iter().map(|r| r.liberaciones).sum(),
            confirmaciones,
            tickets: tickets_de_preventa + tickets_confirmados,
            ingresos_ok: resultados.iter().map(|r| r.ingresos.len()).sum(),
            cpu_ventana_ms: consumo.cpu_ms,
            ctx_voluntarios_ventana: consumo.cambios_voluntarios,
            ctx_involuntarios_ventana: consumo.cambios_involuntarios,
            rss_pico_ventana_kb: consumo.rss_pico_kb,
        }
    }

    /// Nombres de las columnas de [`InformeCorrida::a_csv`].
    pub fn encabezado_csv() -> &'static str {
        "variante,escenario,hilos,llamadas_objetivo,semilla,llamadas,duracion_s,\
         throughput_ops_s,lat_promedio_ns,lat_p50_ns,lat_p95_ns,lat_p99_ns,lat_max_ns,\
         reservas_ok,conflictos,sin_disponibilidad,liberaciones,confirmaciones,tickets,\
         ingresos_ok,cpu_ventana_ms,ctx_voluntarios_ventana,ctx_involuntarios_ventana,\
         rss_pico_ventana_kb"
    }

    /// Una línea de CSV, sin saltos de línea, con las columnas de `encabezado_csv`.
    pub fn a_csv(&self) -> String {
        format!(
            "{},{},{},{},{},{},{:.6},{:.2},{:.1},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            self.variante,
            self.escenario,
            self.hilos,
            self.llamadas_objetivo,
            self.semilla,
            self.llamadas,
            self.duracion_s,
            self.throughput_ops_s,
            self.lat_promedio_ns,
            self.lat_p50_ns,
            self.lat_p95_ns,
            self.lat_p99_ns,
            self.lat_max_ns,
            self.reservas_ok,
            self.conflictos,
            self.sin_disponibilidad,
            self.liberaciones,
            self.confirmaciones,
            self.tickets,
            self.ingresos_ok,
            self.cpu_ventana_ms
                .map(|ms| format!("{ms:.3}"))
                .unwrap_or_default(),
            texto(self.ctx_voluntarios_ventana),
            texto(self.ctx_involuntarios_ventana),
            texto(self.rss_pico_ventana_kb),
        )
    }
}

/// Un dato opcional como texto de CSV: vacío si no se pudo medir.
fn texto(valor: Option<u64>) -> String {
    valor.map(|v| v.to_string()).unwrap_or_default()
}

/// Valor del percentil `p` (entre 0 y 1) de una lista ya ordenada; 0 si está vacía.
fn percentil(ordenadas: &[u64], p: f64) -> u64 {
    let indice = (ordenadas.len() as f64 * p) as usize;
    ordenadas
        .get(indice.min(ordenadas.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0)
}
