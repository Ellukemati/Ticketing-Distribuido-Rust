//! Dimensionado de los eventos para que la carga no los agote.

use super::azar::Azar;
use super::configuracion_corrida::ConfiguracionCorrida;
use super::error_benchmark::ErrorBenchmark;
use crate::constantes::{
    BENCH_CAPACIDAD_MINIMA, BENCH_LLAMADAS_POR_CICLO, BENCH_MARGEN_CAPACIDAD,
    BENCH_MAX_ASIENTOS_POR_PEDIDO, BENCH_PORCENTAJE_CONFIRMAR, BENCH_PREVENTA_DIVISOR,
    BENCH_PREVENTA_MINIMA, EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_ID,
};
use crate::dominio::evento::Evento;

/// Cuántos eventos hay, de qué tamaño, y cuántos tickets se venden de antemano.
///
/// La carga confirma pocas reservas y libera el resto, así que casi no consume asientos. Aun
/// así, la capacidad de cada evento se calcula con margen sobre lo que se prevé vender
/// (`BENCH_MARGEN_CAPACIDAD` veces), para que ninguna corrida termine en `SinDisponibilidad`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanDeCarga {
    /// Ids de los eventos, de 1 a la cantidad del escenario.
    pub eventos: Vec<u32>,
    /// Filas de la grilla de cada evento (con `EVENTO_DEFAULT_ASIENTOS_POR_FILA` columnas).
    pub filas: u32,
    /// Tickets que se venden de antemano en cada evento, para validar en molinete.
    pub preventa_por_evento: usize,
}

impl PlanDeCarga {
    /// Calcula el plan de una corrida.
    pub fn nuevo(config: &ConfiguracionCorrida) -> Result<Self, ErrorBenchmark> {
        let cantidad = config.escenario.cantidad_eventos();
        let eventos_n = cantidad as usize;
        let ciclos = config.llamadas.div_ceil(BENCH_LLAMADAS_POR_CICLO);
        let ciclos_por_evento = ciclos.div_ceil(eventos_n);
        let preventa_total = (config.llamadas / BENCH_PREVENTA_DIVISOR).max(BENCH_PREVENTA_MINIMA);
        let preventa_por_evento = preventa_total.div_ceil(eventos_n);

        // Confirmaciones previstas: un porcentaje de los ciclos, con el promedio de asientos
        // por pedido (la mitad del máximo, redondeando hacia arriba).
        let promedio_asientos = (BENCH_MAX_ASIENTOS_POR_PEDIDO as usize + 1).div_ceil(2);
        let confirmaciones = ciclos_por_evento.saturating_mul(BENCH_PORCENTAJE_CONFIRMAR as usize)
            / 100
            * promedio_asientos;
        let previstos = preventa_por_evento
            .saturating_add(confirmaciones)
            .saturating_add(1);

        let columnas = EVENTO_DEFAULT_ASIENTOS_POR_FILA as usize;
        let capacidad = previstos
            .saturating_mul(BENCH_MARGEN_CAPACIDAD)
            .max(BENCH_CAPACIDAD_MINIMA);
        let filas = u32::try_from(capacidad.div_ceil(columnas)).map_err(|_| {
            ErrorBenchmark::Argumentos("demasiadas llamadas: la grilla no entra en u32".to_owned())
        })?;

        Ok(Self {
            eventos: (1..=cantidad).collect(),
            filas,
            preventa_por_evento,
        })
    }

    /// Cantidad de asientos de cada evento.
    pub fn capacidad(&self) -> u32 {
        self.filas.saturating_mul(EVENTO_DEFAULT_ASIENTOS_POR_FILA)
    }

    /// Crea los eventos del plan, todos libres.
    pub fn eventos(&self) -> Result<Vec<Evento>, ErrorBenchmark> {
        self.eventos
            .iter()
            .map(|&id| {
                Evento::nuevo(
                    id,
                    "Evento de benchmark",
                    self.filas,
                    EVENTO_DEFAULT_ASIENTOS_POR_FILA,
                )
                .map_err(ErrorBenchmark::from)
            })
            .collect()
    }

    /// Elige un evento al azar entre los del plan.
    pub fn evento_al_azar(&self, azar: &mut Azar) -> u32 {
        let indice = azar.menor_que(self.eventos.len() as u64) as usize;
        self.eventos
            .get(indice)
            .copied()
            .unwrap_or(EVENTO_DEFAULT_ID)
    }
}
