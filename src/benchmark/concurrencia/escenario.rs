//! Escenario de carga del benchmark.

use super::error_benchmark::ErrorBenchmark;
use crate::constantes::BENCH_EVENTOS_REPARTIDOS;

/// Cómo se reparte la carga entre los eventos.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Escenario {
    /// E1: todos los hilos trabajan sobre un único evento.
    EventoCaliente,
    /// E2: la carga se reparte al azar entre varios eventos.
    EventosRepartidos,
}

impl Escenario {
    /// Interpreta el texto de la línea de comandos (`e1` o `e2`).
    pub fn desde_texto(texto: &str) -> Result<Self, ErrorBenchmark> {
        match texto {
            "e1" => Ok(Self::EventoCaliente),
            "e2" => Ok(Self::EventosRepartidos),
            otro => Err(ErrorBenchmark::Argumentos(format!(
                "escenario desconocido: {otro} (se esperaba e1 o e2)"
            ))),
        }
    }

    /// Nombre con el que aparece en el CSV y en los argumentos.
    pub fn nombre(&self) -> &'static str {
        match self {
            Self::EventoCaliente => "e1",
            Self::EventosRepartidos => "e2",
        }
    }

    /// Cantidad de eventos sobre los que se reparte la carga.
    pub fn cantidad_eventos(&self) -> u32 {
        match self {
            Self::EventoCaliente => 1,
            Self::EventosRepartidos => BENCH_EVENTOS_REPARTIDOS,
        }
    }
}
