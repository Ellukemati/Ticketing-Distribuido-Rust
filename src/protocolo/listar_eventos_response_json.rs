//! Estructura JSON para la respuesta de listado de eventos.

use crate::protocolo::evento_resumen_json::EventoResumenJson;
use serde::{Deserialize, Serialize};

/// Respuesta emitida por el servidor con la cartelera de eventos y su disponibilidad.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListarEventosResponseJson {
    /// Eventos en oferta, ordenados por identificador.
    pub eventos: Vec<EventoResumenJson>,
}

impl ListarEventosResponseJson {
    /// Construye una nueva respuesta de listado.
    pub fn nuevo(eventos: Vec<EventoResumenJson>) -> Self {
        Self { eventos }
    }
}
