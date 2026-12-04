//! Estructura JSON para la respuesta de la consulta de analytics.

use crate::protocolo::compras_analytics_json::ComprasAnalyticsJson;
use crate::protocolo::evento_analytics_json::EventoAnalyticsJson;
use serde::{Deserialize, Serialize};

/// Respuesta del servidor con las métricas en vivo de ventas e ingresos.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyticsResponseJson {
    /// Métricas de cada evento, ordenadas por identificador.
    pub eventos: Vec<EventoAnalyticsJson>,
    /// Contadores de cobros y ventas del nodo que responde.
    pub compras: ComprasAnalyticsJson,
    /// Antigüedad en milisegundos de la foto cacheada del inventario (`None` si se leyó directo).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edad_ms: Option<u64>,
}

impl AnalyticsResponseJson {
    /// Construye una nueva respuesta de analytics sin edad de caché.
    pub fn nuevo(eventos: Vec<EventoAnalyticsJson>, compras: ComprasAnalyticsJson) -> Self {
        Self {
            eventos,
            compras,
            edad_ms: None,
        }
    }

    /// Informa la antigüedad en milisegundos de la foto cacheada con que se armó la respuesta.
    pub fn con_edad_ms(mut self, edad_ms: u64) -> Self {
        self.edad_ms = Some(edad_ms);
        self
    }
}
