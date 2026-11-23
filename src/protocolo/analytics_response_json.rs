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
}

impl AnalyticsResponseJson {
    /// Construye una nueva respuesta de analytics.
    pub fn nuevo(eventos: Vec<EventoAnalyticsJson>, compras: ComprasAnalyticsJson) -> Self {
        Self { eventos, compras }
    }
}
