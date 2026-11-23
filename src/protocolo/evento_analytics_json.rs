//! Estructura JSON con las métricas en vivo de un evento.

use serde::{Deserialize, Serialize};

/// Ventas e ingresos de un evento en el momento de la consulta.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventoAnalyticsJson {
    /// Identificador numérico del evento.
    pub evento_id: u32,
    /// Nombre descriptivo del evento.
    pub nombre: String,
    /// Cantidad total de asientos del recinto.
    pub asientos_totales: u64,
    /// Asientos disponibles para sugerir o reservar.
    pub asientos_libres: u64,
    /// Asientos retenidos por una reserva vigente, a la espera del pago.
    pub asientos_reservados: u64,
    /// Entradas vendidas.
    pub entradas_vendidas: u64,
    /// Entradas vendidas que ya ingresaron al estadio por un molinete.
    pub ingresados: u64,
    /// Entradas vendidas que todavía no ingresaron.
    pub pendientes_de_ingreso: u64,
    /// Recaudación de las entradas vendidas.
    pub recaudacion: u64,
}
