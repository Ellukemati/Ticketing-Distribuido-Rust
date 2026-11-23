//! Estructura JSON con la disponibilidad de un evento dentro de la cartelera.

use serde::{Deserialize, Serialize};

/// Un evento de la cartelera con la cantidad de asientos en cada estado.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventoResumenJson {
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
    /// Asientos vendidos.
    pub asientos_vendidos: u64,
}

impl EventoResumenJson {
    /// Construye el resumen de un evento.
    pub fn nuevo(
        evento_id: u32,
        nombre: impl Into<String>,
        asientos_totales: u64,
        asientos_libres: u64,
        asientos_reservados: u64,
        asientos_vendidos: u64,
    ) -> Self {
        Self {
            evento_id,
            nombre: nombre.into(),
            asientos_totales,
            asientos_libres,
            asientos_reservados,
            asientos_vendidos,
        }
    }
}
