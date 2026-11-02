//! Estructura JSON para la validación de acceso en molinetes.

use serde::{Deserialize, Serialize};

/// Solicitud enviada por un molinete para validar el acceso con un ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngresoRequestJson {
    /// Identificador del evento en desarrollo.
    pub evento_id: u32,
    /// Código o UUID del ticket a comprobar.
    pub ticket_id: String,
    /// Identificador numérico del molinete emisor.
    pub molinete_id: u32,
}

impl IngresoRequestJson {
    /// Construye una nueva solicitud de validación de ingreso.
    pub fn nuevo(evento_id: u32, ticket_id: impl Into<String>, molinete_id: u32) -> Self {
        Self {
            evento_id,
            ticket_id: ticket_id.into(),
            molinete_id,
        }
    }
}
