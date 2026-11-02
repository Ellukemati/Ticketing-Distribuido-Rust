//! Representación de un boleto o ticket digital emitido.

use serde::{Deserialize, Serialize};

/// Boleto emitido tras una compra exitosa para validación en molinetes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ticket {
    /// Identificador único del ticket (ej. QR o UUID).
    pub ticket_id: String,
    /// Identificador del evento asociado.
    pub evento_id: u32,
    /// Identificador del asiento adquirido.
    pub asiento_id: u32,
    /// Identificador del cliente titular.
    pub cliente_id: u32,
    /// Marca si el ticket ya fue utilizado para ingresar al estadio.
    pub usado: bool,
}

impl Ticket {
    /// Construye una nueva entrada válida y sin usar.
    pub fn nuevo(
        ticket_id: impl Into<String>,
        evento_id: u32,
        asiento_id: u32,
        cliente_id: u32,
    ) -> Self {
        Self {
            ticket_id: ticket_id.into(),
            evento_id,
            asiento_id,
            cliente_id,
            usado: false,
        }
    }
}
