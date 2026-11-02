//! Estructura JSON para la solicitud de reserva y compra de asientos.

use serde::{Deserialize, Serialize};

/// Solicitud enviada para reservar e iniciar la compra de asientos específicos.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservarRequestJson {
    /// Identificador numérico del evento.
    pub evento_id: u32,
    /// Asientos que se desean reservar de manera atómica.
    pub asientos: Vec<u32>,
    /// Identificador del cliente solicitante.
    pub cliente_id: u32,
}

impl ReservarRequestJson {
    /// Construye una nueva solicitud de reserva.
    pub fn nuevo(evento_id: u32, asientos: Vec<u32>, cliente_id: u32) -> Self {
        Self {
            evento_id,
            asientos,
            cliente_id,
        }
    }
}
