//! Estructura JSON para la solicitud de sugerencia de asientos.

use serde::{Deserialize, Serialize};

/// Solicitud enviada por un cliente para sugerir asientos en un evento.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SugerirRequestJson {
    /// Identificador numérico del evento deportivo o recital.
    pub evento_id: u32,
    /// Cantidad de asientos libres requeridos.
    pub cantidad: u32,
}

impl SugerirRequestJson {
    /// Construye una nueva solicitud de sugerencia.
    pub fn nuevo(evento_id: u32, cantidad: u32) -> Self {
        Self {
            evento_id,
            cantidad,
        }
    }
}
