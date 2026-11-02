//! Estructura JSON para la respuesta de sugerencia de asientos.

use serde::{Deserialize, Serialize};

/// Respuesta emitida por el servidor con los asientos sugeridos.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SugerirResponseJson {
    /// Identificador numérico del evento.
    pub evento_id: u32,
    /// Vector de identificadores de asientos sugeridos.
    pub asientos_sugeridos: Vec<u32>,
}

impl SugerirResponseJson {
    /// Construye una nueva respuesta de sugerencia.
    pub fn nuevo(evento_id: u32, asientos_sugeridos: Vec<u32>) -> Self {
        Self {
            evento_id,
            asientos_sugeridos,
        }
    }
}
