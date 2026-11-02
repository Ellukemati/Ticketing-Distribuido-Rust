//! Estructura JSON para la respuesta de reserva y compra de asientos.

use serde::{Deserialize, Serialize};

/// Respuesta con el resultado del proceso de reserva y cobro.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservarResponseJson {
    /// Indica si la reserva y cobro fueron completados exitosamente.
    pub exito: bool,
    /// Identificador único de la transacción de pago generada.
    pub transaccion_id: String,
    /// Códigos únicos de tickets emitidos si la operación fue exitosa.
    pub tickets_ids: Vec<String>,
    /// Mensaje descriptivo de error en caso de fallo o rechazo.
    pub mensaje_error: String,
}

impl ReservarResponseJson {
    /// Construye una respuesta exitosa con los tickets emitidos.
    pub fn exitosa(transaccion_id: impl Into<String>, tickets_ids: Vec<String>) -> Self {
        Self {
            exito: true,
            transaccion_id: transaccion_id.into(),
            tickets_ids,
            mensaje_error: String::new(),
        }
    }

    /// Construye una respuesta de fallo con el motivo del rechazo.
    pub fn fallida(mensaje_error: impl Into<String>) -> Self {
        Self {
            exito: false,
            transaccion_id: String::new(),
            tickets_ids: Vec::new(),
            mensaje_error: mensaje_error.into(),
        }
    }
}
