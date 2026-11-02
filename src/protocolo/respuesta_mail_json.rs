//! Estructura de respuesta del servicio Mock de Mails.

use serde::{Deserialize, Serialize};

/// Confirmación de recepción y emisión del correo electrónico.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RespuestaMailJson {
    /// Indica si el correo fue procesado y despachado.
    pub enviado: bool,
    /// Mensaje de estado.
    pub mensaje: String,
}

impl RespuestaMailJson {
    /// Construye una respuesta de correo enviado.
    pub fn exitoso() -> Self {
        Self {
            enviado: true,
            mensaje: String::from("Correo electrónico despachado correctamente"),
        }
    }

    /// Construye una respuesta de fallo en el despacho.
    pub fn fallido(motivo: impl Into<String>) -> Self {
        Self {
            enviado: false,
            mensaje: motivo.into(),
        }
    }
}
