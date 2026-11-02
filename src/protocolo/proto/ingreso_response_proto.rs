//! Mensaje Protobuf para la respuesta de validación de molinete.

use prost::Message;

/// Estructura de carga binaria compatible con Protocol Buffers para `IngresoResponse`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct IngresoResponseProto {
    /// Indica si se permite el paso por el molinete (Tag 1).
    #[prost(bool, tag = "1")]
    pub permitido: bool,
    /// Motivo en caso de denegación (Tag 2).
    #[prost(string, tag = "2")]
    pub motivo: String,
}

impl IngresoResponseProto {
    /// Construye una respuesta concediendo el ingreso.
    pub fn concedido() -> Self {
        Self {
            permitido: true,
            motivo: String::from("Acceso autorizado"),
        }
    }

    /// Construye una respuesta denegando el ingreso.
    pub fn denegado(motivo: impl Into<String>) -> Self {
        Self {
            permitido: false,
            motivo: motivo.into(),
        }
    }
}
