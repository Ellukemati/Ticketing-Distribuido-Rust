//! Mensaje Protobuf para la respuesta de reserva de asientos.

use prost::Message;

/// Estructura de carga binaria compatible con Protocol Buffers para `ReservarResponse`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ReservarResponseProto {
    /// Indica si la reserva se concretó con éxito (Tag 1).
    #[prost(bool, tag = "1")]
    pub exito: bool,
    /// Identificador de la transacción generada (Tag 2).
    #[prost(string, tag = "2")]
    pub transaccion_id: String,
    /// Vector de tickets emitidos (Tag 3).
    #[prost(string, repeated, tag = "3")]
    pub tickets_ids: Vec<String>,
    /// Mensaje descriptivo de error (Tag 4).
    #[prost(string, tag = "4")]
    pub mensaje_error: String,
}

impl ReservarResponseProto {
    /// Construye una respuesta exitosa con los identificadores de tickets.
    pub fn exitosa(transaccion_id: impl Into<String>, tickets_ids: Vec<String>) -> Self {
        Self {
            exito: true,
            transaccion_id: transaccion_id.into(),
            tickets_ids,
            mensaje_error: String::new(),
        }
    }

    /// Construye una respuesta fallida indicando el error.
    pub fn fallida(mensaje_error: impl Into<String>) -> Self {
        Self {
            exito: false,
            transaccion_id: String::new(),
            tickets_ids: Vec::new(),
            mensaje_error: mensaje_error.into(),
        }
    }
}
