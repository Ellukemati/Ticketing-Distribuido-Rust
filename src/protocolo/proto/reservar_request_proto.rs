//! Mensaje Protobuf para la solicitud de reserva de asientos.

use prost::Message;

/// Estructura de carga binaria compatible con Protocol Buffers para `ReservarRequest`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ReservarRequestProto {
    /// Identificador del evento (Tag 1).
    #[prost(uint32, tag = "1")]
    pub evento_id: u32,
    /// Asientos que se desean reservar (Tag 2).
    #[prost(uint32, repeated, tag = "2")]
    pub asientos: Vec<u32>,
    /// Identificador numérico del cliente (Tag 3).
    #[prost(uint32, tag = "3")]
    pub cliente_id: u32,
}

impl ReservarRequestProto {
    /// Construye una nueva solicitud de reserva en formato Protobuf.
    pub fn nuevo(evento_id: u32, asientos: Vec<u32>, cliente_id: u32) -> Self {
        Self {
            evento_id,
            asientos,
            cliente_id,
        }
    }
}
