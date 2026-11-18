//! Registro de una confirmación exitosa, para verificar los tickets al final.

use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;

/// Un pedido que se reservó y se confirmó, con lo que reservó y lo que recibió.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Confirmacion {
    /// Evento del pedido.
    pub evento: u32,
    /// Pedido confirmado.
    pub pedido: PedidoId,
    /// Asientos que el pedido reservó.
    pub asientos: Vec<u32>,
    /// Tickets que devolvió `confirmar`: debe haber exactamente uno por asiento reservado.
    pub tickets: Vec<Ticket>,
}
