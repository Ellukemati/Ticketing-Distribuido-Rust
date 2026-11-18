//! Resultado de una reserva aceptada.

use crate::dominio::PedidoId;

/// Datos de una reserva que quedó retenida a la espera del pago.
///
/// Los rechazos no se modelan acá: se devuelven como [`ErrorReserva`](crate::dominio::ErrorReserva).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultadoReserva {
    /// Pedido al que quedó asociada la reserva.
    pub pedido: PedidoId,
    /// Evento al que pertenecen los asientos.
    pub evento_id: u32,
    /// Ids de los asientos reservados, ordenados de menor a mayor.
    pub asientos: Vec<u32>,
    /// Instante (ms) a partir del cual la reserva se considera vencida.
    pub vence: u64,
}
