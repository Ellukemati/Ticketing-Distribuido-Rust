//! Estado histórico de una compra consultado directamente desde el WAL.

/// Estado final o en vuelo de una transacción (`transaccion_id`) reconstruido desde el WAL.
///
/// Como `Evento` no conserva el historial de pedidos ya vendidos, las consultas idempotentes
/// (como las del [`ResolutorHuerfanas`](crate::persistencia::ResolutorHuerfanas)) inspeccionan
/// el WAL mediante este tipo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EstadoCompraWal {
    /// La transacción nunca apareció en el WAL del evento.
    Inexistente,
    /// Existe una reserva temporal sin confirmación ni cancelación posterior.
    Reservada {
        /// Asientos retenidos.
        asientos: Vec<u32>,
        /// Instante de vencimiento en milisegundos Unix.
        expira_ts: u64,
        /// Identificador del comprador.
        cliente_id: u32,
        /// Monto registrado para el cobro.
        monto: u64,
    },
    /// La venta ya fue confirmada en el WAL.
    Confirmada {
        /// Asientos vendidos.
        asientos: Vec<u32>,
        /// Tickets emitidos en la confirmación.
        ticket_ids: Vec<String>,
    },
    /// La reserva fue liberada o cancelada en el WAL.
    Cancelada,
}
