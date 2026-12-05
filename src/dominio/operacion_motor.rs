//! Operación de mutación a preparar sobre un [`MotorTransaccional`](crate::dominio::MotorTransaccional).

use crate::dominio::PedidoId;

/// Mutación solicitada sobre el motor en memoria dentro del pipeline *preparar → WAL → completar*.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperacionMotor {
    /// Reserva temporal de un conjunto de asientos para un pedido.
    Reservar {
        /// Evento objetivo.
        evento_id: u32,
        /// Asientos solicitados.
        asientos: Vec<u32>,
        /// Identificador del pedido.
        pedido: PedidoId,
        /// Identificador del comprador.
        cliente_id: u32,
        /// Monto total de la compra.
        monto: u64,
        /// Timestamp Unix en milisegundos.
        ahora: u64,
    },
    /// Confirmación definitiva de una reserva activa.
    Confirmar {
        /// Evento objetivo.
        evento_id: u32,
        /// Identificador del pedido a confirmar.
        pedido: PedidoId,
    },
    /// Liberación de una reserva temporal activa.
    Liberar {
        /// Evento objetivo.
        evento_id: u32,
        /// Identificador del pedido a liberar.
        pedido: PedidoId,
    },
    /// Validación y consumo de un ticket en molinete.
    ValidarIngreso {
        /// Evento objetivo.
        evento_id: u32,
        /// Código canónico del ticket.
        ticket_id: String,
        /// Identificador del molinete que valida.
        molinete_id: u32,
    },
}
