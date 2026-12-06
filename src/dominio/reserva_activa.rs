//! Metadatos de una reserva temporal activa dentro de un [`Evento`](crate::dominio::Evento).

/// Información asociada a una reserva temporal en vuelo en un evento.
///
/// Centraliza los asientos retenidos, el instante de vencimiento y los datos del comprador
/// (`cliente_id` y `monto`) dentro de [`Evento`](crate::dominio::Evento) para eliminar índices
/// duplicados en capas superiores como [`MotorConWal`](crate::persistencia::MotorConWal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservaActiva {
    /// Identificadores de asientos retenidos, ordenados de menor a mayor.
    pub asientos: Vec<u32>,
    /// Instante Unix en milisegundos en el que vence la reserva.
    pub vence: u64,
    /// Identificador del cliente comprador (0 si no se informó).
    pub cliente_id: u32,
    /// Monto total comprometido para el cobro (0 si no se informó).
    pub monto: u64,
}
