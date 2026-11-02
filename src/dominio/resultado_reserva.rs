//! Resultado estructurado de una operación de reserva.

use crate::dominio::ticket::Ticket;

/// Estructura de retorno al intentar reservar asientos de forma atómica.
#[derive(Debug, Clone)]
pub struct ResultadoReserva {
    /// Indica si todos los asientos solicitados fueron reservados con éxito.
    pub exito: bool,
    /// Identificador único de transacción asignado a la operación.
    pub transaccion_id: String,
    /// Tickets emitidos en caso de éxito.
    pub tickets: Vec<Ticket>,
    /// Detalle explicativo en caso de conflicto o fallo.
    pub mensaje_error: String,
}

impl ResultadoReserva {
    /// Construye un resultado exitoso con los tickets emitidos.
    pub fn exitoso(transaccion_id: impl Into<String>, tickets: Vec<Ticket>) -> Self {
        Self {
            exito: true,
            transaccion_id: transaccion_id.into(),
            tickets,
            mensaje_error: String::new(),
        }
    }

    /// Construye un resultado de fallo con el motivo del rechazo.
    pub fn fallo(mensaje_error: impl Into<String>) -> Self {
        Self {
            exito: false,
            transaccion_id: String::new(),
            tickets: Vec::new(),
            mensaje_error: mensaje_error.into(),
        }
    }
}
