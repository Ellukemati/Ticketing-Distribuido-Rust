//! Representación del estado de ciclo de vida de un asiento.

use serde::{Deserialize, Serialize};

/// Estados posibles de un asiento en un evento deportivo o recital.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EstadoAsiento {
    /// Asiento libre disponible para sugerencia o reserva.
    Libre,
    /// Asiento pre-reservado temporalmente a la espera de confirmación del pago externo (TTL).
    ReservadoTemporal {
        /// Identificador del cliente que inició la compra.
        cliente_id: u32,
        /// Timestamp UNIX en milisegundos a partir del cual expira la reserva.
        timestamp_expiracion: u64,
    },
    /// Asiento vendido definitivamente con ticket emitido.
    Vendido {
        /// Identificador único del ticket generado.
        ticket_id: String,
    },
}
