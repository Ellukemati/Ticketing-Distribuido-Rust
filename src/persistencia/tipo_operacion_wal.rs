//! Tipos de mutación persistidos en el Sharded WAL de cada evento.

use serde::{Deserialize, Serialize};

/// Tipo de mutación registrada sobre los asientos o entradas de un evento.
///
/// Contrato compartido entre persistencia (WAL), replicación de cluster y motor de eventos.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TipoOperacionWal {
    /// Bloqueo provisorio de asientos con límite temporal (TTL) en milisegundos Unix.
    ReservaTemporal {
        /// Identificador del cliente que solicita la reserva.
        cliente_id: u32,
        /// Importe que se le cobra al cliente por la compra (cero en registros viejos).
        #[serde(default)]
        monto: u64,
        /// Lista de asientos reservados temporalmente.
        asientos: Vec<u32>,
        /// Instante Unix en milisegundos en el que expira la reserva.
        expira_ts: u64,
    },
    /// Venta concretada exitosamente tras cobro en el procesador de pagos.
    VentaConfirmada {
        /// Lista de asientos vendidos definitivamente.
        asientos: Vec<u32>,
        /// Identificadores de los tickets emitidos para los asientos.
        ticket_ids: Vec<String>,
    },
    /// Liberación de asientos por rechazo de pago, error técnico o expiración de TTL.
    ReservaCancelada {
        /// Lista de asientos liberados.
        asientos: Vec<u32>,
        /// Motivo descriptivo de la cancelación.
        motivo: String,
    },
    /// Entrada validada e invalidada para reingreso en el molinete del estadio.
    MolineteIngreso {
        /// Identificador único del ticket consumido.
        ticket_id: String,
        /// Identificador del molinete que registró el ingreso.
        molinete_id: u32,
    },
}
