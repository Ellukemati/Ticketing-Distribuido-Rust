//! Representación de una reserva temporal que quedó en vuelo tras una caída del Líder.

use crate::dominio::PedidoId;
use serde::{Deserialize, Serialize};

/// Reserva temporal registrada en el WAL sin `VentaConfirmada` ni `ReservaCancelada` posterior.
///
/// Durante el *failover*, el nuevo Líder debe consultar el estado de `transaccion_id` contra
/// el procesador de pagos (idempotente): si el cobro fue aprobado, confirma la venta; si no,
/// libera los asientos y registra `ReservaCancelada`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperacionHuerfana {
    /// Identificador del evento al que pertenecen los asientos.
    pub evento_id: u32,
    /// Número de secuencia WAL del registro `ReservaTemporal`.
    pub seq: u64,
    /// Instante Unix (ms) en que se registró la reserva temporal.
    pub timestamp: u64,
    /// Identificador de transacción para re-consultar en el Mock de Pagos.
    pub transaccion_id: String,
    /// Identificador de pedido asociado en el motor de reservas.
    pub pedido_id: PedidoId,
    /// Identificador del cliente que inició la compra.
    pub cliente_id: u32,
    /// Importe que se le cobra al cliente (cero si el registro es anterior a este campo).
    #[serde(default)]
    pub monto: u64,
    /// Asientos retenidos por la reserva en vuelo.
    pub asientos: Vec<u32>,
    /// Instante Unix (ms) de vencimiento de la reserva temporal.
    pub expira_ts: u64,
}

impl OperacionHuerfana {
    /// Indica si la reserva huérfana ya superó su tiempo de vida (TTL) en `ahora_ms`.
    pub fn esta_vencida(&self, ahora_ms: u64) -> bool {
        self.expira_ts <= ahora_ms
    }
}
