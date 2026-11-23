//! Resultado de reconstruir el estado en memoria de un evento a partir de su WAL.

use crate::concurrencia::EstadoEvento;
use crate::dominio::PedidoId;
use crate::persistencia::operacion_huerfana::OperacionHuerfana;

/// Estado reconstruido desde disco para un evento tras un reinicio o *failover*.
#[derive(Debug, Clone)]
pub struct EstadoRecuperado {
    /// Estado completo del evento en RAM (asientos, pedidos, tickets emitidos e ingresos).
    pub estado: EstadoEvento,
    /// Último número de secuencia WAL aplicado (`0` si no había registros).
    pub ultimo_seq: u64,
    /// Mayor [`PedidoId`] observado durante el replay (`0` si no hubo pedidos).
    pub ultimo_pedido_id: PedidoId,
    /// Cantidad total de registros WAL reproducidos exitosamente.
    pub registros_aplicados: usize,
    /// Reservas temporales que quedaron en vuelo sin confirmación ni cancelación.
    pub operaciones_huerfanas: Vec<OperacionHuerfana>,
}

impl EstadoRecuperado {
    /// Indica si existen reservas en vuelo que el nuevo Líder debe verificar contra Pagos.
    pub fn tiene_huerfanas(&self) -> bool {
        !self.operaciones_huerfanas.is_empty()
    }
}
