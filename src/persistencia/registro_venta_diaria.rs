//! Registro NDJSON de una venta concretada para el proceso batch diario impositivo.

use serde::{Deserialize, Serialize};

/// Línea del archivo `data/ventas_YYYY_MM_DD.jsonl` correspondiente a una venta confirmada.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistroVentaDiaria {
    /// Fecha calendario de la venta en formato `YYYY-MM-DD`.
    pub fecha: String,
    /// Instante Unix en milisegundos en que se concretó la venta.
    pub timestamp: u64,
    /// Identificador único de la transacción de compra.
    pub transaccion_id: String,
    /// Identificador del evento al que corresponden las entradas.
    pub evento_id: u32,
    /// Identificador del cliente comprador.
    pub cliente_id: u32,
    /// Lista de asientos vendidos en la transacción.
    pub asientos: Vec<u32>,
    /// Identificadores de los tickets emitidos.
    pub ticket_ids: Vec<String>,
    /// Monto total facturado en la venta.
    pub monto: u64,
}
