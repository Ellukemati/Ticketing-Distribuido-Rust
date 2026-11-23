//! Registro NDJSON de una operación de pago para el proceso batch mensual impositivo.

use crate::protocolo::EstadoPago;
use serde::{Deserialize, Serialize};

/// Línea de los archivos `data/pagos_YYYY_MM.jsonl` y `logs/pagos_mes.jsonl`.
///
/// Compatible directamente con el formato que ya persiste
/// [`ServidorMockPagos`](crate::mocks::ServidorMockPagos).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistroPagoBatch {
    /// Identificador único de la transacción de pago.
    pub transaccion_id: String,
    /// Identificador del cliente que realizó el pago.
    pub cliente_id: u32,
    /// Identificador del evento asociado.
    pub evento_id: u32,
    /// Importe total de la operación.
    pub monto: u64,
    /// Estado final reportado por el procesador de pagos (`Aprobado`, `Rechazado`, `ErrorServicio`).
    pub estado: EstadoPago,
    /// Mensaje descriptivo del resultado del pago.
    #[serde(default)]
    pub mensaje: String,
    /// Timestamp Unix opcional en milisegundos (puede estar ausente en logs antiguos del mock).
    #[serde(default)]
    pub timestamp: Option<u64>,
}
