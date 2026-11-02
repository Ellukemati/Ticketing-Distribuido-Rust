//! Estructura de respuesta generada por el servicio Mock de Pagos.

use crate::protocolo::estado_pago::EstadoPago;
use serde::{Deserialize, Serialize};

/// Resultado emitido por el socket de cobro hacia el backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RespuestaPagoJson {
    /// Identificador de la transacción procesada.
    pub transaccion_id: String,
    /// Estado final de la operación.
    pub estado: EstadoPago,
    /// Mensaje descriptivo o motivo de rechazo.
    pub mensaje: String,
    /// Marca si la respuesta provino de la caché de idempotencia tras un reintento.
    pub fue_reintento_idempotente: bool,
}

impl RespuestaPagoJson {
    /// Construye una respuesta aprobada para una transacción.
    pub fn aprobada(transaccion_id: impl Into<String>, es_reintento: bool) -> Self {
        Self {
            transaccion_id: transaccion_id.into(),
            estado: EstadoPago::Aprobado,
            mensaje: String::from("Pago aprobado y debitado"),
            fue_reintento_idempotente: es_reintento,
        }
    }

    /// Construye una respuesta de rechazo (fondos insuficientes).
    pub fn rechazada(transaccion_id: impl Into<String>, motivo: impl Into<String>) -> Self {
        Self {
            transaccion_id: transaccion_id.into(),
            estado: EstadoPago::Rechazado,
            mensaje: motivo.into(),
            fue_reintento_idempotente: false,
        }
    }

    /// Construye una respuesta de error técnico del procesador externo.
    pub fn error_servicio(transaccion_id: impl Into<String>) -> Self {
        Self {
            transaccion_id: transaccion_id.into(),
            estado: EstadoPago::ErrorServicio,
            mensaje: String::from("Servicio de pagos no disponible temporalmente"),
            fue_reintento_idempotente: false,
        }
    }
}
