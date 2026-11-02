//! Estado resultante de una transacción de pago externa.

use serde::{Deserialize, Serialize};

/// Resultado emitido por el servicio de cobro simulado.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EstadoPago {
    /// Cobro aprobado y procesado con éxito.
    Aprobado,
    /// Cobro rechazado (ej. saldo insuficiente, tarjeta inválida).
    Rechazado,
    /// Falla técnica simulada o denegación temporal de servicio.
    ErrorServicio,
}
