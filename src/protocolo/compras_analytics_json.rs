//! Estructura JSON con los contadores de compras de un nodo.

use serde::{Deserialize, Serialize};

/// Lo que contó el nodo sobre cobros y ventas desde que arrancó.
///
/// Son contadores en memoria: arrancan en cero cada vez que el nodo se reinicia, a diferencia
/// de las métricas de cada evento, que se reconstruyen del WAL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComprasAnalyticsJson {
    /// Cobros aprobados por el procesador de pagos.
    pub cobros_aprobados: u64,
    /// Cobros rechazados por el procesador de pagos.
    pub cobros_rechazados: u64,
    /// Cobros sin resultado conocido (falla técnica o timeout).
    pub cobros_inciertos: u64,
    /// Ventas confirmadas.
    pub ventas_confirmadas: u64,
    /// Entradas emitidas en las ventas confirmadas.
    pub entradas_vendidas: u64,
    /// Suma de los montos de las ventas confirmadas.
    pub recaudacion: u64,
}
