//! Resumen del proceso de verificación y resolución de operaciones huérfanas tras failover.

use crate::persistencia::operacion_huerfana::OperacionHuerfana;

/// Resultado consolidado de resolver las reservas en vuelo contra el procesador de pagos.
#[derive(Debug, Clone, Default)]
pub struct ResumenFailover {
    /// Transacciones cuyo pago figuraba `Aprobado` y fueron confirmadas en motor y WAL.
    pub confirmadas: Vec<String>,
    /// Transacciones cuyo pago figuraba `Rechazado` y fueron liberadas en motor y WAL.
    pub liberadas: Vec<String>,
    /// Operaciones que siguieron con cobro incierto o error técnico y requieren reintento.
    pub pendientes: Vec<OperacionHuerfana>,
}

impl ResumenFailover {
    /// Cantidad total de operaciones huérfanas evaluadas.
    pub fn total_procesadas(&self) -> usize {
        self.confirmadas.len() + self.liberadas.len() + self.pendientes.len()
    }
}
