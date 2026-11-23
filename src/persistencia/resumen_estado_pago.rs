//! Métricas acumuladas por estado de pago dentro del reporte batch mensual.

use serde::{Deserialize, Serialize};

/// Totalizador de operaciones de pago agrupadas bajo un mismo estado final.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ResumenEstadoPago {
    /// Cantidad de operaciones registradas con este estado.
    pub cantidad_operaciones: u64,
    /// Suma de los montos de las operaciones en este estado.
    pub monto_total: u64,
}

impl ResumenEstadoPago {
    /// Combina otro resumen parcial del mismo estado (fase Reduce).
    pub fn acumular(&mut self, otro: &Self) {
        self.cantidad_operaciones = self
            .cantidad_operaciones
            .saturating_add(otro.cantidad_operaciones);
        self.monto_total = self.monto_total.saturating_add(otro.monto_total);
    }
}
