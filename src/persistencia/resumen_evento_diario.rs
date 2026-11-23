//! Métricas acumuladas por evento dentro del reporte batch diario.

use serde::{Deserialize, Serialize};

/// Totales de ventas concretadas para un evento específico durante un día.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ResumenEventoDiario {
    /// Identificador del evento.
    pub evento_id: u32,
    /// Cantidad de transacciones de venta confirmadas.
    pub ventas_concretadas: u64,
    /// Cantidad total de entradas (asientos) vendidas.
    pub entradas_vendidas: u64,
    /// Recaudación total acumulada para el evento.
    pub recaudacion_total: u64,
}

impl ResumenEventoDiario {
    /// Combina otro resumen parcial del mismo evento (operación asociativa para fase Reduce).
    pub fn acumular(&mut self, otro: &Self) {
        self.ventas_concretadas = self
            .ventas_concretadas
            .saturating_add(otro.ventas_concretadas);
        self.entradas_vendidas = self
            .entradas_vendidas
            .saturating_add(otro.entradas_vendidas);
        self.recaudacion_total = self
            .recaudacion_total
            .saturating_add(otro.recaudacion_total);
    }
}
