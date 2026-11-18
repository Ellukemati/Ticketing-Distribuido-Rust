//! Resultado de pedir una sugerencia de N asientos.

use crate::dominio::tipo_sugerencia::TipoSugerencia;

/// Conjunto de asientos propuesto para una compra, junto con su calidad.
///
/// Es solo una propuesta: no reserva nada, así que entre sugerir y reservar otro
/// pedido puede quedarse con alguno de los asientos.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sugerencia {
    /// Ids de los asientos sugeridos, en orden de fila y columna.
    pub asientos: Vec<u32>,
    /// Si los asientos son contiguos o se trata del fallback.
    pub tipo: TipoSugerencia,
}
