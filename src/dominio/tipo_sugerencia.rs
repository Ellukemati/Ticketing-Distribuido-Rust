//! Calidad de una sugerencia de asientos.

/// Indica si los asientos sugeridos están juntos o no.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TipoSugerencia {
    /// Todos los asientos están libres, en la misma fila y en columnas consecutivas.
    Contigua,
    /// No había asientos contiguos suficientes: son los primeros libres del recinto,
    /// que pueden estar separados o en filas distintas.
    NoContigua,
}
