//! Foto de los contadores de compras de un nodo.

/// Lo que contaron las compras de un nodo desde que arrancó.
///
/// Los valores se leen uno por uno sin frenar las compras, así que no son una foto exacta de un
/// único instante: una compra en curso puede estar contada en un valor y todavía no en otro
/// (por ejemplo, un cobro aprobado cuya venta aún no se confirmó).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResumenCompras {
    /// Cobros que el procesador de pagos aprobó.
    pub cobros_aprobados: u64,
    /// Cobros que el procesador de pagos rechazó.
    pub cobros_rechazados: u64,
    /// Cobros de los que no se sabe el resultado (falla técnica, timeout).
    pub cobros_inciertos: u64,
    /// Ventas confirmadas, con cobro aprobado y entradas emitidas.
    pub ventas_confirmadas: u64,
    /// Entradas emitidas en las ventas confirmadas.
    pub entradas_vendidas: u64,
    /// Suma de los montos de las ventas confirmadas.
    pub recaudacion: u64,
}
