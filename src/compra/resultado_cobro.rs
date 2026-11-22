//! Resultado de un intento de cobro contra el procesador de pagos.

/// Lo que el orquestador necesita saber de un cobro para decidir qué hacer con la reserva.
///
/// Son tres casos y no dos porque un cobro puede terminar sin que se sepa si se
/// efectuó (por ejemplo, si el procesador no responde a tiempo). Ese caso no se
/// puede tratar como un rechazo: liberar los asientos de un pago que sí se cobró
/// dejaría un cobro sin entrada.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultadoCobro {
    /// El procesador confirmó el cobro: corresponde vender los asientos.
    Aprobado,
    /// El procesador rechazó el cobro (por ejemplo, fondos insuficientes).
    ///
    /// No se cobró nada: corresponde liberar los asientos.
    Rechazado {
        /// Motivo informado por el procesador.
        motivo: String,
    },
    /// No se sabe si el cobro se efectuó: falla técnica, timeout o corte de la conexión.
    ///
    /// El orquestador no debe liberar los asientos ni venderlos hasta resolverlo.
    Incierto {
        /// Descripción de lo que falló.
        motivo: String,
    },
}
