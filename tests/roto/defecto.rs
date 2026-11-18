//! Defectos de concurrencia que se pueden inyectar en `MotorReservaRoto`.

/// Defecto deliberado de un motor de prueba. Cada uno es un error clásico de concurrencia.
// Cada archivo de tests incluye este módulo y puede no usar todas las variantes.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Defecto {
    /// Control: el motor se comporta bien. Sirve para comprobar que, si un caso falla con
    /// otro defecto, la causa es el defecto y no el motor de prueba en sí.
    Ninguno,
    /// `reservar_asientos` lee una copia del evento, reserva sobre la copia y la escribe de
    /// vuelta. Dos hilos parten del mismo estado y el último en escribir pisa al otro:
    /// ambos creen haber reservado (actualización perdida, sin control de versión).
    ActualizacionPerdida,
    /// `validar_ingreso` comprueba que el ticket no se usó en una sección crítica y lo
    /// marca como usado en otra. Dos molinetes pueden pasar la comprobación a la vez
    /// (check-then-act no atómico).
    ValidarNoAtomico,
    /// `liberar_reserva` toma el lock de tickets antes que el de eventos, al revés que
    /// `confirmar_reserva`. Dos hilos pueden esperarse mutuamente (deadlock por espera
    /// circular).
    LocksInvertidos,
}
