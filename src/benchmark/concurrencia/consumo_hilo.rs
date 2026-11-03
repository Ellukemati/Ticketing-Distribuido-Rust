//! Lo que consumió un hilo desde que nació.

/// Consumo acumulado de un hilo del sistema operativo, leído de `/proc/self/task/<tid>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumoHilo {
    /// Tiempo que el hilo estuvo ejecutándose en una CPU, en nanosegundos.
    pub cpu_ns: u64,
    /// Veces que el hilo cedió la CPU porque tuvo que esperar (un lock, un canal, un `join`).
    pub cambios_voluntarios: u64,
    /// Veces que el sistema le quitó la CPU al hilo porque se le acabó el turno.
    pub cambios_involuntarios: u64,
}
