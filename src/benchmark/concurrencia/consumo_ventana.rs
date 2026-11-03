//! Recursos que consumió el proceso durante la ventana medida.

use super::muestra_recursos::MuestraRecursos;

/// CPU, cambios de contexto y memoria durante la ventana de la corrida.
///
/// Cada dato es `None` si el sistema no permitió medirlo (por ejemplo, fuera de Linux).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ConsumoVentana {
    /// CPU total consumida por todos los hilos, en milisegundos.
    pub cpu_ms: Option<f64>,
    /// Cambios de contexto voluntarios de todos los hilos.
    pub cambios_voluntarios: Option<u64>,
    /// Cambios de contexto involuntarios de todos los hilos.
    pub cambios_involuntarios: Option<u64>,
    /// Pico de memoria residente durante la ventana, en KiB.
    pub rss_pico_kb: Option<u64>,
}

impl ConsumoVentana {
    /// Diferencia entre dos muestras, hilo por hilo, más el pico de memoria ya medido.
    ///
    /// Un hilo que no estaba en la muestra anterior (nació dentro de la ventana) cuenta
    /// completo. Uno que ya no está en la posterior terminó y su consumo no se puede leer.
    pub fn entre(
        antes: Option<&MuestraRecursos>,
        despues: Option<&MuestraRecursos>,
        rss_pico_kb: Option<u64>,
    ) -> Self {
        let (Some(antes), Some(despues)) = (antes, despues) else {
            return Self {
                rss_pico_kb,
                ..Self::default()
            };
        };

        let (mut cpu_ns, mut voluntarios, mut involuntarios) = (0u64, 0u64, 0u64);
        for (tid, ahora) in &despues.hilos {
            let (cpu, vol, invol) = match antes.hilos.get(tid) {
                Some(previo) => (
                    ahora.cpu_ns.saturating_sub(previo.cpu_ns),
                    ahora
                        .cambios_voluntarios
                        .saturating_sub(previo.cambios_voluntarios),
                    ahora
                        .cambios_involuntarios
                        .saturating_sub(previo.cambios_involuntarios),
                ),
                None => (
                    ahora.cpu_ns,
                    ahora.cambios_voluntarios,
                    ahora.cambios_involuntarios,
                ),
            };
            cpu_ns += cpu;
            voluntarios += vol;
            involuntarios += invol;
        }

        Self {
            cpu_ms: Some(cpu_ns as f64 / 1_000_000.0),
            cambios_voluntarios: Some(voluntarios),
            cambios_involuntarios: Some(involuntarios),
            rss_pico_kb,
        }
    }
}
