//! Variante de motor que se mide.

use super::error_benchmark::ErrorBenchmark;

/// Qué se mide en una corrida.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Variante {
    /// `MotorMutex`: un `Mutex` por evento.
    Mutex,
    /// `MotorMpsc`: un hilo dueño por evento con canales `mpsc`.
    Mpsc,
    /// Línea base: `EstadoEvento` en un solo hilo, sin sincronización.
    Referencia,
}

impl Variante {
    /// Interpreta el texto de la línea de comandos (`mutex`, `mpsc` o `referencia`).
    pub fn desde_texto(texto: &str) -> Result<Self, ErrorBenchmark> {
        match texto {
            "mutex" => Ok(Self::Mutex),
            "mpsc" => Ok(Self::Mpsc),
            "referencia" => Ok(Self::Referencia),
            otra => Err(ErrorBenchmark::Argumentos(format!(
                "variante desconocida: {otra} (se esperaba mutex, mpsc o referencia)"
            ))),
        }
    }

    /// Nombre con el que aparece en el CSV y en los argumentos.
    pub fn nombre(&self) -> &'static str {
        match self {
            Self::Mutex => "mutex",
            Self::Mpsc => "mpsc",
            Self::Referencia => "referencia",
        }
    }
}
