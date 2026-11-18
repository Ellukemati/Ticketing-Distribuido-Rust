//! Errores del benchmark de concurrencia.

use crate::dominio::error_reserva::ErrorReserva;
use std::fmt;

/// Motivos por los que una corrida del benchmark no produce un resultado válido.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorBenchmark {
    /// Los argumentos de la línea de comandos son inválidos.
    Argumentos(String),
    /// El motor falló al preparar la corrida (crear eventos o hacer la preventa).
    Motor(ErrorReserva),
    /// Al terminar, el estado del motor o las respuestas violan una invariante de consistencia.
    InvariantesRotos(String),
    /// La corrida no mide lo que debería (por ejemplo, el evento se agotó) o un hilo falló.
    CorridaInvalida(String),
}

impl ErrorBenchmark {
    /// Código de salida del proceso para este error.
    pub fn codigo_salida(&self) -> u8 {
        match self {
            Self::Argumentos(_) => 2,
            Self::Motor(_) => 3,
            Self::InvariantesRotos(_) => 4,
            Self::CorridaInvalida(_) => 5,
        }
    }
}

impl fmt::Display for ErrorBenchmark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Argumentos(detalle) => write!(f, "argumentos inválidos: {detalle}"),
            Self::Motor(error) => write!(f, "el motor falló al preparar la corrida: {error}"),
            Self::InvariantesRotos(detalle) => {
                write!(f, "invariantes de consistencia rotas: {detalle}")
            }
            Self::CorridaInvalida(detalle) => write!(f, "corrida inválida: {detalle}"),
        }
    }
}

impl std::error::Error for ErrorBenchmark {}

impl From<ErrorReserva> for ErrorBenchmark {
    fn from(error: ErrorReserva) -> Self {
        Self::Motor(error)
    }
}
