//! Errores del subsistema de persistencia, WAL y procesamiento batch.

use std::fmt;
use std::io;
use std::sync::PoisonError;

/// Errores que pueden producirse al leer, escribir o reconstruir datos en disco.
#[derive(Debug)]
pub enum ErrorPersistencia {
    /// Fallo de entrada/salida al operar sobre archivos o directorios.
    Io(io::Error),
    /// Fallo al serializar un registro a formato NDJSON o JSON.
    Serializacion(String),
    /// Línea malformada o incompatible encontrada en un archivo de log o WAL.
    Deserializacion {
        /// Número de línea (comenzando en 1) donde ocurrió el error.
        linea: usize,
        /// Detalle técnico del fallo de parseo.
        detalle: String,
    },
    /// Un lock interno quedó envenenado porque otro hilo entró en pánico.
    LockEnvenenado,
    /// Inconsistencia en el número de secuencia o identificador de evento del WAL.
    SecuenciaInvalida {
        /// Secuencia esperada o última registrada.
        esperada: u64,
        /// Secuencia recibida en el registro.
        recibida: u64,
    },
    /// El registro no corresponde al evento gestionado por el archivo WAL.
    EventoIncompatible {
        /// Identificador de evento esperado.
        esperado: u32,
        /// Identificador de evento recibido.
        recibido: u32,
    },
    /// Error de dominio al reaplicar un registro del WAL durante la recuperación.
    Recuperacion(String),
    /// Parámetro o argumento de entrada inválido (por ejemplo en el proceso batch).
    ArgumentoInvalido(String),
    /// Registro o mensaje recibido de un líder con época inferior a la máxima vista.
    EpocaObsoleta {
        /// Época máxima ya persistida localmente.
        actual: u64,
        /// Época recibida en el mensaje rechazado.
        recibida: u64,
    },
}

impl fmt::Display for ErrorPersistencia {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "Error de I/O en persistencia: {err}"),
            Self::Serializacion(detalle) => write!(f, "Error al serializar registro: {detalle}"),
            Self::Deserializacion { linea, detalle } => {
                write!(f, "Error al deserializar línea {linea}: {detalle}")
            }
            Self::LockEnvenenado => {
                write!(f, "Lock interno de persistencia envenenado por otro hilo")
            }
            Self::SecuenciaInvalida { esperada, recibida } => write!(
                f,
                "Secuencia WAL inválida: se esperaba > {esperada}, se recibió {recibida}"
            ),
            Self::EventoIncompatible { esperado, recibido } => write!(
                f,
                "Evento WAL incompatible: el archivo es del evento #{esperado} pero llegó #{recibido}"
            ),
            Self::Recuperacion(detalle) => {
                write!(f, "Error al reconstruir estado desde WAL: {detalle}")
            }
            Self::ArgumentoInvalido(detalle) => write!(f, "Argumento inválido: {detalle}"),
            Self::EpocaObsoleta { actual, recibida } => write!(
                f,
                "Época obsoleta rechazada por fencing: recibida {recibida} < actual {actual}"
            ),
        }
    }
}

impl std::error::Error for ErrorPersistencia {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for ErrorPersistencia {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<serde_json::Error> for ErrorPersistencia {
    fn from(error: serde_json::Error) -> Self {
        Self::Serializacion(error.to_string())
    }
}

impl<T> From<PoisonError<T>> for ErrorPersistencia {
    fn from(_: PoisonError<T>) -> Self {
        Self::LockEnvenenado
    }
}
