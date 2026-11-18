//! Errores al resumir un CSV de corridas.

use std::fmt;

/// Motivos por los que no se puede resumir un archivo de corridas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorResumen {
    /// No se pudo leer o escribir un archivo.
    Archivo(String),
    /// El contenido del CSV no tiene el formato esperado.
    Formato(String),
}

impl ErrorResumen {
    /// Código de salida del proceso para este error.
    pub fn codigo_salida(&self) -> u8 {
        match self {
            Self::Archivo(_) => 2,
            Self::Formato(_) => 3,
        }
    }
}

impl fmt::Display for ErrorResumen {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Archivo(detalle) => write!(f, "error de archivo: {detalle}"),
            Self::Formato(detalle) => write!(f, "formato de CSV inválido: {detalle}"),
        }
    }
}

impl std::error::Error for ErrorResumen {}
