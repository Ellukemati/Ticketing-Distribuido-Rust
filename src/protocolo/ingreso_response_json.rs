//! Estructura JSON para la respuesta de validación en molinetes.

use serde::{Deserialize, Serialize};

/// Respuesta enviada al molinete indicando si habilita el giro o deniega el paso.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngresoResponseJson {
    /// Indica si el ticket es válido y el ingreso fue permitido.
    pub permitido: bool,
    /// Motivo descriptivo en caso de denegación (ej. ya consumido, evento incorrecto).
    pub motivo: String,
}

impl IngresoResponseJson {
    /// Construye una respuesta de acceso concedido.
    pub fn concedido() -> Self {
        Self {
            permitido: true,
            motivo: String::from("Acceso autorizado"),
        }
    }

    /// Construye una respuesta de acceso denegado indicando el motivo.
    pub fn denegado(motivo: impl Into<String>) -> Self {
        Self {
            permitido: false,
            motivo: motivo.into(),
        }
    }
}
