//! Entidad que representa una butaca o ubicación en el estadio.

use crate::dominio::estado_asiento::EstadoAsiento;
use serde::{Deserialize, Serialize};

/// Asiento identificado por número global, fila y columna dentro del recinto.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Asiento {
    /// Identificador numérico único dentro del evento (1..N).
    pub id: u32,
    /// Fila dentro del recinto.
    pub fila: u32,
    /// Número de butaca dentro de la fila.
    pub columna: u32,
    /// Estado actual de disponibilidad.
    pub estado: EstadoAsiento,
}

impl Asiento {
    /// Crea un nuevo asiento en estado Libre.
    pub fn nuevo(id: u32, fila: u32, columna: u32) -> Self {
        Self {
            id,
            fila,
            columna,
            estado: EstadoAsiento::Libre,
        }
    }

    /// Retorna `true` si el asiento está libre para sugerir o reservar.
    pub fn esta_libre(&self) -> bool {
        matches!(self.estado, EstadoAsiento::Libre)
    }
}
