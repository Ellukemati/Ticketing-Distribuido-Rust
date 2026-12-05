//! Entidad que representa una butaca o ubicación en el estadio.

use crate::dominio::estado_asiento::EstadoAsiento;
use serde::{Deserialize, Serialize};

/// Asiento identificado por número global, fila y columna dentro del recinto.
///
/// El estado solo puede cambiarse desde el propio crate (a través de
/// [`Evento`](crate::dominio::Evento)); desde afuera es de solo lectura.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Asiento {
    /// Identificador numérico único dentro del evento (1..N).
    pub id: u32,
    /// Fila dentro del recinto.
    pub fila: u32,
    /// Número de butaca dentro de la fila.
    pub columna: u32,
    pub(crate) estado: EstadoAsiento,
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

    /// Estado actual del asiento, tal cual está almacenado.
    pub fn estado(&self) -> &EstadoAsiento {
        &self.estado
    }

    /// Retorna `true` si el asiento puede sugerirse o reservarse en el instante `ahora`.
    ///
    /// Un asiento `Reservado` cuya reserva ya venció (`vence <= ahora`) cuenta como libre.
    /// Los asientos en estado tentativo (`PendienteReserva`, `Confirmando`, `Liberando`) o
    /// `Vendido` nunca cuentan como libres.
    pub fn esta_libre(&self, ahora: u64) -> bool {
        match self.estado {
            EstadoAsiento::Libre => true,
            EstadoAsiento::Reservado { vence, .. } => vence <= ahora,
            EstadoAsiento::PendienteReserva { .. }
            | EstadoAsiento::Confirmando { .. }
            | EstadoAsiento::Liberando { .. }
            | EstadoAsiento::Vendido { .. } => false,
        }
    }
}
