//! Estructura JSON para la solicitud de reserva y compra de asientos.

use serde::{Deserialize, Serialize};

/// Solicitud enviada para reservar e iniciar la compra de asientos específicos.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservarRequestJson {
    /// Identificador numérico del evento.
    pub evento_id: u32,
    /// Asientos que se desean reservar de manera atómica.
    pub asientos: Vec<u32>,
    /// Identificador del cliente solicitante.
    pub cliente_id: u32,
    /// Correo al que se envían las entradas una vez confirmada la compra.
    ///
    /// Es opcional para que los clientes que no lo mandan sigan funcionando: sin email
    /// la compra se hace igual, pero no se envía ningún mail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
}

impl ReservarRequestJson {
    /// Construye una nueva solicitud de reserva, sin email.
    pub fn nuevo(evento_id: u32, asientos: Vec<u32>, cliente_id: u32) -> Self {
        Self {
            evento_id,
            asientos,
            cliente_id,
            email: None,
        }
    }

    /// Indica el correo al que se enviarán las entradas.
    pub fn con_email(mut self, email: impl Into<String>) -> Self {
        self.email = Some(email.into());
        self
    }
}
