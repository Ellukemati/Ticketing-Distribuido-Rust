//! Estructura de solicitud para el envío de entradas digitales por correo.

use serde::{Deserialize, Serialize};

/// Carga de datos transmitida al servicio Mock de Mails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SolicitudMailJson {
    /// Dirección de correo del comprador.
    pub email_destino: String,
    /// Identificador del evento asociado.
    pub evento_id: u32,
    /// Asientos adquiridos.
    pub asientos: Vec<u32>,
    /// Códigos de tickets emitidos para acceso.
    pub tickets_ids: Vec<String>,
}

impl SolicitudMailJson {
    /// Construye una nueva solicitud de despacho de correo.
    pub fn nuevo(
        email_destino: impl Into<String>,
        evento_id: u32,
        asientos: Vec<u32>,
        tickets_ids: Vec<String>,
    ) -> Self {
        Self {
            email_destino: email_destino.into(),
            evento_id,
            asientos,
            tickets_ids,
        }
    }
}
