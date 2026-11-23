//! Sobre NDJSON con el que un nodo contesta un [`crate::cluster::MensajeControl`].

use serde::{Deserialize, Serialize};

/// Respuesta por el puerto de control, discriminada por `control`.
///
/// El plano de control solo confirma recepción: `Eleccion`, `Coordinador` y `Heartbeat`
/// se contestan con `Ack`. Las peticiones de los clientes no pasan por este canal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "control")]
pub enum RespuestaControl {
    /// Confirmación de recepción de un mensaje de elección, coordinador o heartbeat.
    Ack,
}

impl RespuestaControl {
    /// Serializa la respuesta como una línea NDJSON terminada en `\n`.
    pub fn a_linea_ndjson(&self) -> serde_json::Result<String> {
        let mut linea = serde_json::to_string(self)?;
        linea.push('\n');
        Ok(linea)
    }

    /// Deserializa una respuesta desde una línea NDJSON, ignorando el salto de línea final.
    pub fn desde_linea_ndjson(linea: &str) -> serde_json::Result<Self> {
        serde_json::from_str(linea.trim_end())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ida_y_vuelta(respuesta: &RespuestaControl) -> RespuestaControl {
        let linea = respuesta.a_linea_ndjson().unwrap();
        assert!(linea.ends_with('\n'));
        assert_eq!(linea.matches('\n').count(), 1);
        RespuestaControl::desde_linea_ndjson(&linea).unwrap()
    }

    #[test]
    fn ack_se_serializa_solo_con_la_etiqueta() {
        let linea = RespuestaControl::Ack.a_linea_ndjson().unwrap();
        assert_eq!(linea, "{\"control\":\"Ack\"}\n");
        assert_eq!(ida_y_vuelta(&RespuestaControl::Ack), RespuestaControl::Ack);
    }
}
