//! Sobre NDJSON con el que un nodo contesta un [`crate::cluster::MensajeControl`].

use crate::protocolo::RespuestaServidor;
use serde::{Deserialize, Serialize};

/// Respuesta por el puerto de control, discriminada por `control`.
///
/// Se usa `control` como etiqueta porque [`RespuestaServidor`] ya ocupa `tipo`; así el
/// resultado de una operación viaja plano en una única línea, por ejemplo:
/// `{"control":"Resultado","tipo":"AsientosSugeridos","evento_id":1,"asientos_sugeridos":[1,2,3]}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "control")]
pub enum RespuestaControl {
    /// Resultado que el líder obtuvo al ejecutar una operación reenviada.
    Resultado(RespuestaServidor),
    /// El destinatario no es el líder; indica a quién reintentar si lo conoce.
    NoSoyLider {
        /// Identificador del líder conocido, o `None` si hay una elección en curso.
        lider_id: Option<u32>,
    },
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
    use crate::protocolo::SugerirResponseJson;

    fn ida_y_vuelta(respuesta: &RespuestaControl) -> RespuestaControl {
        let linea = respuesta.a_linea_ndjson().unwrap();
        assert!(linea.ends_with('\n'));
        assert_eq!(linea.matches('\n').count(), 1);
        RespuestaControl::desde_linea_ndjson(&linea).unwrap()
    }

    #[test]
    fn resultado_viaja_plano_con_ambas_etiquetas() {
        let respuesta = RespuestaControl::Resultado(RespuestaServidor::AsientosSugeridos(
            SugerirResponseJson::nuevo(1, vec![1, 2, 3]),
        ));
        let linea = respuesta.a_linea_ndjson().unwrap();
        assert!(linea.contains("\"control\":\"Resultado\""));
        assert!(linea.contains("\"tipo\":\"AsientosSugeridos\""));
        assert_eq!(ida_y_vuelta(&respuesta), respuesta);
    }

    #[test]
    fn resultado_de_error_conserva_el_mensaje() {
        let respuesta = RespuestaControl::Resultado(RespuestaServidor::error("evento inexistente"));
        assert_eq!(ida_y_vuelta(&respuesta), respuesta);
    }

    #[test]
    fn no_soy_lider_admite_lider_conocido_o_desconocido() {
        let conocido = RespuestaControl::NoSoyLider { lider_id: Some(2) };
        let desconocido = RespuestaControl::NoSoyLider { lider_id: None };
        assert_eq!(ida_y_vuelta(&conocido), conocido);
        assert_eq!(ida_y_vuelta(&desconocido), desconocido);
    }

    #[test]
    fn ack_se_serializa_solo_con_la_etiqueta() {
        let linea = RespuestaControl::Ack.a_linea_ndjson().unwrap();
        assert_eq!(linea, "{\"control\":\"Ack\"}\n");
        assert_eq!(ida_y_vuelta(&RespuestaControl::Ack), RespuestaControl::Ack);
    }
}
