//! Sobre NDJSON intercambiado entre nodos por el puerto de control del cluster.

use crate::protocolo::SolicitudCliente;
use serde::{Deserialize, Serialize};

/// Mensaje que un nodo envía a otro por el puerto de control, discriminado por `control`.
///
/// Se usa `control` como etiqueta porque [`SolicitudCliente`] ya ocupa `tipo`; así una
/// operación reenviada viaja plana en una única línea, por ejemplo:
/// `{"control":"Operacion","tipo":"SugerirAsientos","evento_id":1,"cantidad":3}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "control")]
pub enum MensajeControl {
    /// Token de elección Chang-Roberts que circula por el anillo.
    Eleccion {
        /// Ronda de elección a la que pertenece el token.
        ronda: u64,
        /// Mayor identificador visto hasta el momento en esta ronda.
        mejor_id: u32,
    },
    /// Anuncio del líder electo que recorre el anillo una vez.
    Coordinador {
        /// Ronda de elección que produjo este líder.
        ronda: u64,
        /// Identificador del nodo electo como líder.
        lider_id: u32,
    },
    /// Señal periódica de vida enviada al sucesor en el anillo.
    Heartbeat,
    /// Operación de un cliente que un seguidor reenvía al líder.
    Operacion(SolicitudCliente),
}

impl MensajeControl {
    /// Serializa el mensaje como una línea NDJSON terminada en `\n`.
    pub fn a_linea_ndjson(&self) -> serde_json::Result<String> {
        let mut linea = serde_json::to_string(self)?;
        linea.push('\n');
        Ok(linea)
    }

    /// Deserializa un mensaje desde una línea NDJSON, ignorando el salto de línea final.
    pub fn desde_linea_ndjson(linea: &str) -> serde_json::Result<Self> {
        serde_json::from_str(linea.trim_end())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocolo::SugerirRequestJson;

    fn ida_y_vuelta(mensaje: &MensajeControl) -> MensajeControl {
        let linea = mensaje.a_linea_ndjson().unwrap();
        assert!(linea.ends_with('\n'));
        assert_eq!(linea.matches('\n').count(), 1);
        MensajeControl::desde_linea_ndjson(&linea).unwrap()
    }

    #[test]
    fn eleccion_y_coordinador_conservan_sus_campos() {
        let eleccion = MensajeControl::Eleccion {
            ronda: 7,
            mejor_id: 3,
        };
        let coordinador = MensajeControl::Coordinador {
            ronda: 7,
            lider_id: 3,
        };
        assert_eq!(ida_y_vuelta(&eleccion), eleccion);
        assert_eq!(ida_y_vuelta(&coordinador), coordinador);
    }

    #[test]
    fn heartbeat_se_serializa_solo_con_la_etiqueta() {
        let linea = MensajeControl::Heartbeat.a_linea_ndjson().unwrap();
        assert_eq!(linea, "{\"control\":\"Heartbeat\"}\n");
        assert_eq!(
            ida_y_vuelta(&MensajeControl::Heartbeat),
            MensajeControl::Heartbeat
        );
    }

    #[test]
    fn operacion_viaja_plana_con_ambas_etiquetas() {
        let mensaje = MensajeControl::Operacion(SolicitudCliente::SugerirAsientos(
            SugerirRequestJson::nuevo(1, 3),
        ));
        let linea = mensaje.a_linea_ndjson().unwrap();
        assert!(linea.contains("\"control\":\"Operacion\""));
        assert!(linea.contains("\"tipo\":\"SugerirAsientos\""));
        assert_eq!(ida_y_vuelta(&mensaje), mensaje);
    }

    #[test]
    fn linea_sin_etiqueta_control_es_rechazada() {
        let linea = "{\"tipo\":\"SugerirAsientos\",\"evento_id\":1,\"cantidad\":3}";
        assert!(MensajeControl::desde_linea_ndjson(linea).is_err());
    }
}
