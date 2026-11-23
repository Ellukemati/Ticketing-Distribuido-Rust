//! Sobre NDJSON intercambiado entre nodos por el puerto de control del cluster.

use crate::persistencia::RegistroWalEvento;
use serde::{Deserialize, Serialize};

/// Mensaje que un nodo envía a otro por el puerto de control, discriminado por `control`.
///
/// Circulan mensajes del plano de control (elección Chang-Roberts por `(mejor_seq, mejor_id)`,
/// anuncio del líder y heartbeat) y de replicación/sincronización del WAL (`SyncWal`, `PedirSync`).
/// Las peticiones de los clientes viajan por el puerto de clientes, no por este canal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "control")]
pub enum MensajeControl {
    /// Token de elección Chang-Roberts que circula por el anillo.
    ///
    /// Compara primero `mejor_seq` (frescura del WAL) y usa `mejor_id` como desempate.
    Eleccion {
        /// Ronda de elección a la que pertenece el token.
        ronda: u64,
        /// Identificador del mejor candidato visto hasta el momento en esta ronda.
        mejor_id: u32,
        /// Suma de secuencias WAL (`total_seq`) del mejor candidato visto en esta ronda.
        #[serde(default)]
        mejor_seq: u64,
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
    /// Replicación de un registro del WAL desde el Líder hacia los Followers.
    SyncWal {
        /// Registro WAL a persistir en disco y aplicar en RAM.
        registro: RegistroWalEvento,
    },
    /// Solicitud de catch-up enviada por un Follower (al arrancar o cambiar de Líder).
    PedirSync {
        /// Progreso actual del Follower como pares `(evento_id, ultimo_seq)`.
        progreso: Vec<(u32, u64)>,
    },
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
            mejor_seq: 42,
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
    fn linea_sin_etiqueta_control_es_rechazada() {
        let linea = "{\"tipo\":\"SugerirAsientos\",\"evento_id\":1,\"cantidad\":3}";
        assert!(MensajeControl::desde_linea_ndjson(linea).is_err());
    }
}
