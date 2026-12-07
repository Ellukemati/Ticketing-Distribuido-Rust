//! Sobre NDJSON intercambiado entre nodos por el puerto de control del cluster.

use crate::persistencia::RegistroWalEvento;
use serde::{Deserialize, Serialize};

/// Mensaje que un nodo envía a otro por el puerto de control, discriminado por `control`.
///
/// Circulan mensajes del plano de control (`Eleccion`, `Coordinador`, `Heartbeat`), de
/// replicación/consistencia del WAL (`SyncWal`, `AvanzarCommit`, `PedirSync`) y de agregación
/// de resúmenes entre shards (`PedirResumen`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "control")]
pub enum MensajeControl {
    /// Token de elección Chang-Roberts que circula por el anillo.
    Eleccion {
        /// Ronda de elección a la que pertenece el token.
        ronda: u64,
        /// Identificador del mejor candidato visto hasta el momento en esta ronda.
        mejor_id: u32,
        /// Suma de secuencias WAL (conservado: el actor todavía desempata por frescura
        /// si alguien configura un proveedor; `nodo_backend` no lo hace).
        #[serde(default)]
        mejor_seq: u64,
        /// Nodos que ya reenviaron este token, en el orden en que se sumaron.
        ///
        /// Si el campo no viene en el JSON, se lee como lista vacía: cada nodo se
        /// agrega al propagar el token.
        #[serde(default)]
        vivos: Vec<u32>,
    },
    /// Anuncio del líder electo y de la vista `(ronda, vivos)` que recorre el anillo una vez.
    Coordinador {
        /// Ronda de elección que produjo este líder.
        ronda: u64,
        /// Identificador del nodo electo como líder global.
        lider_id: u32,
        /// Nodos vivos con los que se cerró la ronda.
        ///
        /// Si el campo no viene en el JSON, se lee como lista vacía. Esa lista no
        /// tiene quórum, así que el actor no aplica el anuncio.
        #[serde(default)]
        vivos: Vec<u32>,
    },
    /// Señal periódica de vida enviada al sucesor en el anillo.
    Heartbeat,
    /// Replicación de un registro del WAL desde el líder hacia las réplicas del grupo.
    SyncWal {
        /// Registro WAL a persistir en disco (con `epoca` para fencing e idempotencia).
        registro: RegistroWalEvento,
        /// Último `seq` comprometido por el líder: el follower solo aplica en RAM hasta aquí.
        #[serde(default)]
        commit_seq: u64,
    },
    /// Replicación en lote de registros contiguos del mismo evento (1 RTT y 1 `sync_data` por lote).
    SyncWalLote {
        /// Registros contiguos en orden ascendente de `seq` para un mismo `evento_id`.
        registros: Vec<RegistroWalEvento>,
        /// Último `seq` comprometido por el líder: el follower solo aplica en RAM hasta aquí.
        #[serde(default)]
        commit_seq: u64,
    },
    /// Anuncio de avance de `commit_seq` para que las réplicas apliquen registros ya persistidos.
    AvanzarCommit {
        /// Evento cuyo `commit_seq` avanzó.
        evento_id: u32,
        /// Época del líder emisor.
        epoca: u64,
        /// Nuevo `commit_seq` comprometido.
        commit_seq: u64,
    },
    /// Solicitud de catch-up enviada por una réplica (al arrancar, ante gap o al reincorporarse).
    PedirSync {
        /// Progreso actual de la réplica como pares `(evento_id, ultimo_seq)`.
        progreso: Vec<(u32, u64)>,
        /// Época del último registro por evento `(evento_id, epoca_ultimo)` para detectar divergencia.
        #[serde(default)]
        epocas: Vec<(u32, u64)>,
        /// Subconjunto opcional de `evento_id` que posee este nodo.
        #[serde(default)]
        eventos_filtro: Option<Vec<u32>>,
    },
    /// Consulta de resúmenes de eventos remotos para *scatter-gather* en `ListarEventos` / `Analytics`.
    PedirResumen {
        /// Identificadores de eventos cuyo resumen se solicita a este líder.
        eventos: Vec<u32>,
        /// Timestamp Unix en milisegundos para evaluar vencimientos.
        ahora: u64,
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
            vivos: vec![1, 3, 4],
        };
        let coordinador = MensajeControl::Coordinador {
            ronda: 7,
            lider_id: 3,
            vivos: vec![1, 3, 4],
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
    fn eleccion_y_coordinador_sin_vivos_se_leen_con_lista_vacia() {
        let eleccion = r#"{"control":"Eleccion","ronda":1,"mejor_id":2,"mejor_seq":4}"#;
        let coordinador = r#"{"control":"Coordinador","ronda":1,"lider_id":2}"#;
        assert_eq!(
            MensajeControl::desde_linea_ndjson(eleccion).unwrap(),
            MensajeControl::Eleccion {
                ronda: 1,
                mejor_id: 2,
                mejor_seq: 4,
                vivos: Vec::new(),
            }
        );
        assert_eq!(
            MensajeControl::desde_linea_ndjson(coordinador).unwrap(),
            MensajeControl::Coordinador {
                ronda: 1,
                lider_id: 2,
                vivos: Vec::new(),
            }
        );
    }

    #[test]
    fn linea_sin_etiqueta_control_es_rechazada() {
        let linea = "{\"tipo\":\"SugerirAsientos\",\"evento_id\":1,\"cantidad\":3}";
        assert!(MensajeControl::desde_linea_ndjson(linea).is_err());
    }

    #[test]
    fn avanzar_commit_y_pedir_resumen_conservan_campos() {
        let commit = MensajeControl::AvanzarCommit {
            evento_id: 2,
            epoca: 5,
            commit_seq: 19,
        };
        let resumen = MensajeControl::PedirResumen {
            eventos: vec![1, 3],
            ahora: 99_000,
        };
        assert_eq!(ida_y_vuelta(&commit), commit);
        assert_eq!(ida_y_vuelta(&resumen), resumen);
    }
}
