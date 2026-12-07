//! Eventos que recibe el actor del plano de control del cluster.

use crate::cluster::mensaje_control::MensajeControl;

/// Evento que se encola hacia [`crate::cluster::NodoControl`], único dueño del estado
/// del cluster. El actor los atiende de a uno y en orden de llegada.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventoControl {
    /// Mensaje del anillo recibido por el puerto de control (o devuelto por el enlace
    /// cuando no quedan otros nodos vivos).
    Mensaje(MensajeControl),
    /// Un nodo del anillo no respondió a un envío puntual de [`crate::cluster::EnlaceSucesor`].
    SucesorCaido {
        /// Identificador del nodo que no respondió.
        id: u32,
    },
    /// Un nodo del anillo agotó el timeout de [`crate::cluster::MonitorHeartbeat`] (caída confirmada).
    MiembroCaidoHeartbeat {
        /// Identificador del nodo que dejó de responder al heartbeat.
        id: u32,
    },
    /// Un nodo antes declarado caído volvió a responder al heartbeat.
    SucesorRecuperado {
        /// Identificador del nodo que volvió a responder.
        id: u32,
    },
    /// Pide al actor que termine.
    Detener,
}
