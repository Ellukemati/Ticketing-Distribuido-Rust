//! Estructura JSON con el estado de un nodo dentro del cluster.

use serde::{Deserialize, Serialize};

/// Respuesta de un nodo a la consulta de estado: quién es y a quién reconoce como líder.
///
/// La contesta cualquier nodo, sea o no el líder: sirve para saber a quién hablarle sin tener
/// que hacer una operación de negocio.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EstadoNodoJson {
    /// Identificador del nodo que responde, o `None` si corre como instancia única.
    pub nodo_id: Option<u32>,
    /// Indica si este nodo es hoy el líder y, por lo tanto, atiende las operaciones.
    pub es_lider: bool,
    /// Identificador del líder que conoce este nodo, o `None` si todavía no hay uno elegido.
    pub lider_id: Option<u32>,
    /// Dirección `host:puerto` donde el líder atiende clientes, si se conoce.
    pub direccion_lider: Option<String>,
}

impl EstadoNodoJson {
    /// Construye el estado de un nodo.
    pub fn nuevo(
        nodo_id: Option<u32>,
        es_lider: bool,
        lider_id: Option<u32>,
        direccion_lider: Option<String>,
    ) -> Self {
        Self {
            nodo_id,
            es_lider,
            lider_id,
            direccion_lider,
        }
    }
}
