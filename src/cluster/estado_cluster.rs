//! Estado compartido del rol local y del líder conocido en el cluster.

use crate::cluster::nodo_par::NodoPar;
use crate::cluster::rol_nodo::RolNodo;
use std::collections::HashSet;

/// Estado de pertenencia de un nodo al cluster líder-seguidor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EstadoCluster {
    /// Identificador del proceso nodo_backend local.
    pub id_propio: u32,
    /// Rol actual del nodo local.
    pub rol: RolNodo,
    /// Identificador del líder actual, o `None` mientras no haya terminado una elección.
    pub lider: Option<u32>,
}

impl EstadoCluster {
    /// Crea el estado inicial de un nodo: sin líder conocido y con rol pasivo.
    ///
    /// Falla si no hay nodos configurados, si un identificador se repite o si el
    /// nodo local no figura entre los pares.
    pub fn nuevo(id_propio: u32, nodos: &[NodoPar]) -> Result<Self, String> {
        if nodos.is_empty() {
            return Err(String::from(
                "No se puede crear un cluster sin nodos configurados",
            ));
        }

        let mut ids = HashSet::with_capacity(nodos.len());
        for nodo in nodos {
            if !ids.insert(nodo.id) {
                return Err(format!(
                    "El nodo #{} está configurado más de una vez",
                    nodo.id
                ));
            }
        }

        if !ids.contains(&id_propio) {
            return Err(format!(
                "El nodo local #{id_propio} no figura entre los pares del cluster"
            ));
        }

        Ok(Self {
            id_propio,
            rol: RolNodo::Replica,
            lider: None,
        })
    }

    /// Indica si el nodo local posee actualmente el rol de líder.
    pub fn es_lider(&self) -> bool {
        self.rol == RolNodo::Lider
    }
}
