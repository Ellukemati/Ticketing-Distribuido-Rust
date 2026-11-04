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
    /// Información de red del líder actual.
    pub lider: NodoPar,
}

impl EstadoCluster {
    /// Crea un estado estático cuyo líder es el nodo de mayor identificador.
    ///
    /// En etapas posteriores, los heartbeats y la elección Bully actualizarán
    /// `rol` y `lider` ante la caída del líder actual.
    pub fn nuevo_estatico(id_propio: u32, nodos: &[NodoPar]) -> Result<Self, String> {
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

        let lider = nodos
            .iter()
            .max_by_key(|nodo| nodo.id)
            .cloned()
            .ok_or_else(|| String::from("No se pudo determinar el líder"))?;
        let rol = if lider.id == id_propio {
            RolNodo::Lider
        } else {
            RolNodo::Replica
        };

        Ok(Self {
            id_propio,
            rol,
            lider,
        })
    }

    /// Indica si el nodo local posee actualmente el rol de líder.
    pub fn es_lider(&self) -> bool {
        self.rol == RolNodo::Lider
    }
}
