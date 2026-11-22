//! Estado compartido del rol local, la membresía y el líder conocido en el cluster.

use crate::cluster::nodo_par::NodoPar;
use crate::cluster::rol_nodo::RolNodo;
use std::collections::BTreeMap;

/// Estado de pertenencia de un nodo al cluster en anillo líder-seguidor.
///
/// El anillo lógico se arma ordenando a los miembros por identificador
/// ascendente; el sucesor del último es el primero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EstadoCluster {
    /// Identificador del proceso nodo_backend local.
    pub id_propio: u32,
    /// Rol actual del nodo local.
    pub rol: RolNodo,
    /// Miembros del cluster indexados por identificador, incluido el nodo local.
    pub miembros: BTreeMap<u32, NodoPar>,
    /// Identificador del líder actual, o `None` mientras no haya terminado una elección.
    pub lider: Option<u32>,
    /// Ronda de elección más reciente aceptada; descarta mensajes de rondas viejas.
    pub ronda: u64,
}

impl EstadoCluster {
    /// Crea el estado inicial de un nodo: sin líder conocido, ronda cero y rol `Seguidor`.
    /// Falla si no hay nodos configurados, si un identificador se repite o si el
    /// nodo local no figura entre los pares.
    pub fn nuevo(id_propio: u32, nodos: &[NodoPar]) -> Result<Self, String> {
        if nodos.is_empty() {
            return Err(String::from(
                "No se puede crear un cluster sin nodos configurados",
            ));
        }

        let mut miembros = BTreeMap::new();
        for nodo in nodos {
            if miembros.insert(nodo.id, nodo.clone()).is_some() {
                return Err(format!(
                    "El nodo #{} está configurado más de una vez",
                    nodo.id
                ));
            }
        }

        if !miembros.contains_key(&id_propio) {
            return Err(format!(
                "El nodo local #{id_propio} no figura entre los pares del cluster"
            ));
        }

        Ok(Self {
            id_propio,
            rol: RolNodo::Seguidor,
            miembros,
            lider: None,
            ronda: 0,
        })
    }

    /// Indica si el nodo local posee actualmente el rol de líder.
    pub fn es_lider(&self) -> bool {
        self.rol == RolNodo::Lider
    }

    /// Devuelve el nodo que sigue al local en el anillo.
    /// Es el miembro con el menor identificador mayor al propio o, si no lo hay,
    /// el de menor identificador. En un cluster de un solo nodo es el propio nodo.
    pub fn sucesor(&self) -> &NodoPar {
        self.miembros
            .range(self.id_propio.saturating_add(1)..)
            .chain(self.miembros.range(..=self.id_propio))
            .map(|(_, nodo)| nodo)
            .find(|nodo| nodo.id != self.id_propio)
            .unwrap_or_else(|| self.nodo_propio())
    }

    /// Devuelve los demás miembros en el orden del anillo, empezando por el sucesor.
    /// Permite saltear nodos caídos: si el sucesor no responde se intenta con el
    /// siguiente, hasta dar la vuelta completa sin incluir al nodo local.
    pub fn orden_reintento(&self) -> Vec<&NodoPar> {
        self.miembros
            .range(self.id_propio.saturating_add(1)..)
            .chain(self.miembros.range(..self.id_propio))
            .map(|(_, nodo)| nodo)
            .collect()
    }

    /// Aplica el anuncio `Coordinador` de una elección y actualiza el rol local.
    /// Devuelve `false` sin modificar el estado si la ronda es anterior a la
    /// aceptada o si el líder anunciado no pertenece al cluster.
    pub fn aplicar_coordinador(&mut self, ronda: u64, lider_id: u32) -> bool {
        if ronda < self.ronda || !self.miembros.contains_key(&lider_id) {
            return false;
        }

        self.ronda = ronda;
        self.lider = Some(lider_id);
        self.rol = if lider_id == self.id_propio {
            RolNodo::Lider
        } else {
            RolNodo::Seguidor
        };
        true
    }

    /// Devuelve la dirección del puerto de control del líder, si hay uno conocido.
    pub fn direccion_control_lider(&self) -> Option<String> {
        self.lider
            .and_then(|id| self.miembros.get(&id))
            .map(NodoPar::direccion_cluster)
    }

    /// Devuelve las direcciones de clientes de todos los miembros salvo el líder.
    ///
    /// Mientras no haya líder conocido se incluyen todos los miembros.
    pub fn direcciones_clientes_seguidores(&self) -> Vec<String> {
        self.miembros
            .values()
            .filter(|nodo| Some(nodo.id) != self.lider)
            .map(NodoPar::direccion_clientes)
            .collect()
    }

    /// Devuelve la información de red del nodo local.
    fn nodo_propio(&self) -> &NodoPar {
        &self.miembros[&self.id_propio]
    }
}
