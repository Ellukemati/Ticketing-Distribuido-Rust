//! Instantánea de la vista comprometida del plano de control.

use crate::cluster::rol_nodo::RolNodo;

/// Vista `(ronda, vivos)` que el actor publica al cerrar una elección con quórum.
///
/// Es una copia para el observador de [`crate::cluster::NodoControl`]. La fuente de
/// verdad sigue siendo [`crate::cluster::EstadoCluster`]: esta estructura no se
/// guarda aparte ni se manda por la red.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VistaControl {
    /// Ronda de elección a la que corresponde la instantánea.
    pub ronda: u64,
    /// Líder global Chang-Roberts, o `None` si esa instantánea todavía no lo tenía.
    pub lider: Option<u32>,
    /// Rol del nodo local respecto del líder global.
    pub rol: RolNodo,
    /// Nodos vivos de la instantánea, ordenados por identificador.
    pub vivos: Vec<u32>,
}

impl VistaControl {
    /// Arma una instantánea con los campos ya resueltos por el actor.
    pub fn nueva(ronda: u64, lider: Option<u32>, rol: RolNodo, vivos: Vec<u32>) -> Self {
        Self {
            ronda,
            lider,
            rol,
            vivos,
        }
    }
}
