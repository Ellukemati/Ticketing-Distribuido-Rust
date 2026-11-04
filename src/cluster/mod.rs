//! Tipos de coordinación para el cluster líder-seguidor.

pub mod estado_cluster;
pub mod nodo_par;
pub mod rol_nodo;

pub use estado_cluster::EstadoCluster;
pub use nodo_par::NodoPar;
pub use rol_nodo::RolNodo;
