//! Tipos de coordinación para el cluster líder-seguidor.

pub mod estado_cluster;
pub mod mensaje_control;
pub mod nodo_par;
pub mod respuesta_control;
pub mod rol_nodo;

pub use estado_cluster::EstadoCluster;
pub use mensaje_control::MensajeControl;
pub use nodo_par::NodoPar;
pub use respuesta_control::RespuestaControl;
pub use rol_nodo::RolNodo;
