//! Tipos de coordinación para el cluster líder-seguidor.

pub mod aplicador_wal;
pub mod conexion_control;
mod coordinador_orden_replicacion;
pub mod enlace_sucesor;
pub mod estado_cluster;
pub mod evento_control;
pub mod mensaje_control;
pub mod monitor_heartbeat;
pub mod nodo_control;
pub mod nodo_par;
pub mod replicador_cluster;
pub mod respuesta_control;
pub mod rol_nodo;
pub mod servidor_control;
pub mod sincronizador_wal;
mod tipo_trabajo_replicacion;
mod trabajo_replicacion;
pub mod ubicacion_shard;
pub mod vista_control;

pub use aplicador_wal::AplicadorWal;
pub use enlace_sucesor::EnlaceSucesor;
pub use estado_cluster::EstadoCluster;
pub use evento_control::EventoControl;
pub use mensaje_control::MensajeControl;
pub use monitor_heartbeat::MonitorHeartbeat;
pub use nodo_control::NodoControl;
pub use nodo_par::NodoPar;
pub use replicador_cluster::ReplicadorCluster;
pub use respuesta_control::RespuestaControl;
pub use rol_nodo::RolNodo;
pub use servidor_control::ServidorControl;
pub use sincronizador_wal::SincronizadorWal;
pub use ubicacion_shard::UbicacionShard;
pub use vista_control::VistaControl;
