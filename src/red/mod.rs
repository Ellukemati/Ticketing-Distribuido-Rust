//! Infraestructura de red para exponer el motor de reservas mediante sockets TCP.

pub mod cliente_analytics;
pub mod config_red;
pub mod modo_servidor;
pub mod motor_recuperado;
pub mod servidor_tcp_async;
pub mod servidor_tcp_pool;
pub mod sesion_cliente;
pub mod thread_pool;
pub mod worker_pool;

pub use cliente_analytics::ClienteAnalytics;
pub use config_red::ConfigRed;
pub use modo_servidor::ModoServidor;
pub use motor_recuperado::MotorRecuperado;
pub use servidor_tcp_async::ServidorTcpAsync;
pub use servidor_tcp_pool::ServidorTcpPool;
pub use sesion_cliente::SesionCliente;
