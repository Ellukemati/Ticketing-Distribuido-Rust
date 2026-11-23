//! Infraestructura de red para exponer el motor de reservas mediante sockets TCP.

pub mod config_red;
pub mod servidor_tcp_async;
pub mod sesion_cliente;

pub use config_red::ConfigRed;
pub use servidor_tcp_async::ServidorTcpAsync;
pub use sesion_cliente::SesionCliente;
