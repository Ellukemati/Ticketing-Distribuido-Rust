//! Infraestructura de red para exponer el motor de reservas mediante sockets TCP.

pub mod config_red;
pub mod modo_servidor;
pub mod puerto_clientes;
pub mod servidor_tcp_async;
pub mod servidor_tcp_pool;
pub mod sesion_cliente;
pub mod thread_pool;
pub mod worker_pool;

pub use config_red::ConfigRed;
pub use modo_servidor::ModoServidor;
pub use puerto_clientes::PuertoClientes;
pub use servidor_tcp_async::ServidorTcpAsync;
pub use servidor_tcp_pool::ServidorTcpPool;
pub use sesion_cliente::SesionCliente;
