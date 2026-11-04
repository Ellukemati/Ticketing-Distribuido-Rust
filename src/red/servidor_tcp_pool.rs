//! Servidor TCP que atiende conexiones mediante un ThreadPool bloqueante.

use crate::red::sesion_cliente::SesionCliente;
use crate::red::thread_pool::ThreadPool;
use std::io;
use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::sync::Arc;

/// Listener TCP que distribuye las conexiones entrantes entre workers fijos.
pub struct ServidorTcpPool {
    listener: TcpListener,
    pool: ThreadPool,
}

impl ServidorTcpPool {
    /// Asocia un listener a la dirección indicada y crea el pool de workers.
    pub fn nuevo(
        direccion: impl ToSocketAddrs,
        capacidad_pool: usize,
        sesion: Arc<SesionCliente>,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind(direccion)
            .map_err(|error| format!("No se pudo abrir el listener TCP: {error}"))?;
        let pool = ThreadPool::nuevo(capacidad_pool, sesion)?;
        Ok(Self { listener, pool })
    }

    /// Devuelve la dirección local asignada al listener.
    pub fn direccion_local(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Acepta conexiones indefinidamente y las encola para que las atienda el pool.
    pub fn servir(&self) -> io::Result<()> {
        for conexion in self.listener.incoming() {
            self.pool.despachar(conexion?)?;
        }
        Ok(())
    }
}
