//! Pool de workers para atender conexiones TCP con I/O bloqueante.

use crate::red::sesion_cliente::SesionCliente;
use crate::red::worker_pool::WorkerPool;
use std::io;
use std::net::TcpStream;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};

/// Cola de conexiones y conjunto fijo de workers bloqueantes.
pub struct ThreadPool {
    emisor: Sender<TcpStream>,
    _workers: Vec<WorkerPool>,
}

impl ThreadPool {
    /// Crea un pool con la cantidad indicada de workers que comparten una sesión.
    pub fn nuevo(capacidad: usize, sesion: Arc<SesionCliente>) -> Result<Self, String> {
        if capacidad == 0 {
            return Err(String::from(
                "La capacidad del ThreadPool debe ser mayor que cero",
            ));
        }

        let (emisor, receptor) = mpsc::channel();
        let receptor = Arc::new(Mutex::new(receptor));
        let mut workers = Vec::with_capacity(capacidad);

        for _ in 0..capacidad {
            workers.push(WorkerPool::nuevo(
                Arc::clone(&receptor),
                Arc::clone(&sesion),
            ));
        }

        Ok(Self {
            emisor,
            _workers: workers,
        })
    }

    /// Encola una conexión para que la atienda el próximo worker disponible.
    pub fn despachar(&self, conexion: TcpStream) -> io::Result<()> {
        self.emisor.send(conexion).map_err(|_| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "Todos los workers del ThreadPool finalizaron",
            )
        })
    }
}
