//! Servidor TCP que atiende conexiones mediante un ThreadPool bloqueante.

use crate::constantes::TIMEOUT_DESBLOQUEO_LISTENER_MS;
use crate::red::sesion_cliente::SesionCliente;
use crate::red::thread_pool::ThreadPool;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Listener TCP que distribuye las conexiones entrantes entre workers fijos.
///
/// Se puede detener desde otro hilo con [`ServidorTcpPool::detener`]: el `accept`
/// bloqueante no tiene timeout, así que la detención activa un flag atómico y hace una
/// conexión de desbloqueo a la propia dirección para que `servir` lo revise.
pub struct ServidorTcpPool {
    listener: TcpListener,
    pool: ThreadPool,
    detenido: AtomicBool,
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
        Ok(Self {
            listener,
            pool,
            detenido: AtomicBool::new(false),
        })
    }

    /// Devuelve la dirección local asignada al listener.
    pub fn direccion_local(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Acepta conexiones y las encola para que las atienda el pool, hasta que se llame
    /// a [`ServidorTcpPool::detener`].
    ///
    /// La conexión aceptada después de la detención (la de desbloqueo, o la de un
    /// cliente que llegó en ese momento) se cierra sin atenderse. Las que ya estaban en
    /// el pool siguen atendiéndose hasta que el cliente las cierre.
    pub fn servir(&self) -> io::Result<()> {
        for conexion in self.listener.incoming() {
            if self.detenido.load(Ordering::Acquire) {
                break;
            }
            self.pool.despachar(conexion?)?;
        }
        Ok(())
    }

    /// Pide a `servir` que deje de aceptar conexiones y lo desbloquea.
    ///
    /// Se puede llamar más de una vez: cada llamada repite la conexión de desbloqueo,
    /// por si la anterior falló. El listener se cierra recién cuando se descarta el
    /// servidor.
    pub fn detener(&self) -> io::Result<()> {
        self.detenido.store(true, Ordering::Release);
        let direccion = direccion_desbloqueo(self.listener.local_addr()?);
        let timeout = Duration::from_millis(TIMEOUT_DESBLOQUEO_LISTENER_MS);
        TcpStream::connect_timeout(&direccion, timeout).map(drop)
    }
}

/// Dirección a la que conectarse para desbloquear el `accept` del listener.
///
/// Un listener asociado a la dirección no especificada (`0.0.0.0` o `::`) acepta por
/// loopback, que es el destino más portable para la conexión.
fn direccion_desbloqueo(local: SocketAddr) -> SocketAddr {
    let ip = match local.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    SocketAddr::new(ip, local.port())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direccion_no_especificada_se_desbloquea_por_loopback() {
        let v4: SocketAddr = "0.0.0.0:8080".parse().unwrap();
        let v6: SocketAddr = "[::]:8080".parse().unwrap();
        assert_eq!(direccion_desbloqueo(v4), "127.0.0.1:8080".parse().unwrap());
        assert_eq!(direccion_desbloqueo(v6), "[::1]:8080".parse().unwrap());
    }

    #[test]
    fn direccion_concreta_se_conserva() {
        let local: SocketAddr = "192.168.0.10:9000".parse().unwrap();
        assert_eq!(direccion_desbloqueo(local), local);
    }
}
