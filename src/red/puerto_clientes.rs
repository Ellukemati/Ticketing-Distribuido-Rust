//! Puerto de clientes que se abre o se cierra según el rol del nodo en el cluster.

use crate::cluster::RolNodo;
use crate::red::servidor_tcp_pool::ServidorTcpPool;
use crate::red::sesion_cliente::SesionCliente;
use std::net::SocketAddr;
use std::sync::Arc;
use std::thread::{self, JoinHandle};

/// Servidor abierto y el hilo que ejecuta su `servir`.
type ServidorActivo = (Arc<ServidorTcpPool>, JoinHandle<()>);

/// Listener de clientes de un nodo del cluster: abierto si el nodo es seguidor y
/// cerrado si es líder (el líder solo atiende el puerto de control).
///
/// Está pensado para que lo posea el observador de rol de
/// [`NodoControl`](crate::cluster::NodoControl), que lo usa desde un único hilo; por eso
/// no necesita sincronización propia. Abrir y cerrar son operaciones locales y cortas:
/// asociar un socket, o detener el servidor y esperar a que su hilo de `accept` termine.
///
/// Al cerrar, las conexiones que ya estaban en el pool se siguen atendiendo hasta que
/// el cliente las cierre; el puerto deja de aceptar conexiones nuevas.
pub struct PuertoClientes {
    direccion: String,
    capacidad_pool: usize,
    sesion: Arc<SesionCliente>,
    activo: Option<ServidorActivo>,
}

impl PuertoClientes {
    /// Crea el puerto cerrado. `direccion` es la que se asocia cada vez que se abre.
    pub fn nuevo(
        direccion: impl Into<String>,
        capacidad_pool: usize,
        sesion: Arc<SesionCliente>,
    ) -> Self {
        Self {
            direccion: direccion.into(),
            capacidad_pool,
            sesion,
            activo: None,
        }
    }

    /// Abre o cierra el puerto según el rol: abierto para `Seguidor`, cerrado para
    /// `Lider`. Es idempotente.
    pub fn aplicar_rol(&mut self, rol: RolNodo) -> Result<(), String> {
        match rol {
            RolNodo::Seguidor => self.abrir().map(drop),
            RolNodo::Lider => self.cerrar(),
        }
    }

    /// Abre el listener y lanza su hilo de `accept`. Si ya estaba abierto no hace nada.
    ///
    /// Devuelve la dirección local, útil cuando se pidió el puerto `0`. Si el hilo de un
    /// servidor anterior terminó por un error, lo descarta y abre uno nuevo.
    pub fn abrir(&mut self) -> Result<SocketAddr, String> {
        if let Some((servidor, hilo)) = &self.activo {
            if !hilo.is_finished() {
                return servidor
                    .direccion_local()
                    .map_err(|error| format!("Dirección del puerto de clientes: {error}"));
            }
        }
        if let Some((_, hilo)) = self.activo.take() {
            let _ = hilo.join();
        }

        let servidor = Arc::new(ServidorTcpPool::nuevo(
            self.direccion.as_str(),
            self.capacidad_pool,
            Arc::clone(&self.sesion),
        )?);
        let local = servidor
            .direccion_local()
            .map_err(|error| format!("Dirección del puerto de clientes: {error}"))?;
        let hilo = {
            let servidor = Arc::clone(&servidor);
            thread::spawn(move || {
                if let Err(error) = servidor.servir() {
                    eprintln!("[CLIENTES] El puerto de clientes finalizó con error: {error}");
                }
            })
        };

        println!("[CLIENTES] puerto de clientes abierto en {local}");
        self.activo = Some((servidor, hilo));
        Ok(local)
    }

    /// Deja de aceptar clientes y libera el puerto. Si ya estaba cerrado no hace nada.
    ///
    /// Si la conexión de desbloqueo falla, el hilo de `accept` puede seguir bloqueado:
    /// no se lo espera (para no colgar al actor) y se devuelve el error. Ese hilo
    /// conserva el listener, así que el puerto queda ocupado hasta que llegue una
    /// conexión que lo desbloquee.
    pub fn cerrar(&mut self) -> Result<(), String> {
        let Some((servidor, hilo)) = self.activo.take() else {
            return Ok(());
        };
        servidor
            .detener()
            .map_err(|error| format!("No se pudo desbloquear el puerto de clientes: {error}"))?;
        let _ = hilo.join();
        println!("[CLIENTES] puerto de clientes cerrado");
        Ok(())
    }

    /// Indica si el puerto está aceptando clientes.
    pub fn esta_abierto(&self) -> bool {
        self.activo
            .as_ref()
            .is_some_and(|(_, hilo)| !hilo.is_finished())
    }
}

impl Drop for PuertoClientes {
    /// Cierra el puerto al descartarlo, para no dejar el hilo de `accept` colgado.
    fn drop(&mut self) {
        let _ = self.cerrar();
    }
}
