//! Modo de concurrencia utilizado para atender conexiones TCP.

use std::str::FromStr;

/// Estrategia de atención de sockets que selecciona el nodo backend.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ModoServidor {
    /// Pool fijo de workers que bloquean al atender cada conexión.
    #[default]
    Pool,
    /// Runtime Tokio con tareas asíncronas por conexión.
    Async,
}

impl FromStr for ModoServidor {
    type Err = String;

    fn from_str(valor: &str) -> Result<Self, Self::Err> {
        match valor {
            "pool" | "sync" => Ok(Self::Pool),
            "async" => Ok(Self::Async),
            _ => Err(format!(
                "Modo de servidor inválido '{valor}'; valores permitidos: pool, sync, async"
            )),
        }
    }
}
