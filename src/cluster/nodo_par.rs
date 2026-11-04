//! Información de red de un nodo miembro del cluster.

/// Nodo conocido por sus pares, identificado de forma única dentro del cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodoPar {
    /// Identificador único usado para elegir al líder del cluster.
    pub id: u32,
    /// Host o dirección IP donde se ejecuta el nodo.
    pub host: String,
    /// Puerto TCP donde el nodo atiende a clientes externos.
    pub puerto_clientes: u16,
    /// Puerto TCP reservado para la comunicación interna entre nodos.
    pub puerto_cluster: u16,
}

impl NodoPar {
    /// Construye la información de un nodo del cluster.
    pub fn nuevo(
        id: u32,
        host: impl Into<String>,
        puerto_clientes: u16,
        puerto_cluster: u16,
    ) -> Self {
        Self {
            id,
            host: host.into(),
            puerto_clientes,
            puerto_cluster,
        }
    }

    /// Devuelve la dirección `host:puerto` utilizada por los clientes externos.
    pub fn direccion_clientes(&self) -> String {
        format!("{}:{}", self.host, self.puerto_clientes)
    }

    /// Devuelve la dirección `host:puerto` reservada para comunicaciones del cluster.
    pub fn direccion_cluster(&self) -> String {
        format!("{}:{}", self.host, self.puerto_cluster)
    }
}
