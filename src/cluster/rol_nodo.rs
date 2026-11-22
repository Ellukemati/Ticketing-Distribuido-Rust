//! Rol de un nodo dentro del esquema líder-seguidor.

/// Responsabilidad actual de un nodo dentro del cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RolNodo {
    /// Nodo autorizado a modificar el estado de reservas.
    Lider,
    /// Nodo que procesa solicitudes de clientes y redirige hacia el líder para finalizarlas.
    Replica,
}
