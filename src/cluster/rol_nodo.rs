//! Rol de un nodo dentro del esquema líder-seguidor.

/// Responsabilidad actual de un nodo dentro del cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RolNodo {
    /// Nodo autorizado a atender clientes y modificar el estado de reservas.
    Lider,
    /// Nodo que conserva el rol pasivo y redirige clientes hacia el líder.
    Replica,
}
