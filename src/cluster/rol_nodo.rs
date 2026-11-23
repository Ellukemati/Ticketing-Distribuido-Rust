//! Rol de un nodo dentro del esquema líder-seguidor.

/// Responsabilidad actual de un nodo dentro del cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RolNodo {
    /// Único dueño del motor de reservas: atiende sólo el puerto de control y
    /// resuelve las operaciones que le reenvían los seguidores.
    Lider,
    /// Nodo sin estado de negocio que atiende a los clientes externos y reenvía
    /// cada operación al líder por el puerto de control.
    Seguidor,
}
