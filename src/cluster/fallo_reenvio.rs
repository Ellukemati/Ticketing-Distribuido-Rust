//! Fallas de red al reenviar una operación al líder.

use std::io;

/// Falla de un reenvío al líder, clasificada según si la operación pudo haberse
/// ejecutado.
///
/// La distinción decide si es seguro reintentar: una compra o una validación de
/// ingreso no son idempotentes, así que solo se reintentan si es seguro que el líder
/// no las recibió.
#[derive(Debug)]
pub enum FalloReenvio {
    /// No se pudo conectar: la operación no llegó al destino y se puede reintentar.
    SinConexion(io::Error),
    /// La operación se envió (o se envió en parte) y no llegó una respuesta válida:
    /// el líder pudo haberla ejecutado, así que su resultado es incierto.
    SinRespuesta(io::Error),
}
