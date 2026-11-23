//! Resultado de pedir el envío de un mail de confirmación.

/// Lo que se sabe de un mail después de pedir su envío.
///
/// Son tres casos porque no todos los notificadores esperan al servicio de mail: uno que
/// envía en el acto puede decir `Entregado`, pero uno que deja el mail en una cola solo
/// puede decir `Encolado`, y recién más tarde se sabrá si salió.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultadoNotificacion {
    /// El servicio de mail confirmó el despacho.
    Entregado,
    /// El mail quedó en una cola para enviarse después, con reintentos.
    Encolado,
    /// El mail no se pudo enviar ni encolar (servicio caído, respuesta de error, cola llena).
    Fallido {
        /// Descripción de lo que falló.
        motivo: String,
    },
}
