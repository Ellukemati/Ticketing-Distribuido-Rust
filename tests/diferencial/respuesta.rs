//! Respuesta de una operación, comparable entre la referencia y los motores.

use tp_besteffort::dominio::{ErrorReserva, ResultadoReserva, Sugerencia, Ticket};

/// Resultado de aplicar una [`Operacion`](super::operacion::Operacion).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Respuesta {
    /// Resultado de `sugerir_asientos`.
    Sugerencia(Result<Sugerencia, ErrorReserva>),
    /// Resultado de `reservar_asientos`.
    Reserva(Result<ResultadoReserva, ErrorReserva>),
    /// Resultado de `confirmar_reserva`.
    Tickets(Result<Vec<Ticket>, ErrorReserva>),
    /// Resultado de `liberar_reserva`.
    Liberacion(Result<(), ErrorReserva>),
    /// Resultado de `validar_ingreso`.
    Ingreso(Result<bool, ErrorReserva>),
}

impl Respuesta {
    /// Categoría de la respuesta, sin los datos concretos: sirve para contar qué clases de
    /// resultado produjo una secuencia (por ejemplo `Reserva/Err:AsientoNoDisponible`).
    pub fn etiqueta(&self) -> String {
        match self {
            Self::Sugerencia(Ok(s)) => format!("Sugerencia/Ok:{:?}", s.tipo),
            Self::Sugerencia(Err(e)) => format!("Sugerencia/Err:{}", variante(e)),
            Self::Reserva(Ok(_)) => "Reserva/Ok".to_owned(),
            Self::Reserva(Err(e)) => format!("Reserva/Err:{}", variante(e)),
            Self::Tickets(Ok(_)) => "Tickets/Ok".to_owned(),
            Self::Tickets(Err(e)) => format!("Tickets/Err:{}", variante(e)),
            Self::Liberacion(Ok(())) => "Liberacion/Ok".to_owned(),
            Self::Liberacion(Err(e)) => format!("Liberacion/Err:{}", variante(e)),
            Self::Ingreso(Ok(entro)) => format!("Ingreso/Ok:{entro}"),
            Self::Ingreso(Err(e)) => format!("Ingreso/Err:{}", variante(e)),
        }
    }
}

/// Nombre de la variante de un error, sin su contenido.
fn variante(error: &ErrorReserva) -> String {
    let texto = format!("{error:?}");
    match texto.split_once('(') {
        Some((nombre, _)) => nombre.to_owned(),
        None => texto,
    }
}
