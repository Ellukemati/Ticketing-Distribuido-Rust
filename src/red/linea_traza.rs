//! Una petición ya resuelta, tal como la anota la traza.

use std::time::Duration;

/// Lo que la traza sabe de una petición: cuándo ocurrió, qué nodo la atendió, qué se pidió, qué
/// se respondió y cuánto tardó.
///
/// Se guarda separada en partes, y no como un texto ya armado, para que el hilo escritor pueda
/// agrupar las peticiones parecidas cuando llegan muchas juntas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineaTraza {
    /// Hora UTC con milisegundos (`HH:MM:SS.mmm`).
    pub hora: String,
    /// Nombre del nodo que atendió la petición.
    pub etiqueta: String,
    /// Resumen de la solicitud, por ejemplo `ValidarIngreso evento=1 ticket=EV1-S1-P1 molinete=2`.
    pub solicitud: String,
    /// Resumen de la respuesta, por ejemplo `INGRESO DENEGADO: ...`.
    pub respuesta: String,
    /// Lo que tardó el nodo en resolverla.
    pub duracion: Duration,
}

impl LineaTraza {
    /// La línea completa, como se muestra por consola.
    pub fn formatear(&self) -> String {
        format!(
            "[petición] {} {} | {} -> {} ({:.1} ms)",
            self.hora,
            self.etiqueta,
            self.solicitud,
            self.respuesta,
            self.duracion.as_secs_f64() * 1000.0
        )
    }

    /// Qué hace parecidas a dos peticiones: el nodo, la operación y la clase de resultado.
    ///
    /// Dos compras rechazadas por asientos distintos tienen la misma firma; una compra rechazada
    /// y una exitosa, no.
    pub fn firma(&self) -> String {
        format!(
            "{} | {} -> {}",
            self.etiqueta,
            operacion(&self.solicitud),
            clase_de_resultado(&self.respuesta)
        )
    }
}

/// Nombre de la operación: la primera palabra de la solicitud.
fn operacion(solicitud: &str) -> &str {
    solicitud.split_whitespace().next().unwrap_or(solicitud)
}

/// Clase de resultado de una respuesta, sin los datos propios de cada petición.
///
/// `COMPRA RECHAZADA: el asiento 3 ...` y `COMPRA RECHAZADA: el asiento 9 ...` son la misma
/// clase, y `COMPRA OK TX-1-P2 (3 ticket(s))` y `COMPRA OK TX-1-P7 (1 ticket(s))`, también.
fn clase_de_resultado(respuesta: &str) -> String {
    let mut palabras = respuesta.split_whitespace();
    let Some(primera) = palabras.next() else {
        return String::new();
    };
    let primera = primera.trim_end_matches(':');
    let en_mayusculas = primera
        .chars()
        .all(|c| c.is_uppercase() || !c.is_alphabetic());
    // Las respuestas de negocio llevan dos palabras en mayúsculas (`COMPRA OK`, `INGRESO
    // DENEGADO`); las demás se distinguen por la primera.
    match palabras.next() {
        Some(segunda)
            if en_mayusculas
                && !segunda.starts_with(['(', '[', '{'])
                && !primera.ends_with('-') =>
        {
            format!("{primera} {}", segunda.trim_end_matches(':'))
        }
        _ => primera.to_owned(),
    }
}
