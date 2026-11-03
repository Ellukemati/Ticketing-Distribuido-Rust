//! Lo que registra cada hilo de carga durante la corrida.

use super::confirmacion::Confirmacion;
use crate::dominio::error_reserva::ErrorReserva;
use std::time::Instant;

/// Latencias y contadores de un hilo, más lo necesario para verificar las invariantes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResultadoHilo {
    /// Duración de cada llamada al motor, en nanosegundos.
    pub latencias_ns: Vec<u64>,
    /// Llamadas a `sugerir`.
    pub sugerencias: usize,
    /// Sugerencias que fallaron por falta de disponibilidad (el evento se agotó).
    pub sin_disponibilidad: usize,
    /// Reservas aceptadas.
    pub reservas_ok: usize,
    /// Reservas perdidas contra otro pedido (`AsientoNoDisponible`): conflicto normal.
    pub conflictos: usize,
    /// Reservas liberadas (pago rechazado o abandonado).
    pub liberaciones: usize,
    /// Pedidos confirmados, con lo que reservaron y lo que recibieron.
    pub confirmaciones: Vec<Confirmacion>,
    /// Tickets que entraron al validarlos en el molinete.
    pub ingresos: Vec<String>,
    /// Errores que no son un rechazo de negocio esperable.
    pub errores_inesperados: usize,
    /// Descripción del primer error inesperado, para el informe.
    pub primer_error: Option<String>,
}

impl ResultadoHilo {
    /// Crea un registro vacío con espacio para `llamadas` latencias.
    pub fn con_capacidad(llamadas: usize) -> Self {
        Self {
            latencias_ns: Vec::with_capacity(llamadas),
            ..Self::default()
        }
    }

    /// Ejecuta `operacion` y anota cuánto tardó.
    pub fn cronometrar<T>(&mut self, operacion: impl FnOnce() -> T) -> T {
        let inicio = Instant::now();
        let resultado = operacion();
        let duracion = u64::try_from(inicio.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.latencias_ns.push(duracion);
        resultado
    }

    /// Anota un error que no debería ocurrir en una corrida sana.
    pub fn error_inesperado(&mut self, operacion: &str, error: &ErrorReserva) {
        self.errores_inesperados += 1;
        if self.primer_error.is_none() {
            self.primer_error = Some(format!("{operacion}: {error}"));
        }
    }
}
