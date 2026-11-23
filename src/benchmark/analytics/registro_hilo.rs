//! Lo que registra cada hilo (vendedor o lector) durante una corrida de analytics.

use crate::constantes::ANALYTICS_MAX_MUESTRAS_POR_HILO;
use std::time::Instant;

/// Operaciones, latencias y fallas de un hilo.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegistroHilo {
    /// Operaciones realizadas, aunque su latencia no se haya guardado.
    pub operaciones: usize,
    /// Duración de las primeras operaciones, en nanosegundos (hasta el máximo por hilo).
    pub latencias_ns: Vec<u64>,
    /// Reservas perdidas contra otro pedido: un conflicto normal, no una falla.
    pub conflictos: usize,
    /// Fallas que no deberían ocurrir en una corrida sana.
    pub errores: usize,
    /// Descripción de la primera falla, para el mensaje de error.
    pub primer_error: Option<String>,
}

impl RegistroHilo {
    /// Ejecuta `operacion`, la cuenta y anota cuánto tardó.
    pub fn cronometrar<T>(&mut self, operacion: impl FnOnce() -> T) -> T {
        let inicio = Instant::now();
        let resultado = operacion();
        let duracion = u64::try_from(inicio.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.operaciones += 1;
        if self.latencias_ns.len() < ANALYTICS_MAX_MUESTRAS_POR_HILO {
            self.latencias_ns.push(duracion);
        }
        resultado
    }

    /// Anota una falla inesperada.
    pub fn anotar_error(&mut self, detalle: String) {
        self.errores += 1;
        if self.primer_error.is_none() {
            self.primer_error = Some(detalle);
        }
    }
}
