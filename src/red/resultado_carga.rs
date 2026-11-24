//! Resultado de una prueba de carga.

use crate::red::escenario_carga::EscenarioCarga;
use std::time::Duration;

/// Lo que pasó cuando todos los clientes de un escenario actuaron a la vez.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultadoCarga {
    /// Escenario que se corrió.
    pub escenario: EscenarioCarga,
    /// Clientes que participaron.
    pub clientes: usize,
    /// Clientes que lograron su objetivo (comprar, o pasar el molinete).
    pub exitosos: usize,
    /// Clientes a los que el sistema rechazó de forma normal (asiento ocupado, ticket usado).
    pub rechazados: usize,
    /// Clientes que no obtuvieron una respuesta válida (conexión caída, timeout, error).
    pub errores: usize,
    /// Duración total: lo que tardó el último cliente, contado desde la salida simultánea.
    pub duracion: Duration,
    /// Latencia mediana de un cliente, desde que salió hasta que tuvo su respuesta.
    pub latencia_p50: Duration,
    /// Latencia p99 de un cliente.
    pub latencia_p99: Duration,
    /// Descripción del primer error, si hubo alguno.
    pub primer_error: Option<String>,
    /// Tope de éxitos para esta corrida (p. ej. capacidad del evento en compras aleatorias).
    ///
    /// Si está presente, reemplaza a [`EscenarioCarga::maximo_de_exitos`] al juzgar consistencia.
    pub tope_exitos: Option<usize>,
}

impl ResultadoCarga {
    /// Tope efectivo de éxitos: el de la corrida, o el del escenario si no hubo uno.
    fn tope_efectivo(&self) -> Option<usize> {
        self.tope_exitos
            .or_else(|| self.escenario.maximo_de_exitos())
    }

    /// Indica si el sistema se comportó de forma consistente.
    ///
    /// Si los clientes compiten por un mismo recurso, no puede haber más éxitos que el tope
    /// (un asiento, un ticket, o la capacidad del evento). En todos los casos, no puede haber
    /// clientes sin respuesta válida.
    pub fn consistente(&self) -> bool {
        let dentro_del_tope = self
            .tope_efectivo()
            .is_none_or(|maximo| self.exitosos <= maximo);
        dentro_del_tope && self.errores == 0
    }

    /// Texto para mostrar en consola, con el veredicto al final.
    pub fn formatear(&self) -> String {
        let mut texto = format!(
            "Escenario {}: {}\n\
             \x20 Clientes simultáneos: {}\n\
             \x20 Exitosos:             {}\n\
             \x20 Rechazados:           {}\n\
             \x20 Errores:              {}\n\
             \x20 Duración total:       {} ms (p50 {} ms, p99 {} ms)\n",
            self.escenario.nombre(),
            self.escenario.descripcion(),
            self.clientes,
            self.exitosos,
            self.rechazados,
            self.errores,
            self.duracion.as_millis(),
            self.latencia_p50.as_millis(),
            self.latencia_p99.as_millis(),
        );
        if let Some(error) = &self.primer_error {
            texto.push_str(&format!("  Primer error: {error}\n"));
        }
        let veredicto = match (self.tope_efectivo(), self.consistente()) {
            (Some(_), true) => format!(
                "CONSISTENTE: {} de {} lo logró; el resto fue rechazado, {}.",
                self.exitosos,
                self.clientes,
                self.escenario.garantia()
            ),
            (None, true) => format!(
                "CONSISTENTE: {} de {} salieron bien.",
                self.exitosos, self.clientes
            ),
            (_, false) => String::from("INCONSISTENTE: revisar el resultado."),
        };
        texto.push_str(&veredicto);
        texto.push('\n');
        texto
    }
}
