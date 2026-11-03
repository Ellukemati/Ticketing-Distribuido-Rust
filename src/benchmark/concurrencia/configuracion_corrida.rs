//! Parámetros de una corrida del benchmark de concurrencia.

use super::error_benchmark::ErrorBenchmark;
use super::escenario::Escenario;
use super::variante::Variante;
use crate::constantes::{
    BENCH_CALENTAMIENTO_DIVISOR, BENCH_CALENTAMIENTO_MINIMO, BENCH_MAX_LLAMADAS,
    BENCH_SEMILLA_DEFAULT,
};
use std::str::FromStr;

/// Qué medir y con cuánta carga. Una corrida es un proceso: el script de bash las repite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfiguracionCorrida {
    /// Motor que se mide.
    pub variante: Variante,
    /// Cómo se reparte la carga entre eventos.
    pub escenario: Escenario,
    /// Cantidad de hilos que hacen llamadas a la vez.
    pub hilos: usize,
    /// Llamadas al trait que se hacen en total (aproximadamente: un ciclo no se corta).
    pub llamadas: usize,
    /// Semilla del generador de carga; cambia entre repeticiones.
    pub semilla: u64,
}

impl ConfiguracionCorrida {
    /// Arma y valida una configuración.
    pub fn nuevo(
        variante: Variante,
        escenario: Escenario,
        hilos: usize,
        llamadas: usize,
        semilla: u64,
    ) -> Result<Self, ErrorBenchmark> {
        if hilos == 0 {
            return Err(ErrorBenchmark::Argumentos(
                "hilos debe ser al menos 1".to_owned(),
            ));
        }
        if llamadas == 0 || llamadas > BENCH_MAX_LLAMADAS {
            return Err(ErrorBenchmark::Argumentos(format!(
                "llamadas debe estar entre 1 y {BENCH_MAX_LLAMADAS}"
            )));
        }
        if variante == Variante::Referencia && hilos != 1 {
            return Err(ErrorBenchmark::Argumentos(
                "la referencia es de un solo hilo: use --hilos 1".to_owned(),
            ));
        }
        Ok(Self {
            variante,
            escenario,
            hilos,
            llamadas,
            semilla,
        })
    }

    /// Interpreta los argumentos de la línea de comandos, por ejemplo
    /// `--variante mutex --escenario e1 --hilos 16 --llamadas 100000 --semilla 3`.
    ///
    /// `--semilla` es opcional; las demás opciones son obligatorias.
    pub fn desde_argumentos(args: &[String]) -> Result<Self, ErrorBenchmark> {
        let mut variante = None;
        let mut escenario = None;
        let mut hilos = None;
        let mut llamadas = None;
        let mut semilla = BENCH_SEMILLA_DEFAULT;

        let mut pendientes = args.iter();
        while let Some(opcion) = pendientes.next() {
            let valor = pendientes
                .next()
                .ok_or_else(|| ErrorBenchmark::Argumentos(format!("falta el valor de {opcion}")))?;
            match opcion.as_str() {
                "--variante" => variante = Some(Variante::desde_texto(valor)?),
                "--escenario" => escenario = Some(Escenario::desde_texto(valor)?),
                "--hilos" => hilos = Some(numero(opcion, valor)?),
                "--llamadas" => llamadas = Some(numero(opcion, valor)?),
                "--semilla" => semilla = numero(opcion, valor)?,
                otra => {
                    return Err(ErrorBenchmark::Argumentos(format!(
                        "opción desconocida: {otra}"
                    )))
                }
            }
        }

        Self::nuevo(
            variante.ok_or_else(|| falta("--variante"))?,
            escenario.ok_or_else(|| falta("--escenario"))?,
            hilos.ok_or_else(|| falta("--hilos"))?,
            llamadas.ok_or_else(|| falta("--llamadas"))?,
            semilla,
        )
    }

    /// Configuración del calentamiento: la misma carga, más corta y con otra semilla.
    pub fn para_calentamiento(&self) -> Self {
        Self {
            llamadas: (self.llamadas / BENCH_CALENTAMIENTO_DIVISOR).max(BENCH_CALENTAMIENTO_MINIMO),
            semilla: self.semilla.wrapping_add(1),
            ..*self
        }
    }
}

/// Error de una opción obligatoria que no se indicó.
fn falta(opcion: &str) -> ErrorBenchmark {
    ErrorBenchmark::Argumentos(format!("falta la opción obligatoria {opcion}"))
}

/// Interpreta el valor numérico de una opción.
fn numero<T: FromStr>(opcion: &str, valor: &str) -> Result<T, ErrorBenchmark> {
    valor.parse().map_err(|_| {
        ErrorBenchmark::Argumentos(format!("el valor de {opcion} no es un número: {valor}"))
    })
}
