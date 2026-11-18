//! Lectura de CPU, cambios de contexto y memoria del proceso desde `/proc` (solo Linux).
//!
//! `/usr/bin/time -v` mide el proceso entero, con la preparación y la verificación, que son
//! secuenciales y pueden pesar más que la ventana que se compara. Para medir solo la ventana
//! se toma una muestra antes y otra después, con todos los hilos de carga todavía vivos
//! (si hubieran terminado, `/proc` ya no los listaría y se perdería su consumo).

use super::consumo_hilo::ConsumoHilo;
use std::collections::HashMap;
use std::fs;

/// Consumo de cada hilo vivo del proceso en un instante, por identificador de hilo.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MuestraRecursos {
    /// Consumo acumulado de cada hilo, indexado por su `tid`.
    pub hilos: HashMap<u32, ConsumoHilo>,
}

impl MuestraRecursos {
    /// Lee el consumo de todos los hilos vivos, salvo el que toma la muestra.
    ///
    /// Se excluye al hilo que mide para que no se mida a sí mismo: leer `/proc` cuesta unos
    /// cientos de microsegundos de CPU, que en una ventana corta dominarían el resultado.
    /// Devuelve `None` si `/proc` no se puede leer.
    pub fn tomar() -> Option<Self> {
        let propio = Self::tid_actual();
        let mut hilos = HashMap::new();
        for entrada in fs::read_dir("/proc/self/task").ok()?.flatten() {
            let tid = entrada.file_name().to_str()?.parse::<u32>().ok()?;
            if Some(tid) == propio {
                continue;
            }
            // Un hilo puede terminar entre el listado y la lectura: simplemente se omite.
            if let Some(consumo) = leer_hilo(tid) {
                hilos.insert(tid, consumo);
            }
        }
        (!hilos.is_empty()).then_some(Self { hilos })
    }

    /// Identificador del hilo que llama, según `/proc/thread-self`.
    pub fn tid_actual() -> Option<u32> {
        fs::read_link("/proc/thread-self")
            .ok()?
            .file_name()?
            .to_str()?
            .parse()
            .ok()
    }

    /// Pico de memoria residente del proceso (`VmHWM`), en KiB, desde el último reinicio.
    pub fn pico_rss_kb() -> Option<u64> {
        parsear_pico_rss(&fs::read_to_string("/proc/self/status").ok()?)
    }

    /// Reinicia el pico de memoria para que `pico_rss_kb` mida solo lo que viene después.
    ///
    /// Si el sistema no lo permite, el pico seguirá incluyendo todo el proceso.
    pub fn reiniciar_pico_rss() {
        let _ = fs::write("/proc/self/clear_refs", "5");
    }
}

/// Consumo de un hilo, o `None` si no se pudo leer.
fn leer_hilo(tid: u32) -> Option<ConsumoHilo> {
    let base = format!("/proc/self/task/{tid}");
    let cpu_ns = parsear_schedstat(&fs::read_to_string(format!("{base}/schedstat")).ok()?)?;
    let (cambios_voluntarios, cambios_involuntarios) =
        parsear_cambios_de_contexto(&fs::read_to_string(format!("{base}/status")).ok()?)?;
    Some(ConsumoHilo {
        cpu_ns,
        cambios_voluntarios,
        cambios_involuntarios,
    })
}

/// Tiempo en CPU (primer campo, en ns) de un archivo `schedstat`: `"<cpu_ns> <espera_ns> <turnos>"`.
pub fn parsear_schedstat(texto: &str) -> Option<u64> {
    texto.split_whitespace().next()?.parse().ok()
}

/// Cambios de contexto `(voluntarios, involuntarios)` de un archivo `status`.
pub fn parsear_cambios_de_contexto(status: &str) -> Option<(u64, u64)> {
    Some((
        campo_numerico(status, "voluntary_ctxt_switches:")?,
        campo_numerico(status, "nonvoluntary_ctxt_switches:")?,
    ))
}

/// Pico de memoria residente (`VmHWM`, en KiB) de un archivo `status`.
pub fn parsear_pico_rss(status: &str) -> Option<u64> {
    campo_numerico(status, "VmHWM:")
}

/// Valor numérico de la línea de `status` que empieza con `clave` (ignora la unidad).
fn campo_numerico(status: &str, clave: &str) -> Option<u64> {
    status
        .lines()
        .find_map(|linea| linea.strip_prefix(clave))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}
