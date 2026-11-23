//! Registro en disco de los mails que no se pudieron entregar.

use crate::protocolo::solicitud_mail_json::SolicitudMailJson;
use std::fs::{create_dir_all, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

/// Archivo de líneas JSON con los mails que no se entregaron, para reenviarlos después.
///
/// Cada línea tiene la solicitud completa (destinatario, evento, asientos y tickets) y el
/// motivo del último fallo. Varios hilos registran a la vez: un `Mutex` serializa las
/// escrituras para que dos líneas nunca se mezclen. Es el único lock que toma y lo suelta
/// al terminar de escribir, así que no puede formar un deadlock.
pub struct RegistroMailsFallidos {
    ruta: String,
    candado: Mutex<()>,
}

impl RegistroMailsFallidos {
    /// Crea un registro que escribe en `ruta`, creando su carpeta si hace falta.
    pub fn nuevo(ruta: impl Into<String>) -> Self {
        let ruta = ruta.into();
        if let Some(padre) = Path::new(&ruta).parent() {
            let _ = create_dir_all(padre);
        }
        Self {
            ruta,
            candado: Mutex::new(()),
        }
    }

    /// Agrega al archivo una línea con el mail y el motivo por el que no se entregó.
    ///
    /// Si no se puede escribir no hay otro lugar donde dejar el aviso: se informa por
    /// consola y se sigue.
    pub fn registrar(&self, solicitud: &SolicitudMailJson, motivo: &str) {
        let linea = serde_json::json!({ "solicitud": solicitud, "motivo": motivo });
        // El candado no protege ningún dato (solo ordena las escrituras), así que un
        // envenenamiento no deja nada inconsistente y se puede ignorar.
        let _escritura = self.candado.lock().unwrap_or_else(PoisonError::into_inner);
        let resultado = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.ruta)
            .and_then(|mut archivo| writeln!(archivo, "{linea}"));
        if let Err(error) = resultado {
            eprintln!(
                "[MAIL] No se pudo registrar el mail para {} en {}: {error}",
                solicitud.email_destino, self.ruta
            );
        }
    }
}
