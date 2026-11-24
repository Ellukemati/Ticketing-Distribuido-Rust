//! Registro en disco de los mails que no se pudieron entregar.

use crate::protocolo::solicitud_mail_json::SolicitudMailJson;
use std::fs::{create_dir_all, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

/// Archivo de líneas JSON con los mails que no se entregaron, para reenviarlos después.
///
/// Cada línea tiene la solicitud completa (destinatario, evento, asientos y tickets) y el
/// motivo del último fallo. Varios hilos registran a la vez: un `Mutex` protege el descriptor
/// abierto para reutilizarlo y serializar escrituras sin deadlocks.
pub struct RegistroMailsFallidos {
    ruta: String,
    archivo: Mutex<Option<File>>,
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
            archivo: Mutex::new(None),
        }
    }

    /// Agrega al archivo una línea con el mail y el motivo por el que no se entregó.
    ///
    /// Si no se puede escribir no hay otro lugar donde dejar el aviso: se informa por
    /// consola y se sigue.
    pub fn registrar(&self, solicitud: &SolicitudMailJson, motivo: &str) {
        let linea = serde_json::json!({ "solicitud": solicitud, "motivo": motivo });
        let mut guard = self.archivo.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            match OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.ruta)
            {
                Ok(archivo) => *guard = Some(archivo),
                Err(error) => {
                    eprintln!(
                        "[MAIL] No se pudo abrir el registro para {} en {}: {error}",
                        solicitud.email_destino, self.ruta
                    );
                    return;
                }
            }
        }
        if let Some(archivo) = guard.as_mut() {
            if let Err(error) = writeln!(archivo, "{linea}").and_then(|()| archivo.flush()) {
                *guard = None;
                eprintln!(
                    "[MAIL] No se pudo registrar el mail para {} en {}: {error}",
                    solicitud.email_destino, self.ruta
                );
            }
        }
    }
}
