//! Configuración del servidor mock de despacho de correos.

use crate::constantes::{
    LATENCIA_MS_MAIL_DEFAULT, PUERTO_MOCK_MAIL_DEFAULT, RUTA_LOG_MAILS_DEFAULT,
};

/// Parámetros de ejecución para el servicio mock de correos.
#[derive(Debug, Clone)]
pub struct ConfiguracionMockMail {
    /// Puerto TCP donde escuchará solicitudes de despacho de tickets.
    pub puerto: u16,
    /// Ruta del archivo donde se registran los correos enviados.
    pub ruta_log: String,
    /// Latencia artificial, en milisegundos, antes de responder cada solicitud.
    ///
    /// Si supera el timeout del cliente, este da el envío por incierto aunque el mock
    /// termine registrándolo.
    pub latencia_ms: u64,
    /// Hace que todas las solicitudes se respondan con un error de despacho.
    pub forzar_error: bool,
    /// Cantidad de solicitudes iniciales que fallan; las siguientes se despachan bien.
    ///
    /// Sirve para probar reintentos de forma determinista. Con cero no falla ninguna.
    pub fallar_primeros: u64,
}

impl Default for ConfiguracionMockMail {
    fn default() -> Self {
        Self {
            puerto: PUERTO_MOCK_MAIL_DEFAULT,
            ruta_log: String::from(RUTA_LOG_MAILS_DEFAULT),
            latencia_ms: LATENCIA_MS_MAIL_DEFAULT,
            forzar_error: false,
            fallar_primeros: 0,
        }
    }
}

impl ConfiguracionMockMail {
    /// Parsea argumentos CLI (`--puerto`, `--log`, `--latencia-ms`, `--forzar-error` y
    /// `--fallar-primeros`).
    ///
    /// Un valor numérico que no se pueda interpretar se ignora y queda el valor por defecto.
    pub fn desde_argumentos(args: &[String]) -> Self {
        let mut config = Self::default();
        let mut i = 1;
        while i < args.len() {
            match args[i].as_str() {
                "--puerto" if i + 1 < args.len() => {
                    if let Ok(p) = args[i + 1].parse() {
                        config.puerto = p;
                    }
                    i += 2;
                }
                "--log" if i + 1 < args.len() => {
                    config.ruta_log = args[i + 1].clone();
                    i += 2;
                }
                "--latencia-ms" if i + 1 < args.len() => {
                    if let Ok(l) = args[i + 1].parse() {
                        config.latencia_ms = l;
                    }
                    i += 2;
                }
                "--forzar-error" => {
                    config.forzar_error = true;
                    i += 1;
                }
                "--fallar-primeros" if i + 1 < args.len() => {
                    if let Ok(n) = args[i + 1].parse() {
                        config.fallar_primeros = n;
                    }
                    i += 2;
                }
                _ => {
                    i += 1;
                }
            }
        }
        config
    }
}
