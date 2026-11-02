//! Configuración del servidor mock de despacho de correos.

use crate::constantes::{PUERTO_MOCK_MAIL_DEFAULT, RUTA_LOG_MAILS_DEFAULT};

/// Parámetros de ejecución para el servicio mock de correos.
#[derive(Debug, Clone)]
pub struct ConfiguracionMockMail {
    /// Puerto TCP donde escuchará solicitudes de despacho de tickets.
    pub puerto: u16,
    /// Ruta del archivo donde se registran los correos enviados.
    pub ruta_log: String,
}

impl Default for ConfiguracionMockMail {
    fn default() -> Self {
        Self {
            puerto: PUERTO_MOCK_MAIL_DEFAULT,
            ruta_log: String::from(RUTA_LOG_MAILS_DEFAULT),
        }
    }
}

impl ConfiguracionMockMail {
    /// Parsea argumentos CLI (--puerto, --log).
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
                _ => {
                    i += 1;
                }
            }
        }
        config
    }
}
