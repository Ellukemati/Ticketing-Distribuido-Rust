//! Configuración del servidor mock de cobros.

use crate::constantes::{
    LATENCIA_MS_PAGOS_DEFAULT, PUERTO_MOCK_PAGOS_DEFAULT, RUTA_LOG_PAGOS_DEFAULT,
};

/// Parámetros de ejecución para el servicio mock de pagos.
#[derive(Debug, Clone)]
pub struct ConfiguracionMockPagos {
    /// Puerto TCP donde escuchará solicitudes de cobro.
    pub puerto: u16,
    /// Latencia artificial simulada en milisegundos para emular I/O de red.
    pub latencia_ms: u64,
    /// Fuerza el rechazo de todas las transacciones (para testing determinista de rechazo).
    pub forzar_rechazo: bool,
    /// Fuerza error técnico en todas las transacciones (para testing determinista de caídas).
    pub forzar_error: bool,
    /// Ruta del archivo de persistencia para el procesamiento batch impositivo mensual.
    pub ruta_log: String,
}

impl Default for ConfiguracionMockPagos {
    fn default() -> Self {
        Self {
            puerto: PUERTO_MOCK_PAGOS_DEFAULT,
            latencia_ms: LATENCIA_MS_PAGOS_DEFAULT,
            forzar_rechazo: false,
            forzar_error: false,
            ruta_log: String::from(RUTA_LOG_PAGOS_DEFAULT),
        }
    }
}

impl ConfiguracionMockPagos {
    /// Parsea argumentos pasados por línea de comandos (--puerto, --latencia-ms, etc.).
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
                "--latencia-ms" if i + 1 < args.len() => {
                    if let Ok(l) = args[i + 1].parse() {
                        config.latencia_ms = l;
                    }
                    i += 2;
                }
                "--forzar-rechazo" => {
                    config.forzar_rechazo = true;
                    i += 1;
                }
                "--forzar-error" => {
                    config.forzar_error = true;
                    i += 1;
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
