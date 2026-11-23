//! Parámetros de la cola de mails.

use crate::constantes::{
    COLA_MAIL_CAPACIDAD_DEFAULT, COLA_MAIL_ESPERA_INICIAL_MS_DEFAULT, COLA_MAIL_HILOS_DEFAULT,
    COLA_MAIL_INTENTOS_DEFAULT, RUTA_LOG_MAILS_FALLIDOS_DEFAULT,
};
use std::time::Duration;

/// Cómo se comporta [`NotificadorMailEnCola`](crate::compra::NotificadorMailEnCola).
#[derive(Debug, Clone)]
pub struct ConfiguracionColaMail {
    /// Mails que pueden esperar en la cola. Con la cola llena, los mails nuevos se descartan
    /// (y se registran como no entregados).
    pub capacidad: usize,
    /// Hilos que sacan mails de la cola y los envían.
    pub hilos: usize,
    /// Intentos de envío por mail, contando el primero.
    pub intentos_maximos: u32,
    /// Espera antes del primer reintento. Se duplica en cada reintento siguiente.
    pub espera_inicial: Duration,
    /// Archivo donde se registran los mails que no se pudieron entregar.
    pub ruta_fallidos: String,
}

impl Default for ConfiguracionColaMail {
    fn default() -> Self {
        Self {
            capacidad: COLA_MAIL_CAPACIDAD_DEFAULT,
            hilos: COLA_MAIL_HILOS_DEFAULT,
            intentos_maximos: COLA_MAIL_INTENTOS_DEFAULT,
            espera_inicial: Duration::from_millis(COLA_MAIL_ESPERA_INICIAL_MS_DEFAULT),
            ruta_fallidos: String::from(RUTA_LOG_MAILS_FALLIDOS_DEFAULT),
        }
    }
}

impl ConfiguracionColaMail {
    /// Comprueba que la configuración permita funcionar: sin hilos nadie envía, sin
    /// capacidad nada entra y sin intentos nada se envía.
    pub fn validar(&self) -> Result<(), String> {
        if self.hilos == 0 {
            return Err(String::from("La cola de mails necesita al menos un hilo"));
        }
        if self.capacidad == 0 {
            return Err(String::from(
                "La cola de mails necesita capacidad para al menos un mail",
            ));
        }
        if self.intentos_maximos == 0 {
            return Err(String::from(
                "La cola de mails necesita al menos un intento por mail",
            ));
        }
        Ok(())
    }
}
