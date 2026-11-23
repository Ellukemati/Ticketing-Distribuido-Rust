//! Notificador de mail falso: registra lo que recibe y falla, demora o se bloquea a pedido.

use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::Duration;
use tp_besteffort::compra::{NotificadorMail, ResultadoNotificacion};
use tp_besteffort::protocolo::SolicitudMailJson;

/// Notificador de pruebas con comportamiento configurable.
///
/// Cuenta cada llamada que recibe (aunque falle) y guarda los mails que da por entregados.
pub struct NotificadorMailFalso {
    fallar_primeras: usize,
    latencia: Duration,
    compuerta: Option<(Mutex<bool>, Condvar)>,
    llamadas: Mutex<usize>,
    entregadas: Mutex<Vec<SolicitudMailJson>>,
}

impl NotificadorMailFalso {
    /// Entrega todos los mails.
    pub fn que_entrega() -> Self {
        Self::fallando_las_primeras(0)
    }

    /// Falla las primeras `cantidad` llamadas y después entrega.
    pub fn fallando_las_primeras(cantidad: usize) -> Self {
        Self {
            fallar_primeras: cantidad,
            latencia: Duration::ZERO,
            compuerta: None,
            llamadas: Mutex::new(0),
            entregadas: Mutex::new(Vec::new()),
        }
    }

    /// Falla todas las llamadas.
    pub fn siempre_fallando() -> Self {
        Self::fallando_las_primeras(usize::MAX)
    }

    /// Tarda `latencia` en cada llamada antes de resolverla.
    pub fn con_latencia(mut self, latencia: Duration) -> Self {
        self.latencia = latencia;
        self
    }

    /// Se queda esperando en cada llamada hasta que se invoque [`abrir_compuerta`](Self::abrir_compuerta).
    pub fn bloqueado(mut self) -> Self {
        self.compuerta = Some((Mutex::new(false), Condvar::new()));
        self
    }

    /// Deja pasar todas las llamadas, las que esperan y las futuras.
    pub fn abrir_compuerta(&self) {
        if let Some((abierta, condvar)) = &self.compuerta {
            *abierta.lock().expect("compuerta") = true;
            condvar.notify_all();
        }
    }

    /// Cantidad de llamadas recibidas hasta ahora, hayan fallado o no.
    pub fn llamadas(&self) -> usize {
        *self.llamadas.lock().expect("contador")
    }

    /// Mails dados por entregados, en el orden en que se entregaron.
    pub fn entregadas(&self) -> Vec<SolicitudMailJson> {
        self.entregadas.lock().expect("entregadas").clone()
    }
}

impl NotificadorMail for NotificadorMailFalso {
    fn notificar(&self, solicitud: &SolicitudMailJson) -> ResultadoNotificacion {
        let numero = {
            let mut llamadas = self.llamadas.lock().expect("contador");
            *llamadas += 1;
            *llamadas
        };

        if let Some((abierta, condvar)) = &self.compuerta {
            let mut abierta = abierta.lock().expect("compuerta");
            while !*abierta {
                abierta = condvar.wait(abierta).expect("compuerta");
            }
        }
        if !self.latencia.is_zero() {
            thread::sleep(self.latencia);
        }

        if numero <= self.fallar_primeras {
            return ResultadoNotificacion::Fallido {
                motivo: format!("falla simulada {numero}"),
            };
        }
        self.entregadas
            .lock()
            .expect("entregadas")
            .push(solicitud.clone());
        ResultadoNotificacion::Entregado
    }
}
