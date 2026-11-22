//! Gestor de pagos falso: responde lo que el test le indica y recuerda qué le pidieron.

use std::sync::Mutex;
use tp_besteffort::compra::{GestorPagos, ResultadoCobro};
use tp_besteffort::protocolo::solicitud_pago_json::SolicitudPagoJson;

/// Efecto que se ejecuta cuando llega un pedido de cobro, antes de responder.
type Efecto = Box<dyn Fn() + Send + Sync>;

/// Gestor de pagos sin red que devuelve siempre el mismo resultado.
pub struct GestorPagosFalso {
    respuesta: ResultadoCobro,
    recibidos: Mutex<Vec<SolicitudPagoJson>>,
    efecto: Option<Efecto>,
}

impl GestorPagosFalso {
    /// Crea un gestor que responde siempre `respuesta`.
    pub fn nuevo(respuesta: ResultadoCobro) -> Self {
        Self {
            respuesta,
            recibidos: Mutex::new(Vec::new()),
            efecto: None,
        }
    }

    /// Crea un gestor que, antes de responder, ejecuta `efecto`.
    ///
    /// Sirve para simular lo que pasa en el motor mientras el cobro está en curso.
    pub fn con_efecto(
        respuesta: ResultadoCobro,
        efecto: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        Self {
            efecto: Some(Box::new(efecto)),
            ..Self::nuevo(respuesta)
        }
    }

    /// Pedidos de cobro recibidos hasta ahora, en orden de llegada.
    pub fn cobros_recibidos(&self) -> Vec<SolicitudPagoJson> {
        self.recibidos.lock().expect("lock del falso").clone()
    }
}

impl GestorPagos for GestorPagosFalso {
    fn cobrar(&self, solicitud: &SolicitudPagoJson) -> ResultadoCobro {
        self.recibidos
            .lock()
            .expect("lock del falso")
            .push(solicitud.clone());
        if let Some(efecto) = &self.efecto {
            efecto();
        }
        self.respuesta.clone()
    }
}
