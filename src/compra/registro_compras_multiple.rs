//! Registro que reparte cada aviso entre varios registros.

use crate::compra::registro_compras::RegistroCompras;
use crate::compra::resultado_cobro::ResultadoCobro;
use crate::compra::solicitud_compra::SolicitudCompra;
use crate::dominio::ticket::Ticket;
use std::sync::Arc;

/// Registro compuesto: cada aviso se le pasa, en orden, a todos los registros que lo forman.
///
/// Permite que varios interesados (los logs de los reportes, los contadores en vivo) se
/// enteren de lo mismo sin que el orquestador sepa cuántos son. No tiene estado propio que
/// cambie, así que no usa locks.
pub struct RegistroComprasMultiple {
    registros: Vec<Arc<dyn RegistroCompras>>,
}

impl RegistroComprasMultiple {
    /// Crea un registro que avisa a `registros`, en el orden dado.
    pub fn nuevo(registros: Vec<Arc<dyn RegistroCompras>>) -> Self {
        Self { registros }
    }
}

impl RegistroCompras for RegistroComprasMultiple {
    fn cobro_resuelto(&self, solicitud: &SolicitudCompra, cobro: &ResultadoCobro, ahora: u64) {
        for registro in &self.registros {
            registro.cobro_resuelto(solicitud, cobro, ahora);
        }
    }

    fn venta_confirmada(&self, solicitud: &SolicitudCompra, tickets: &[Ticket], ahora: u64) {
        for registro in &self.registros {
            registro.venta_confirmada(solicitud, tickets, ahora);
        }
    }
}
