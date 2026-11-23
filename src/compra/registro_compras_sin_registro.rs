//! Registro que no guarda nada.

use crate::compra::registro_compras::RegistroCompras;
use crate::compra::resultado_cobro::ResultadoCobro;
use crate::compra::solicitud_compra::SolicitudCompra;
use crate::dominio::ticket::Ticket;

/// Registro que ignora todo lo que ocurre en las compras.
///
/// Es el que usa una sesión sin registro configurado, de modo que las compras funcionan igual
/// (el mismo papel que `NotificadorMailSinEnvio` para los mails).
pub struct RegistroComprasSinRegistro;

impl RegistroCompras for RegistroComprasSinRegistro {
    fn cobro_resuelto(&self, _solicitud: &SolicitudCompra, _cobro: &ResultadoCobro, _ahora: u64) {}

    fn venta_confirmada(&self, _solicitud: &SolicitudCompra, _tickets: &[Ticket], _ahora: u64) {}
}
