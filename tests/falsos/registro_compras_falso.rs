//! Registro de compras falso: anota en orden lo que le avisan.

use std::sync::Mutex;
use tp_besteffort::compra::{RegistroCompras, ResultadoCobro, SolicitudCompra};
use tp_besteffort::dominio::Ticket;

/// Cada aviso que recibió el registro, con lo necesario para comprobarlo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Aviso {
    /// Se resolvió un cobro: pedido, resultado e instante.
    Cobro(u64, ResultadoCobro, u64),
    /// Se confirmó una venta: pedido, asientos vendidos e instante.
    Venta(u64, Vec<u32>, u64),
}

/// Registro que guarda los avisos en una lista.
#[derive(Default)]
pub struct RegistroComprasFalso {
    avisos: Mutex<Vec<Aviso>>,
}

impl RegistroComprasFalso {
    /// Los avisos recibidos hasta ahora, en orden de llegada.
    pub fn avisos(&self) -> Vec<Aviso> {
        self.avisos.lock().expect("lock del falso").clone()
    }
}

impl RegistroCompras for RegistroComprasFalso {
    fn cobro_resuelto(&self, solicitud: &SolicitudCompra, cobro: &ResultadoCobro, ahora: u64) {
        self.avisos
            .lock()
            .expect("lock del falso")
            .push(Aviso::Cobro(solicitud.pedido, cobro.clone(), ahora));
    }

    fn venta_confirmada(&self, solicitud: &SolicitudCompra, tickets: &[Ticket], ahora: u64) {
        self.avisos
            .lock()
            .expect("lock del falso")
            .push(Aviso::Venta(
                solicitud.pedido,
                tickets.iter().map(|t| t.asiento_id).collect(),
                ahora,
            ));
    }
}
