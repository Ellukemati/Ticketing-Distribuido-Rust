//! Contadores en vivo de lo que pasa en las compras de un nodo.

use crate::compra::registro_compras::RegistroCompras;
use crate::compra::resultado_cobro::ResultadoCobro;
use crate::compra::resumen_compras::ResumenCompras;
use crate::compra::solicitud_compra::SolicitudCompra;
use crate::dominio::ticket::Ticket;
use std::sync::atomic::{AtomicU64, Ordering};

/// Cuenta cobros y ventas a medida que ocurren, sin tomar ningún lock.
///
/// Es un [`RegistroCompras`] que solo incrementa contadores atómicos: cada aviso son unas
/// pocas operaciones atómicas, así que consultar las estadísticas nunca frena una compra ni al
/// revés. Los contadores son independientes entre sí y se leen con `Relaxed`: cada uno es
/// exacto, pero entre dos no hay orden (ver [`ResumenCompras`]).
///
/// Viven en memoria: arrancan en cero cada vez que arranca el nodo.
#[derive(Debug, Default)]
pub struct EstadisticasCompras {
    cobros_aprobados: AtomicU64,
    cobros_rechazados: AtomicU64,
    cobros_inciertos: AtomicU64,
    ventas_confirmadas: AtomicU64,
    entradas_vendidas: AtomicU64,
    recaudacion: AtomicU64,
}

impl EstadisticasCompras {
    /// Lee los contadores en este momento.
    pub fn resumen(&self) -> ResumenCompras {
        ResumenCompras {
            cobros_aprobados: self.cobros_aprobados.load(Ordering::Relaxed),
            cobros_rechazados: self.cobros_rechazados.load(Ordering::Relaxed),
            cobros_inciertos: self.cobros_inciertos.load(Ordering::Relaxed),
            ventas_confirmadas: self.ventas_confirmadas.load(Ordering::Relaxed),
            entradas_vendidas: self.entradas_vendidas.load(Ordering::Relaxed),
            recaudacion: self.recaudacion.load(Ordering::Relaxed),
        }
    }
}

impl RegistroCompras for EstadisticasCompras {
    fn cobro_resuelto(&self, _solicitud: &SolicitudCompra, cobro: &ResultadoCobro, _ahora: u64) {
        let contador = match cobro {
            ResultadoCobro::Aprobado => &self.cobros_aprobados,
            ResultadoCobro::Rechazado { .. } => &self.cobros_rechazados,
            ResultadoCobro::Incierto { .. } => &self.cobros_inciertos,
        };
        contador.fetch_add(1, Ordering::Relaxed);
    }

    fn venta_confirmada(&self, solicitud: &SolicitudCompra, tickets: &[Ticket], _ahora: u64) {
        let entradas = u64::try_from(tickets.len()).unwrap_or(u64::MAX);
        self.ventas_confirmadas.fetch_add(1, Ordering::Relaxed);
        self.entradas_vendidas
            .fetch_add(entradas, Ordering::Relaxed);
        self.recaudacion
            .fetch_add(solicitud.monto, Ordering::Relaxed);
    }
}
