//! Registro de compras que alimenta los logs de los reportes impositivos.

use crate::compra::{RegistroCompras, ResultadoCobro, SolicitudCompra};
use crate::dominio::Ticket;
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::fecha_utc::FechaUtc;
use crate::persistencia::logger_batch::LoggerBatch;
use crate::persistencia::registro_pago_batch::RegistroPagoBatch;
use crate::persistencia::registro_venta_diaria::RegistroVentaDiaria;
use crate::protocolo::EstadoPago;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Anota en `ventas_YYYY_MM_DD.jsonl` cada venta confirmada y en `pagos_YYYY_MM.jsonl` cada
/// cobro resuelto, que son los archivos que leen los reportes diario y mensual.
///
/// El día y el mes salen del instante de la compra, en UTC. Cada anotación se escribe y se
/// sincroniza a disco antes de devolver, dentro del camino de la compra.
///
/// Si no se puede escribir, la compra no se deshace (ya está cobrada y confirmada): el error se
/// informa por `stderr` y se cuenta en [`fallos`](Self::fallos), para no perderlo de vista.
pub struct RegistroComprasBatch {
    logger: Arc<LoggerBatch>,
    fallos: AtomicU64,
}

impl RegistroComprasBatch {
    /// Crea un registro que escribe con `logger`.
    pub fn nuevo(logger: Arc<LoggerBatch>) -> Self {
        Self {
            logger,
            fallos: AtomicU64::new(0),
        }
    }

    /// Cantidad de anotaciones que no se pudieron escribir.
    pub fn fallos(&self) -> u64 {
        self.fallos.load(Ordering::Relaxed)
    }

    /// Cuenta e informa una anotación que falló.
    fn informar_fallo(&self, que: &str, error: &ErrorPersistencia) {
        self.fallos.fetch_add(1, Ordering::Relaxed);
        eprintln!("[BATCH] No se pudo anotar {que}: {error}");
    }
}

impl RegistroCompras for RegistroComprasBatch {
    fn cobro_resuelto(&self, solicitud: &SolicitudCompra, cobro: &ResultadoCobro, ahora: u64) {
        let (estado, mensaje) = match cobro {
            ResultadoCobro::Aprobado => (EstadoPago::Aprobado, String::from("Aprobado")),
            ResultadoCobro::Rechazado { motivo } => (EstadoPago::Rechazado, motivo.clone()),
            ResultadoCobro::Incierto { motivo } => (EstadoPago::ErrorServicio, motivo.clone()),
        };
        let registro = RegistroPagoBatch {
            transaccion_id: solicitud.transaccion_id(),
            cliente_id: solicitud.cliente_id,
            evento_id: solicitud.evento_id,
            monto: solicitud.monto,
            estado,
            mensaje,
            timestamp: Some(ahora),
        };
        let periodo = FechaUtc::desde_ms(ahora).periodo_iso();
        if let Err(error) = self.logger.registrar_pago(&periodo, &registro) {
            self.informar_fallo(&format!("el pago {}", registro.transaccion_id), &error);
        }
    }

    fn venta_confirmada(&self, solicitud: &SolicitudCompra, tickets: &[Ticket], ahora: u64) {
        let registro = RegistroVentaDiaria {
            fecha: FechaUtc::desde_ms(ahora).fecha_iso(),
            timestamp: ahora,
            transaccion_id: solicitud.transaccion_id(),
            evento_id: solicitud.evento_id,
            cliente_id: solicitud.cliente_id,
            asientos: tickets.iter().map(|ticket| ticket.asiento_id).collect(),
            ticket_ids: tickets
                .iter()
                .map(|ticket| ticket.ticket_id.clone())
                .collect(),
            monto: solicitud.monto,
        };
        if let Err(error) = self.logger.registrar_venta(&registro) {
            self.informar_fallo(&format!("la venta {}", registro.transaccion_id), &error);
        }
    }
}
