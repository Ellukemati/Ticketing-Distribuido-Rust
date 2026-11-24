//! Resolutor de operaciones huérfanas en vuelo tras la elección de un nuevo Líder.

use crate::compra::{GestorPagos, ResultadoCobro};
use crate::constantes::PRECIO_ASIENTO_DEFAULT;
use crate::dominio::MotorReserva;
use crate::persistencia::operacion_huerfana::OperacionHuerfana;
use crate::persistencia::resumen_failover::ResumenFailover;
use crate::protocolo::SolicitudPagoJson;

/// Verifica reservas temporales huérfanas contra [`GestorPagos`] y cierra su estado en el motor.
///
/// Pensado para ejecutarse inmediatamente después de que un Follower gana la elección de Líder:
/// consulta de forma idempotente cada `transaccion_id` en `mock_pagos` y:
/// - Si fue `Aprobado`: confirma la reserva en el motor (emitiendo tickets y escribiendo
///   `VentaConfirmada` si el motor está envuelto con [`MotorConWal`](crate::persistencia::MotorConWal)).
/// - Si fue `Rechazado`: libera la reserva (escribiendo `ReservaCancelada`).
/// - Si es `Incierto`: la deja en [`ResumenFailover::pendientes`] para reintento posterior.
pub struct ResolutorHuerfanas;

impl ResolutorHuerfanas {
    /// Resuelve cada operación huérfana usando el precio por asiento predeterminado.
    pub fn resolver(
        huerfanas: &[OperacionHuerfana],
        motor: &dyn MotorReserva,
        pagos: &dyn GestorPagos,
    ) -> ResumenFailover {
        Self::resolver_con_precio(huerfanas, motor, pagos, PRECIO_ASIENTO_DEFAULT)
    }

    /// Resuelve cada operación huérfana calculando el monto con `precio_por_asiento`.
    pub fn resolver_con_precio(
        huerfanas: &[OperacionHuerfana],
        motor: &dyn MotorReserva,
        pagos: &dyn GestorPagos,
        precio_por_asiento: u64,
    ) -> ResumenFailover {
        let mut resumen = ResumenFailover::default();

        for huerfana in huerfanas {
            // Se cobra lo mismo que se había pedido; solo los registros anteriores al campo
            // `monto` (que lo traen en cero) se calculan con el precio por asiento.
            let monto = if huerfana.monto > 0 {
                huerfana.monto
            } else {
                let cantidad = u64::try_from(huerfana.asientos.len()).unwrap_or(u64::MAX);
                precio_por_asiento.saturating_mul(cantidad)
            };
            let solicitud = SolicitudPagoJson::consulta(
                huerfana.transaccion_id.clone(),
                huerfana.cliente_id,
                huerfana.evento_id,
                monto,
            );

            match pagos.cobrar(&solicitud) {
                ResultadoCobro::Aprobado => {
                    if motor
                        .confirmar_reserva(huerfana.evento_id, huerfana.pedido_id)
                        .is_ok()
                    {
                        resumen.confirmadas.push(huerfana.transaccion_id.clone());
                    } else {
                        resumen.pendientes.push(huerfana.clone());
                    }
                }
                ResultadoCobro::Rechazado { .. } => {
                    if motor
                        .liberar_reserva(huerfana.evento_id, huerfana.pedido_id)
                        .is_ok()
                    {
                        resumen.liberadas.push(huerfana.transaccion_id.clone());
                    } else {
                        resumen.pendientes.push(huerfana.clone());
                    }
                }
                ResultadoCobro::Incierto { .. } => {
                    resumen.pendientes.push(huerfana.clone());
                }
            }
        }

        resumen
    }
}
