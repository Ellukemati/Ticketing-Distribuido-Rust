//! Resolutor de operaciones huérfanas en vuelo tras la elección de un nuevo líder.

use crate::compra::{GestorPagos, ResultadoCobro};
use crate::constantes::PRECIO_ASIENTO_DEFAULT;
use crate::dominio::{ErrorReserva, MotorReserva};
use crate::persistencia::estado_compra_wal::EstadoCompraWal;
use crate::persistencia::gestor_wal::GestorWal;
use crate::persistencia::operacion_huerfana::OperacionHuerfana;
use crate::persistencia::resumen_failover::ResumenFailover;
use crate::protocolo::SolicitudPagoJson;

/// Verifica reservas temporales huérfanas contra [`GestorPagos`] y cierra su estado en el motor.
///
/// Pensado para ejecutarse inmediatamente después de que un nodo asume como líder:
/// consulta de forma idempotente cada `transaccion_id` en `mock_pagos` y:
/// - Si fue `Aprobado`: confirma la reserva en el motor (o verifica en el WAL si ya había sido
///   confirmada previamente ante [`ErrorReserva::ReservaNoVigente`], adaptando el cambio de PR #13).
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
        Self::resolver_interno(huerfanas, motor, pagos, PRECIO_ASIENTO_DEFAULT, None)
    }

    /// Resuelve cada operación huérfana consultando el WAL para idempotencia ante compras ya
    /// confirmadas (cuando `Evento::confirmar` devuelve `ReservaNoVigente`).
    pub fn resolver_con_wal(
        huerfanas: &[OperacionHuerfana],
        motor: &dyn MotorReserva,
        wal: &GestorWal,
        pagos: &dyn GestorPagos,
    ) -> ResumenFailover {
        Self::resolver_interno(huerfanas, motor, pagos, PRECIO_ASIENTO_DEFAULT, Some(wal))
    }

    /// Resuelve cada operación huérfana calculando el monto con `precio_por_asiento`.
    pub fn resolver_con_precio(
        huerfanas: &[OperacionHuerfana],
        motor: &dyn MotorReserva,
        pagos: &dyn GestorPagos,
        precio_por_asiento: u64,
    ) -> ResumenFailover {
        Self::resolver_interno(huerfanas, motor, pagos, precio_por_asiento, None)
    }

    /// Implementación común de resolución de huérfanas con consulta opcional al WAL.
    fn resolver_interno(
        huerfanas: &[OperacionHuerfana],
        motor: &dyn MotorReserva,
        pagos: &dyn GestorPagos,
        precio_por_asiento: u64,
        wal: Option<&GestorWal>,
    ) -> ResumenFailover {
        let mut resumen = ResumenFailover::default();

        for huerfana in huerfanas {
            if let Some(gestor) = wal {
                match gestor.consultar_estado_compra(huerfana.evento_id, &huerfana.transaccion_id) {
                    Ok(EstadoCompraWal::Confirmada { .. }) => {
                        resumen.confirmadas.push(huerfana.transaccion_id.clone());
                        continue;
                    }
                    Ok(EstadoCompraWal::Cancelada) => {
                        resumen.liberadas.push(huerfana.transaccion_id.clone());
                        continue;
                    }
                    _ => {}
                }
            }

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
                    match motor.confirmar_reserva(huerfana.evento_id, huerfana.pedido_id) {
                        Ok(_) => resumen.confirmadas.push(huerfana.transaccion_id.clone()),
                        Err(ErrorReserva::ReservaNoVigente(_))
                            if wal.is_some_and(|g| {
                                matches!(
                                    g.consultar_estado_compra(
                                        huerfana.evento_id,
                                        &huerfana.transaccion_id
                                    ),
                                    Ok(EstadoCompraWal::Confirmada { .. })
                                )
                            }) =>
                        {
                            resumen.confirmadas.push(huerfana.transaccion_id.clone());
                        }
                        Err(_) => resumen.pendientes.push(huerfana.clone()),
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
