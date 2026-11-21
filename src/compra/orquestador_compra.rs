//! Orquestador de la compra: coordina el motor de reservas y el gestor de pagos.

use crate::compra::gestor_pagos::GestorPagos;
use crate::compra::resultado_cobro::ResultadoCobro;
use crate::compra::resultado_compra::ResultadoCompra;
use crate::compra::solicitud_compra::SolicitudCompra;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::motor_reserva::MotorReserva;
use crate::protocolo::solicitud_pago_json::SolicitudPagoJson;
use std::sync::Arc;

/// Lleva una compra de punta a punta: reserva los asientos, cobra y, según el cobro,
/// los vende o los libera.
///
/// No tiene estado propio que cambie, así que no usa locks: muchos hilos pueden
/// comprar a la vez compartiéndolo. Los únicos locks son los del motor, que se toman
/// de a uno y se sueltan al volver de cada operación. Mientras se espera al
/// procesador de pagos no se retiene ninguno, por lo que una compra lenta nunca
/// bloquea a las demás ni puede formar un deadlock.
pub struct OrquestadorCompra {
    motor: Arc<dyn MotorReserva>,
    pagos: Arc<dyn GestorPagos>,
}

impl OrquestadorCompra {
    /// Crea un orquestador que usa el motor y el gestor de pagos indicados.
    pub fn nuevo(motor: Arc<dyn MotorReserva>, pagos: Arc<dyn GestorPagos>) -> Self {
        Self { motor, pagos }
    }

    /// Reserva los asientos, cobra y cierra la compra según el resultado del cobro.
    ///
    /// 1. Reserva los asientos. Si falla, devuelve el error y **no se cobra**.
    /// 2. Pide el cobro, sin ningún lock tomado.
    /// 3. Si el cobro se aprobó, confirma la venta; si se rechazó, libera los asientos;
    ///    si no se sabe, deja la reserva como está.
    ///
    /// Es seguro repetir la llamada con el mismo pedido: el motor y el procesador de
    /// pagos son idempotentes por pedido, y un pedido ya vendido se rechaza antes de cobrar.
    pub fn comprar(
        &self,
        solicitud: &SolicitudCompra,
        ahora: u64,
    ) -> Result<ResultadoCompra, ErrorReserva> {
        self.motor.reservar_asientos(
            solicitud.evento_id,
            &solicitud.asientos,
            solicitud.pedido,
            ahora,
        )?;

        let cobro = SolicitudPagoJson::nuevo(
            solicitud.transaccion_id(),
            solicitud.cliente_id,
            solicitud.evento_id,
            solicitud.monto,
        );

        Ok(match self.pagos.cobrar(&cobro) {
            ResultadoCobro::Aprobado => self.confirmar(solicitud),
            ResultadoCobro::Rechazado { motivo } => {
                self.liberar(solicitud);
                ResultadoCompra::Rechazada { motivo }
            }
            ResultadoCobro::Incierto { motivo } => ResultadoCompra::PagoIncierto {
                pedido: solicitud.pedido,
                motivo,
            },
        })
    }

    /// Vende los asientos de un pedido cuyo cobro fue aprobado.
    ///
    /// Si la confirmación falla, el cliente ya pagó: se devuelve `ConfirmacionFallida`
    /// para que el cobro se pueda revertir.
    fn confirmar(&self, solicitud: &SolicitudCompra) -> ResultadoCompra {
        match self
            .motor
            .confirmar_reserva(solicitud.evento_id, solicitud.pedido)
        {
            Ok(tickets) => ResultadoCompra::Confirmada {
                pedido: solicitud.pedido,
                tickets,
            },
            Err(error) => ResultadoCompra::ConfirmacionFallida {
                pedido: solicitud.pedido,
                motivo: error.to_string(),
            },
        }
    }

    /// Devuelve los asientos de un pedido cuyo cobro fue rechazado.
    ///
    /// Si la liberación falla no hay nada más que hacer: no se cobró y la reserva
    /// vence sola cuando se cumple su TTL, así que el resultado para el cliente no cambia.
    fn liberar(&self, solicitud: &SolicitudCompra) {
        let _ = self
            .motor
            .liberar_reserva(solicitud.evento_id, solicitud.pedido);
    }
}
