//! Orquestador de la compra: coordina el motor de reservas, el gestor de pagos y el aviso por mail.

use crate::compra::gestor_pagos::GestorPagos;
use crate::compra::notificador_mail::NotificadorMail;
use crate::compra::notificador_mail_sin_envio::NotificadorMailSinEnvio;
use crate::compra::registro_compras::RegistroCompras;
use crate::compra::registro_compras_sin_registro::RegistroComprasSinRegistro;
use crate::compra::resultado_cobro::ResultadoCobro;
use crate::compra::resultado_compra::ResultadoCompra;
use crate::compra::solicitud_compra::SolicitudCompra;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::ticket::Ticket;
use crate::protocolo::solicitud_mail_json::SolicitudMailJson;
use crate::protocolo::solicitud_pago_json::SolicitudPagoJson;
use std::sync::Arc;

/// Lleva una compra de punta a punta: reserva los asientos, cobra y, según el cobro,
/// los vende o los libera. Si se vendieron, avisa al comprador por mail. Cada cobro resuelto
/// y cada venta confirmada se anotan en el [`RegistroCompras`].
///
/// No tiene estado propio que cambie, así que no usa locks: muchos hilos pueden
/// comprar a la vez compartiéndolo. Los únicos locks son los del motor, que se toman
/// de a uno y se sueltan al volver de cada operación. Mientras se espera al
/// procesador de pagos o al notificador de mail no se retiene ninguno, por lo que una
/// compra lenta nunca bloquea a las demás ni puede formar un deadlock.
pub struct OrquestadorCompra {
    motor: Arc<dyn MotorReserva>,
    pagos: Arc<dyn GestorPagos>,
    notificador: Arc<dyn NotificadorMail>,
    registro: Arc<dyn RegistroCompras>,
}

impl OrquestadorCompra {
    /// Crea un orquestador que usa el motor y el gestor de pagos indicados.
    ///
    /// Sin un notificador (ver [`con_notificador`](Self::con_notificador)) las compras no
    /// mandan ningún mail, y sin un registro (ver [`con_registro`](Self::con_registro)) no
    /// se anota nada.
    pub fn nuevo(motor: Arc<dyn MotorReserva>, pagos: Arc<dyn GestorPagos>) -> Self {
        Self {
            motor,
            pagos,
            notificador: Arc::new(NotificadorMailSinEnvio),
            registro: Arc::new(RegistroComprasSinRegistro),
        }
    }

    /// Hace que las compras confirmadas avisen al comprador con el notificador indicado.
    pub fn con_notificador(mut self, notificador: Arc<dyn NotificadorMail>) -> Self {
        self.notificador = notificador;
        self
    }

    /// Hace que cada cobro resuelto y cada venta confirmada se anoten en el registro indicado.
    pub fn con_registro(mut self, registro: Arc<dyn RegistroCompras>) -> Self {
        self.registro = registro;
        self
    }

    /// Reserva los asientos, cobra y cierra la compra según el resultado del cobro.
    ///
    /// 1. Reserva los asientos. Si falla, devuelve el error y **no se cobra**.
    /// 2. Pide el cobro, sin ningún lock tomado.
    /// 3. Anota el cobro en el registro, sea cual sea su resultado.
    /// 4. Si el cobro se aprobó, confirma la venta, la anota y avisa por mail; si se rechazó,
    ///    libera los asientos; si no se sabe, deja la reserva como está.
    ///
    /// Es seguro repetir la llamada con el mismo pedido: el motor y el procesador de
    /// pagos son idempotentes por pedido, y un pedido ya vendido se rechaza antes de cobrar.
    pub fn comprar(
        &self,
        solicitud: &SolicitudCompra,
        ahora: u64,
    ) -> Result<ResultadoCompra, ErrorReserva> {
        self.motor.reservar_asientos_de_cliente(
            solicitud.evento_id,
            &solicitud.asientos,
            solicitud.pedido,
            solicitud.cliente_id,
            solicitud.monto,
            ahora,
        )?;

        let cobro = SolicitudPagoJson::nuevo(
            solicitud.transaccion_id(),
            solicitud.cliente_id,
            solicitud.evento_id,
            solicitud.monto,
        );

        let resultado_cobro = self.pagos.cobrar(&cobro);
        self.registro
            .cobro_resuelto(solicitud, &resultado_cobro, ahora);

        Ok(match resultado_cobro {
            ResultadoCobro::Aprobado => self.confirmar(solicitud, ahora),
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

    /// Vende los asientos de un pedido cuyo cobro fue aprobado, anota la venta y avisa al
    /// comprador.
    ///
    /// Si la confirmación falla, el cliente ya pagó: se devuelve `ConfirmacionFallida`
    /// para que el cobro se pueda revertir, y no se anota ninguna venta ni se manda mail.
    fn confirmar(&self, solicitud: &SolicitudCompra, ahora: u64) -> ResultadoCompra {
        match self
            .motor
            .confirmar_reserva(solicitud.evento_id, solicitud.pedido)
        {
            Ok(tickets) => {
                self.registro.venta_confirmada(solicitud, &tickets, ahora);
                self.avisar(solicitud, &tickets);
                ResultadoCompra::Confirmada {
                    pedido: solicitud.pedido,
                    tickets,
                }
            }
            Err(error) => ResultadoCompra::ConfirmacionFallida {
                pedido: solicitud.pedido,
                motivo: error.to_string(),
            },
        }
    }

    /// Pide el mail con las entradas de una compra ya confirmada, si hay a dónde mandarlo.
    ///
    /// El resultado se ignora a propósito: la venta ya está cobrada y confirmada, así que un
    /// mail que no sale nunca la deshace. Un notificador con cola reintenta por su cuenta y
    /// deja registrados los mails que no pudo entregar.
    fn avisar(&self, solicitud: &SolicitudCompra, tickets: &[Ticket]) {
        let Some(email) = &solicitud.email else {
            return;
        };
        let mail = SolicitudMailJson::nuevo(
            email.clone(),
            solicitud.evento_id,
            tickets.iter().map(|ticket| ticket.asiento_id).collect(),
            tickets
                .iter()
                .map(|ticket| ticket.ticket_id.clone())
                .collect(),
        );
        let _ = self.notificador.notificar(&mail);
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
