//! Pruebas de que el orquestador avisa por mail de las compras confirmadas, y solo de ellas.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use falsos::notificador_mail_falso::NotificadorMailFalso;
use std::sync::mpsc;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;
use tp_besteffort::compra::{
    NotificadorMail, OrquestadorCompra, ResultadoCobro, ResultadoCompra, ResultadoNotificacion,
    SolicitudCompra,
};
use tp_besteffort::concurrencia::{MotorMpsc, MotorMutex};
use tp_besteffort::constantes::TTL_RESERVA_MS_DEFAULT;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::SolicitudMailJson;

const EVENTO: u32 = 1;
const CLIENTE: u32 = 7;
const MONTO: u64 = 5000;
const AHORA: u64 = 0;
const EMAIL: &str = "hincha@fiuba.ar";
const LIMITE: Duration = Duration::from_secs(5);

fn evento() -> Evento {
    Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida")
}

fn motor_mutex() -> Arc<dyn MotorReserva> {
    Arc::new(MotorMutex::nuevo(vec![evento()]))
}

fn motor_mpsc() -> Arc<dyn MotorReserva> {
    Arc::new(MotorMpsc::nuevo(vec![evento()]))
}

fn solicitud(pedido: u64, asientos: &[u32]) -> SolicitudCompra {
    SolicitudCompra::nuevo(pedido, EVENTO, asientos.to_vec(), CLIENTE, MONTO)
}

fn con_email(pedido: u64, asientos: &[u32]) -> SolicitudCompra {
    solicitud(pedido, asientos).con_email(EMAIL)
}

fn aprobado() -> ResultadoCobro {
    ResultadoCobro::Aprobado
}

/// Arma un orquestador con el gestor y el notificador indicados.
fn armar(
    motor: &Arc<dyn MotorReserva>,
    cobro: ResultadoCobro,
    notificador: &Arc<NotificadorMailFalso>,
) -> OrquestadorCompra {
    OrquestadorCompra::nuevo(Arc::clone(motor), Arc::new(GestorPagosFalso::nuevo(cobro)))
        .con_notificador(Arc::clone(notificador) as Arc<dyn NotificadorMail>)
}

#[test]
fn una_compra_confirmada_con_email_manda_un_mail_con_sus_tickets_y_asientos() {
    let motor = motor_mutex();
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let orquestador = armar(&motor, aprobado(), &notificador);

    let resultado = orquestador.comprar(&con_email(1, &[1, 2]), AHORA);

    let Ok(ResultadoCompra::Confirmada { tickets, .. }) = resultado else {
        panic!("se esperaba una compra confirmada, no {resultado:?}");
    };
    let ids: Vec<String> = tickets.iter().map(|t| t.ticket_id.clone()).collect();
    assert_eq!(
        notificador.entregadas(),
        vec![SolicitudMailJson::nuevo(EMAIL, EVENTO, vec![1, 2], ids)]
    );
}

#[test]
fn un_pago_rechazado_no_manda_mail() {
    let motor = motor_mutex();
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let rechazo = ResultadoCobro::Rechazado {
        motivo: "Fondos insuficientes".to_owned(),
    };

    let resultado = armar(&motor, rechazo, &notificador).comprar(&con_email(1, &[1, 2]), AHORA);

    assert!(matches!(resultado, Ok(ResultadoCompra::Rechazada { .. })));
    assert_eq!(notificador.llamadas(), 0);
}

#[test]
fn un_pago_incierto_no_manda_mail() {
    let motor = motor_mutex();
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let incierto = ResultadoCobro::Incierto {
        motivo: "El procesador no respondió".to_owned(),
    };

    let resultado = armar(&motor, incierto, &notificador).comprar(&con_email(1, &[1, 2]), AHORA);

    assert!(matches!(
        resultado,
        Ok(ResultadoCompra::PagoIncierto { .. })
    ));
    assert_eq!(notificador.llamadas(), 0);
}

#[test]
fn una_confirmacion_fallida_no_manda_mail() {
    let motor = motor_mutex();
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    // Mientras el cobro está en curso otro comprador toma los mismos asientos: la reserva
    // del pedido 1 se pierde y la confirmación falla.
    let otro_comprador = Arc::clone(&motor);
    let gestor = GestorPagosFalso::con_efecto(aprobado(), move || {
        let _ = otro_comprador.reservar_asientos(EVENTO, &[1, 2], 2, TTL_RESERVA_MS_DEFAULT + 1);
    });
    let orquestador = OrquestadorCompra::nuevo(Arc::clone(&motor), Arc::new(gestor))
        .con_notificador(Arc::clone(&notificador) as Arc<dyn NotificadorMail>);

    let resultado = orquestador.comprar(&con_email(1, &[1, 2]), AHORA);

    assert!(matches!(
        resultado,
        Ok(ResultadoCompra::ConfirmacionFallida { .. })
    ));
    assert_eq!(notificador.llamadas(), 0);
}

#[test]
fn si_la_reserva_falla_no_se_manda_mail() {
    let motor = motor_mutex();
    motor
        .reservar_asientos(EVENTO, &[1], 99, AHORA)
        .expect("el asiento 1 estaba libre");
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());

    let resultado = armar(&motor, aprobado(), &notificador).comprar(&con_email(1, &[1, 2]), AHORA);

    assert!(resultado.is_err());
    assert_eq!(notificador.llamadas(), 0);
}

#[test]
fn sin_email_la_compra_se_confirma_y_no_se_manda_mail() {
    let motor = motor_mutex();
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());

    let resultado = armar(&motor, aprobado(), &notificador).comprar(&solicitud(1, &[1, 2]), AHORA);

    assert!(matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })));
    assert_eq!(notificador.llamadas(), 0);
}

#[test]
fn si_el_notificador_falla_la_compra_sigue_confirmada() {
    let motor = motor_mutex();
    let notificador = Arc::new(NotificadorMailFalso::siempre_fallando());

    let resultado = armar(&motor, aprobado(), &notificador).comprar(&con_email(1, &[1, 2]), AHORA);

    assert!(matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })));
    assert_eq!(notificador.llamadas(), 1);
    // La venta es firme: los asientos quedaron vendidos y no se pueden volver a reservar.
    assert!(motor
        .reservar_asientos(EVENTO, &[1], 2, TTL_RESERVA_MS_DEFAULT + 1)
        .is_err());
}

#[test]
fn sin_configurar_un_notificador_la_compra_con_email_se_confirma() {
    let motor = motor_mutex();
    let orquestador = OrquestadorCompra::nuevo(
        Arc::clone(&motor),
        Arc::new(GestorPagosFalso::nuevo(aprobado())),
    );

    let resultado = orquestador.comprar(&con_email(1, &[1, 2]), AHORA);

    assert!(matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })));
}

/// Notificador que, al ser invocado, usa el motor con el ticket que viene en el mail.
struct NotificadorQueUsaElMotor {
    motor: Arc<dyn MotorReserva>,
}

impl NotificadorMail for NotificadorQueUsaElMotor {
    fn notificar(&self, solicitud: &SolicitudMailJson) -> ResultadoNotificacion {
        // Si el orquestador retuviera el lock del evento mientras notifica, esto se colgaría.
        let _ = self
            .motor
            .validar_ingreso(solicitud.evento_id, &solicitud.tickets_ids[0], 1);
        ResultadoNotificacion::Entregado
    }
}

#[test]
fn mientras_se_notifica_no_se_retiene_ningun_lock_del_motor() {
    let motor = motor_mutex();
    let notificador = Arc::new(NotificadorQueUsaElMotor {
        motor: Arc::clone(&motor),
    });
    let orquestador = OrquestadorCompra::nuevo(
        Arc::clone(&motor),
        Arc::new(GestorPagosFalso::nuevo(aprobado())),
    )
    .con_notificador(notificador);

    let (avisar, terminado) = mpsc::channel();
    thread::spawn(move || {
        let resultado = orquestador.comprar(&con_email(1, &[1, 2]), AHORA);
        let _ = avisar.send(resultado);
    });

    let resultado = terminado
        .recv_timeout(LIMITE)
        .expect("comprar no debería colgarse al notificar");
    assert!(matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })));
}

/// Muchos compradores quieren los mismos asientos a la vez: se manda un solo mail.
fn compradores_concurrentes_mandan_un_solo_mail(motor: Arc<dyn MotorReserva>) {
    const COMPRADORES: u64 = 8;
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let orquestador = armar(&motor, aprobado(), &notificador);
    let largada = Barrier::new(COMPRADORES as usize);

    thread::scope(|alcance| {
        for pedido in 1..=COMPRADORES {
            let (orquestador, largada) = (&orquestador, &largada);
            alcance.spawn(move || {
                largada.wait();
                let _ = orquestador.comprar(&con_email(pedido, &[1, 2]), AHORA);
            });
        }
    });

    assert_eq!(notificador.llamadas(), 1);
    assert_eq!(notificador.entregadas().len(), 1);
}

#[test]
fn compradores_concurrentes_mandan_un_solo_mail_con_mutex() {
    compradores_concurrentes_mandan_un_solo_mail(motor_mutex());
}

#[test]
fn compradores_concurrentes_mandan_un_solo_mail_con_mpsc() {
    compradores_concurrentes_mandan_un_solo_mail(motor_mpsc());
}
