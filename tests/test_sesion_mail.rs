//! Pruebas de que la sesión de cliente avisa por mail de las compras confirmadas.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use falsos::mock_mail_real::{esperar_log, levantar_mock_mail, ruta_temporal};
use falsos::notificador_mail_falso::NotificadorMailFalso;
use std::sync::Arc;
use std::time::Duration;
use tp_besteffort::compra::{
    ConfiguracionColaMail, NotificadorMail, NotificadorMailEnCola, NotificadorMailTcp,
    ResultadoCobro,
};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::HOST_LOCAL_LOOPBACK;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::mocks::ConfiguracionMockMail;
use tp_besteffort::protocolo::{
    ReservarRequestJson, ReservarResponseJson, RespuestaServidor, SolicitudCliente,
    SolicitudMailJson,
};
use tp_besteffort::red::SesionCliente;

const EVENTO: u32 = 1;
const CLIENTE: u32 = 42;
const EMAIL: &str = "hincha@fiuba.ar";
const PUERTO_MOCK_SIN_FALLAS: u16 = 19031;
const PUERTO_MOCK_CON_FALLAS: u16 = 19032;

fn motor() -> Arc<dyn MotorReserva> {
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

/// Pide la compra de `asientos` (con o sin email) y devuelve la respuesta de reserva.
fn comprar(sesion: &SesionCliente, asientos: &[u32], email: Option<&str>) -> ReservarResponseJson {
    let mut solicitud = ReservarRequestJson::nuevo(EVENTO, asientos.to_vec(), CLIENTE);
    if let Some(email) = email {
        solicitud = solicitud.con_email(email);
    }
    match sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(solicitud)) {
        RespuestaServidor::ResultadoReserva(respuesta) => respuesta,
        otra => panic!("se esperaba un resultado de reserva, no {otra:?}"),
    }
}

#[test]
fn una_compra_con_email_llega_al_notificador_con_sus_tickets() {
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let sesion = SesionCliente::nuevo(motor())
        .con_notificador(Arc::clone(&notificador) as Arc<dyn NotificadorMail>);

    let respuesta = comprar(&sesion, &[1, 2], Some(EMAIL));

    assert!(respuesta.exito);
    assert_eq!(
        notificador.entregadas(),
        vec![SolicitudMailJson::nuevo(
            EMAIL,
            EVENTO,
            vec![1, 2],
            respuesta.tickets_ids
        )]
    );
}

#[test]
fn una_compra_sin_email_no_manda_mail() {
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let sesion = SesionCliente::nuevo(motor())
        .con_notificador(Arc::clone(&notificador) as Arc<dyn NotificadorMail>);

    let respuesta = comprar(&sesion, &[1, 2], None);

    assert!(respuesta.exito);
    assert_eq!(notificador.llamadas(), 0);
}

#[test]
fn un_pago_rechazado_no_manda_mail() {
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let rechazo = GestorPagosFalso::nuevo(ResultadoCobro::Rechazado {
        motivo: "Fondos insuficientes".to_owned(),
    });
    let sesion = SesionCliente::nuevo(motor())
        .con_pagos(Arc::new(rechazo))
        .con_notificador(Arc::clone(&notificador) as Arc<dyn NotificadorMail>);

    let respuesta = comprar(&sesion, &[1, 2], Some(EMAIL));

    assert!(!respuesta.exito);
    assert_eq!(notificador.llamadas(), 0);
}

#[test]
fn sin_configurar_un_notificador_una_compra_con_email_se_confirma() {
    let sesion = SesionCliente::nuevo(motor());

    let respuesta = comprar(&sesion, &[1, 2], Some(EMAIL));

    assert!(respuesta.exito);
}

#[test]
fn el_orden_de_con_pagos_y_con_notificador_no_importa() {
    let aprobado = || Arc::new(GestorPagosFalso::nuevo(ResultadoCobro::Aprobado));

    let primero_pagos = Arc::new(NotificadorMailFalso::que_entrega());
    let sesion = SesionCliente::nuevo(motor())
        .con_pagos(aprobado())
        .con_notificador(Arc::clone(&primero_pagos) as Arc<dyn NotificadorMail>);
    assert!(comprar(&sesion, &[1], Some(EMAIL)).exito);
    assert_eq!(primero_pagos.llamadas(), 1);

    let primero_notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let cobros = aprobado();
    let sesion = SesionCliente::nuevo(motor())
        .con_notificador(Arc::clone(&primero_notificador) as Arc<dyn NotificadorMail>)
        .con_pagos(Arc::clone(&cobros) as _);
    assert!(comprar(&sesion, &[1], Some(EMAIL)).exito);
    assert_eq!(primero_notificador.llamadas(), 1);
    assert_eq!(cobros.cobros_recibidos().len(), 1);
}

/// Arma una sesión con el notificador real (cola sobre TCP) apuntando al mock en `puerto`.
fn sesion_con_mail_real(puerto: u16, nombre: &str) -> SesionCliente {
    let tcp = NotificadorMailTcp::nuevo(
        format!("{HOST_LOCAL_LOOPBACK}:{puerto}"),
        Duration::from_secs(2),
    );
    let cola = NotificadorMailEnCola::nuevo(
        Arc::new(tcp),
        ConfiguracionColaMail {
            espera_inicial: Duration::from_millis(10),
            ruta_fallidos: ruta_temporal(nombre, "jsonl"),
            ..ConfiguracionColaMail::default()
        },
    )
    .expect("configuración válida");
    SesionCliente::nuevo(motor()).con_notificador(Arc::new(cola))
}

#[test]
fn extremo_a_extremo_la_compra_llega_al_mock_de_mail() {
    let log = ruta_temporal("sin_fallas", "log");
    levantar_mock_mail(ConfiguracionMockMail {
        puerto: PUERTO_MOCK_SIN_FALLAS,
        ruta_log: log.clone(),
        ..ConfiguracionMockMail::default()
    });
    let sesion = sesion_con_mail_real(PUERTO_MOCK_SIN_FALLAS, "e2e_sin_fallas");

    let respuesta = comprar(&sesion, &[1, 2], Some(EMAIL));

    assert!(respuesta.exito);
    let registro = esperar_log(&log, "el mock registra el mail enviado", |contenido| {
        contenido.contains(EMAIL) && contenido.contains("ESTADO: ENVIADO")
    });
    for ticket in &respuesta.tickets_ids {
        assert!(registro.contains(ticket.as_str()), "log: {registro}");
    }
}

#[test]
fn extremo_a_extremo_la_cola_reintenta_hasta_que_el_mock_responde() {
    let log = ruta_temporal("con_fallas", "log");
    levantar_mock_mail(ConfiguracionMockMail {
        puerto: PUERTO_MOCK_CON_FALLAS,
        ruta_log: log.clone(),
        fallar_primeros: 2,
        ..ConfiguracionMockMail::default()
    });
    let sesion = sesion_con_mail_real(PUERTO_MOCK_CON_FALLAS, "e2e_con_fallas");

    let respuesta = comprar(&sesion, &[1, 2], Some(EMAIL));

    // La compra no espera al mail: se confirma aunque el mock falle las primeras veces.
    assert!(respuesta.exito);
    let registro = esperar_log(&log, "el mail sale al tercer intento", |contenido| {
        contenido.contains("ESTADO: ENVIADO")
    });
    assert_eq!(
        registro.matches("ESTADO: ERROR").count(),
        2,
        "log: {registro}"
    );
    assert_eq!(
        registro.matches("ESTADO: ENVIADO").count(),
        1,
        "log: {registro}"
    );
}
