//! Pruebas del contrato del notificador de mail y del notificador sin envío.

use std::sync::Arc;
use std::thread;
use tp_besteffort::compra::{NotificadorMail, NotificadorMailSinEnvio, ResultadoNotificacion};
use tp_besteffort::protocolo::SolicitudMailJson;

const HILOS: usize = 4;

fn solicitud() -> SolicitudMailJson {
    SolicitudMailJson::nuevo(
        "hincha@fiuba.ar",
        1,
        vec![10, 11],
        vec!["EV1-S10-P1".into(), "EV1-S11-P1".into()],
    )
}

#[test]
fn el_notificador_sin_envio_siempre_devuelve_entregado() {
    let notificador = NotificadorMailSinEnvio;

    assert_eq!(
        notificador.notificar(&solicitud()),
        ResultadoNotificacion::Entregado
    );
    assert_eq!(
        notificador.notificar(&solicitud()),
        ResultadoNotificacion::Entregado
    );
}

#[test]
fn un_notificador_se_puede_compartir_entre_hilos_como_objeto_de_trait() {
    let notificador: Arc<dyn NotificadorMail> = Arc::new(NotificadorMailSinEnvio);

    let resultados: Vec<ResultadoNotificacion> = thread::scope(|scope| {
        let hilos: Vec<_> = (0..HILOS)
            .map(|_| {
                let notificador = Arc::clone(&notificador);
                scope.spawn(move || notificador.notificar(&solicitud()))
            })
            .collect();
        hilos
            .into_iter()
            .map(|hilo| hilo.join().expect("el hilo no debería entrar en pánico"))
            .collect()
    });

    assert_eq!(resultados.len(), HILOS);
    assert!(resultados
        .iter()
        .all(|resultado| *resultado == ResultadoNotificacion::Entregado));
}

#[test]
fn los_tres_resultados_son_distintos_entre_si() {
    let fallido = ResultadoNotificacion::Fallido {
        motivo: String::from("sin conexión"),
    };

    assert_ne!(
        ResultadoNotificacion::Entregado,
        ResultadoNotificacion::Encolado
    );
    assert_ne!(ResultadoNotificacion::Entregado, fallido);
    assert_ne!(ResultadoNotificacion::Encolado, fallido);
    assert_eq!(fallido.clone(), fallido);
}
