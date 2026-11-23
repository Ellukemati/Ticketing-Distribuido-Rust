//! Pruebas de la numeración de pedidos de la sesión, incluido arrancarla desde un valor dado.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use falsos::notificador_mail_falso::NotificadorMailFalso;
use std::collections::BTreeSet;
use std::sync::{Arc, Barrier};
use std::thread;
use tp_besteffort::compra::{NotificadorMail, ResultadoCobro};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{
    ReservarRequestJson, ReservarResponseJson, RespuestaServidor, SolicitudCliente,
};
use tp_besteffort::red::SesionCliente;

const EVENTO: u32 = 1;
const CLIENTE: u32 = 7;
const COMPRADORES: u32 = 8;

fn motor() -> Arc<dyn MotorReserva> {
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

/// Compra los `asientos` y devuelve la respuesta de reserva.
fn comprar(sesion: &SesionCliente, asientos: &[u32]) -> ReservarResponseJson {
    let solicitud = ReservarRequestJson::nuevo(EVENTO, asientos.to_vec(), CLIENTE);
    match sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(solicitud)) {
        RespuestaServidor::ResultadoReserva(respuesta) => respuesta,
        otra => panic!("se esperaba un resultado de reserva, no {otra:?}"),
    }
}

#[test]
fn por_defecto_el_primer_pedido_es_el_uno() {
    let sesion = SesionCliente::nuevo(motor());

    assert_eq!(comprar(&sesion, &[1]).transaccion_id, "TX-1-P1");
}

#[test]
fn con_ultimo_pedido_el_siguiente_es_el_proximo_numero() {
    let sesion = SesionCliente::nuevo(motor()).con_ultimo_pedido(41);

    assert_eq!(comprar(&sesion, &[1]).transaccion_id, "TX-1-P42");
    assert_eq!(comprar(&sesion, &[2]).transaccion_id, "TX-1-P43");
}

#[test]
fn con_ultimo_pedido_cero_equivale_al_valor_por_defecto() {
    let sesion = SesionCliente::nuevo(motor()).con_ultimo_pedido(0);

    assert_eq!(comprar(&sesion, &[1]).transaccion_id, "TX-1-P1");
}

#[test]
fn con_ultimo_pedido_conserva_el_motor() {
    let sesion = SesionCliente::nuevo(motor()).con_ultimo_pedido(10);

    let primera = comprar(&sesion, &[1, 2]);
    let repetida = comprar(&sesion, &[1, 2]);

    assert!(primera.exito);
    // El motor es el mismo: los asientos ya vendidos siguen vendidos.
    assert!(!repetida.exito);
    assert!(repetida.mensaje_error.contains("ya no se encuentra libre"));
}

#[test]
fn con_ultimo_pedido_conserva_el_gestor_de_pagos_y_el_notificador() {
    let notificador = Arc::new(NotificadorMailFalso::que_entrega());
    let aprobado = Arc::new(GestorPagosFalso::nuevo(ResultadoCobro::Aprobado));
    let sesion = SesionCliente::nuevo(motor())
        .con_pagos(Arc::clone(&aprobado) as _)
        .con_notificador(Arc::clone(&notificador) as Arc<dyn NotificadorMail>)
        .con_ultimo_pedido(10);

    let solicitud = ReservarRequestJson::nuevo(EVENTO, vec![1], CLIENTE).con_email("a@fiuba.ar");
    let respuesta = match sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(solicitud)) {
        RespuestaServidor::ResultadoReserva(respuesta) => respuesta,
        otra => panic!("se esperaba un resultado de reserva, no {otra:?}"),
    };

    assert!(respuesta.exito);
    assert_eq!(respuesta.transaccion_id, "TX-1-P11");
    assert_eq!(aprobado.cobros_recibidos().len(), 1);
    assert_eq!(notificador.llamadas(), 1);
}

#[test]
fn compradores_concurrentes_reciben_pedidos_distintos_y_consecutivos() {
    let sesion = SesionCliente::nuevo(motor()).con_ultimo_pedido(41);
    let largada = Barrier::new(COMPRADORES as usize);

    let transacciones: BTreeSet<String> = thread::scope(|alcance| {
        let hilos: Vec<_> = (1..=COMPRADORES)
            .map(|asiento| {
                let (sesion, largada) = (&sesion, &largada);
                alcance.spawn(move || {
                    largada.wait();
                    comprar(sesion, &[asiento])
                })
            })
            .collect();
        hilos
            .into_iter()
            .map(|hilo| hilo.join().expect("el comprador no entró en pánico"))
            .inspect(|respuesta| assert!(respuesta.exito, "{respuesta:?}"))
            .map(|respuesta| respuesta.transaccion_id)
            .collect()
    });

    let esperadas: BTreeSet<String> = (42..42 + u64::from(COMPRADORES))
        .map(|pedido| format!("TX-{EVENTO}-P{pedido}"))
        .collect();
    assert_eq!(transacciones, esperadas);
}
