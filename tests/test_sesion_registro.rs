//! Pruebas de que la sesión pasa el registro de compras al orquestador, en cualquier orden.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use falsos::notificador_mail_falso::NotificadorMailFalso;
use falsos::registro_compras_falso::{Aviso, RegistroComprasFalso};
use std::sync::Arc;
use tp_besteffort::compra::ResultadoCobro;
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{
    ReservarRequestJson, ReservarResponseJson, RespuestaServidor, SolicitudCliente,
};
use tp_besteffort::red::SesionCliente;

const EVENTO: u32 = 1;

fn motor() -> Arc<dyn MotorReserva> {
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

/// Compra un asiento por la sesión y devuelve la respuesta de reserva.
fn comprar(sesion: &SesionCliente, asiento: u32) -> ReservarResponseJson {
    let solicitud = ReservarRequestJson::nuevo(EVENTO, vec![asiento], 5);
    match sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(solicitud)) {
        RespuestaServidor::ResultadoReserva(respuesta) => respuesta,
        otra => panic!("se esperaba un resultado de reserva, no {otra:?}"),
    }
}

/// Comprueba que quedaron anotados el cobro y la venta del pedido 1, con un instante real.
fn verificar_avisos(registro: &RegistroComprasFalso) {
    let avisos = registro.avisos();
    assert_eq!(avisos.len(), 2, "{avisos:?}");
    // El instante es el reloj Unix en milisegundos: bastante posterior a 2020.
    let desde_2020 = 1_577_836_800_000;
    match (&avisos[0], &avisos[1]) {
        (Aviso::Cobro(1, ResultadoCobro::Aprobado, ahora), Aviso::Venta(1, asientos, mismo)) => {
            assert_eq!(asientos, &vec![3]);
            assert!(*ahora > desde_2020);
            assert_eq!(ahora, mismo);
        }
        otros => panic!("avisos inesperados: {otros:?}"),
    }
}

#[test]
fn la_sesion_anota_las_compras_en_el_registro() {
    let registro = Arc::new(RegistroComprasFalso::default());
    let sesion = SesionCliente::nuevo(motor()).con_registro(Arc::clone(&registro) as _);

    assert!(comprar(&sesion, 3).exito);

    verificar_avisos(&registro);
}

#[test]
fn el_registro_sobrevive_a_configurar_pagos_y_mail_despues() {
    let registro = Arc::new(RegistroComprasFalso::default());
    let pagos = Arc::new(GestorPagosFalso::nuevo(ResultadoCobro::Aprobado));
    let mail = Arc::new(NotificadorMailFalso::que_entrega());
    let sesion = SesionCliente::nuevo(motor())
        .con_registro(Arc::clone(&registro) as _)
        .con_pagos(pagos)
        .con_notificador(mail);

    assert!(comprar(&sesion, 3).exito);

    verificar_avisos(&registro);
}

#[test]
fn el_registro_sobrevive_a_configurar_pagos_y_mail_antes() {
    let registro = Arc::new(RegistroComprasFalso::default());
    let pagos = Arc::new(GestorPagosFalso::nuevo(ResultadoCobro::Aprobado));
    let mail = Arc::new(NotificadorMailFalso::que_entrega());
    let sesion = SesionCliente::nuevo(motor())
        .con_pagos(pagos)
        .con_notificador(mail)
        .con_registro(Arc::clone(&registro) as _);

    assert!(comprar(&sesion, 3).exito);

    verificar_avisos(&registro);
}
