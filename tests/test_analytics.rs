//! Pruebas de analytics: ingresos por evento en cada motor, y la respuesta completa de la sesión.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use tp_besteffort::compra::{GestorPagos, ResultadoCobro};
use tp_besteffort::concurrencia::{MotorDesacoplado, MotorMpsc, MotorMutex};
use tp_besteffort::constantes::PRECIO_ASIENTO_DEFAULT;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::persistencia::{GestorWal, MotorConWal};
use tp_besteffort::protocolo::solicitud_pago_json::SolicitudPagoJson;
use tp_besteffort::protocolo::{
    AnalyticsResponseJson, IngresoRequestJson, ReservarRequestJson, RespuestaServidor,
    SolicitudCliente,
};
use tp_besteffort::red::SesionCliente;

const EVENTO: u32 = 1;
const OTRO_EVENTO: u32 = 2;
const AHORA: u64 = 1_000;

static CONTADOR_TEMP: AtomicU64 = AtomicU64::new(0);

fn eventos() -> Vec<Evento> {
    vec![
        Evento::nuevo(EVENTO, "Final", 4, 5).expect("grilla válida"),
        Evento::nuevo(OTRO_EVENTO, "Clásico", 2, 3).expect("grilla válida"),
    ]
}

/// Un motor con el nombre de su variante, para los mensajes de error.
type MotorNombrado = (&'static str, Arc<dyn MotorReserva>);

/// Un motor de cada variante con los mismos eventos; devuelve también el directorio del WAL.
fn motores() -> (Vec<MotorNombrado>, PathBuf) {
    let n = CONTADOR_TEMP.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tp_besteffort_analytics_{}_{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let gestor = Arc::new(GestorWal::nuevo_con_sincronizacion(&dir, false).expect("WAL"));
    let con_wal = MotorConWal::nuevo(Arc::new(MotorDesacoplado::nuevo(eventos())), gestor);
    let motores: Vec<MotorNombrado> = vec![
        ("mutex", Arc::new(MotorMutex::nuevo(eventos()))),
        ("mpsc", Arc::new(MotorMpsc::nuevo(eventos()))),
        ("desacoplado", Arc::new(MotorDesacoplado::nuevo(eventos()))),
        ("con_wal", Arc::new(con_wal)),
    ];
    (motores, dir)
}

/// Vende los asientos `1..=cantidad` del evento y devuelve los ids de sus tickets.
fn vender(motor: &dyn MotorReserva, evento: u32, cantidad: u32) -> Vec<String> {
    let asientos: Vec<u32> = (1..=cantidad).collect();
    motor
        .reservar_asientos(evento, &asientos, 1, AHORA)
        .expect("reserva");
    motor
        .confirmar_reserva(evento, 1)
        .expect("confirmación")
        .into_iter()
        .map(|ticket| ticket.ticket_id)
        .collect()
}

fn ingresados(motor: &dyn MotorReserva, evento: u32) -> usize {
    motor
        .listar_eventos(AHORA)
        .expect("listar")
        .into_iter()
        .find(|r| r.evento_id == evento)
        .expect("evento en el catálogo")
        .ingresados
}

#[test]
fn los_ingresados_cuentan_cada_ticket_una_sola_vez_en_cada_motor() {
    let (motores, dir) = motores();
    for (nombre, motor) in motores {
        let tickets = vender(motor.as_ref(), EVENTO, 3);
        assert_eq!(ingresados(motor.as_ref(), EVENTO), 0, "[{nombre}]");

        assert_eq!(motor.validar_ingreso(EVENTO, &tickets[0], 1), Ok(true));
        assert_eq!(ingresados(motor.as_ref(), EVENTO), 1, "[{nombre}]");
        // Reingresar, un ticket inexistente o uno de otro evento no suman.
        assert_eq!(motor.validar_ingreso(EVENTO, &tickets[0], 2), Ok(false));
        assert_eq!(motor.validar_ingreso(EVENTO, "EV1-S99-P9", 1), Ok(false));
        assert_eq!(
            motor.validar_ingreso(OTRO_EVENTO, &tickets[1], 1),
            Ok(false)
        );
        assert_eq!(ingresados(motor.as_ref(), EVENTO), 1, "[{nombre}]");

        assert_eq!(motor.validar_ingreso(EVENTO, &tickets[1], 1), Ok(true));
        assert_eq!(ingresados(motor.as_ref(), EVENTO), 2, "[{nombre}]");
        // Los ingresos son por evento.
        assert_eq!(ingresados(motor.as_ref(), OTRO_EVENTO), 0, "[{nombre}]");
    }
    let _ = fs::remove_dir_all(dir);
}

/// Varios molinetes presentan los mismos tickets a la vez: cada uno entra una sola vez, y la
/// cuenta de ingresados coincide con las entradas que se aceptaron.
#[test]
fn con_molinetes_en_paralelo_los_ingresados_coinciden_con_los_aceptados() {
    const MOLINETES: usize = 8;
    let (motores, dir) = motores();
    for (nombre, motor) in motores {
        let tickets = vender(motor.as_ref(), EVENTO, 10);
        let aceptados = AtomicUsize::new(0);
        let barrera = Barrier::new(MOLINETES);

        thread::scope(|s| {
            for molinete in 0..MOLINETES {
                let (motor, tickets, aceptados, barrera) = (&motor, &tickets, &aceptados, &barrera);
                s.spawn(move || {
                    barrera.wait();
                    for ticket in tickets {
                        let molinete = u32::try_from(molinete).expect("cabe");
                        if motor.validar_ingreso(EVENTO, ticket, molinete) == Ok(true) {
                            aceptados.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                });
            }
        });

        assert_eq!(aceptados.load(Ordering::SeqCst), 10, "[{nombre}]");
        assert_eq!(ingresados(motor.as_ref(), EVENTO), 10, "[{nombre}]");
    }
    let _ = fs::remove_dir_all(dir);
}

/// Gestor de pagos que aprueba los cobros impares y rechaza los pares.
struct PagosAlternados {
    llamadas: AtomicUsize,
}

impl GestorPagos for PagosAlternados {
    fn cobrar(&self, _solicitud: &SolicitudPagoJson) -> ResultadoCobro {
        if self
            .llamadas
            .fetch_add(1, Ordering::SeqCst)
            .is_multiple_of(2)
        {
            ResultadoCobro::Aprobado
        } else {
            ResultadoCobro::Rechazado {
                motivo: String::from("sin fondos"),
            }
        }
    }
}

fn comprar(sesion: &SesionCliente, evento: u32, asientos: &[u32]) {
    let solicitud = ReservarRequestJson::nuevo(evento, asientos.to_vec(), 5);
    sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(solicitud));
}

fn analytics(sesion: &SesionCliente) -> AnalyticsResponseJson {
    match sesion.procesar_solicitud(SolicitudCliente::ConsultarAnalytics) {
        RespuestaServidor::Analytics(respuesta) => respuesta,
        otra => panic!("se esperaba analytics, no {otra:?}"),
    }
}

#[test]
fn la_sesion_responde_ventas_ingresos_y_contadores_de_compras() {
    let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(eventos()));
    let pagos = Arc::new(PagosAlternados {
        llamadas: AtomicUsize::new(0),
    });
    let sesion = SesionCliente::nuevo(Arc::clone(&motor)).con_pagos(pagos);

    // Cobro 1 (aprobado): 3 asientos del evento 1. Cobro 2 (rechazado): se libera.
    // Cobro 3 (aprobado): 1 asiento del evento 2.
    comprar(&sesion, EVENTO, &[1, 2, 3]);
    comprar(&sesion, EVENTO, &[10, 11]);
    comprar(&sesion, OTRO_EVENTO, &[1]);
    // Un molinete deja entrar a una de las entradas vendidas.
    let ingreso = IngresoRequestJson::nuevo(EVENTO, String::from("EV1-S1-P1"), 1);
    sesion.procesar_solicitud(SolicitudCliente::ValidarIngreso(ingreso));

    let respuesta = analytics(&sesion);

    assert_eq!(respuesta.eventos.len(), 2);
    let final_ = &respuesta.eventos[0];
    assert_eq!((final_.evento_id, final_.nombre.as_str()), (1, "Final"));
    assert_eq!(final_.asientos_totales, 20);
    assert_eq!(final_.entradas_vendidas, 3);
    assert_eq!(final_.asientos_libres, 17);
    assert_eq!(final_.asientos_reservados, 0);
    assert_eq!((final_.ingresados, final_.pendientes_de_ingreso), (1, 2));
    assert_eq!(final_.recaudacion, 3 * PRECIO_ASIENTO_DEFAULT);
    let clasico = &respuesta.eventos[1];
    assert_eq!((clasico.entradas_vendidas, clasico.ingresados), (1, 0));
    assert_eq!(clasico.pendientes_de_ingreso, 1);

    let compras = respuesta.compras;
    assert_eq!(compras.cobros_aprobados, 2);
    assert_eq!(compras.cobros_rechazados, 1);
    assert_eq!(compras.cobros_inciertos, 0);
    assert_eq!(compras.ventas_confirmadas, 2);
    assert_eq!(compras.entradas_vendidas, 4);
    assert_eq!(compras.recaudacion, 4 * PRECIO_ASIENTO_DEFAULT);
}

#[test]
fn las_metricas_de_cada_evento_coinciden_con_los_contadores_del_nodo() {
    // Con un solo nodo y sin reinicios, lo vendido según el inventario y según los cobros
    // tiene que dar lo mismo: es la forma de detectar que un camino no está contando.
    let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(eventos()));
    let pagos = Arc::new(GestorPagosFalso::nuevo(ResultadoCobro::Aprobado));
    let sesion = SesionCliente::nuevo(motor).con_pagos(pagos);
    comprar(&sesion, EVENTO, &[1, 2]);
    comprar(&sesion, EVENTO, &[3]);
    comprar(&sesion, OTRO_EVENTO, &[4, 5]);

    let respuesta = analytics(&sesion);

    let vendidas: u64 = respuesta.eventos.iter().map(|e| e.entradas_vendidas).sum();
    let recaudado: u64 = respuesta.eventos.iter().map(|e| e.recaudacion).sum();
    assert_eq!(vendidas, respuesta.compras.entradas_vendidas);
    assert_eq!(recaudado, respuesta.compras.recaudacion);
}

#[test]
fn la_consulta_viaja_como_una_linea_ndjson_plana() {
    let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(vec![Evento::nuevo(
        EVENTO, "Final", 1, 2,
    )
    .expect("grilla válida")]));
    let sesion = SesionCliente::nuevo(motor);

    let linea = sesion.procesar_linea(r#"{"tipo":"ConsultarAnalytics"}"#);

    assert_eq!(
        linea,
        r#"{"tipo":"Analytics","eventos":[{"evento_id":1,"nombre":"Final","asientos_totales":2,"asientos_libres":2,"asientos_reservados":0,"entradas_vendidas":0,"ingresados":0,"pendientes_de_ingreso":0,"recaudacion":0}],"compras":{"cobros_aprobados":0,"cobros_rechazados":0,"cobros_inciertos":0,"ventas_confirmadas":0,"entradas_vendidas":0,"recaudacion":0}}"#
    );
}
