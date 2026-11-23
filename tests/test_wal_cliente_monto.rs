//! Pruebas de que el WAL guarda quién compra y cuánto paga, y de que se usa al recuperar.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tp_besteffort::compra::{OrquestadorCompra, ResultadoCobro, SolicitudCompra};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::PRECIO_ASIENTO_DEFAULT;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::persistencia::{
    GestorWal, OperacionHuerfana, ResolutorHuerfanas, TipoOperacionWal,
};
use tp_besteffort::red::MotorRecuperado;

const EVENTO: u32 = 1;
const CLIENTE: u32 = 7;
/// A propósito distinto de precio por asiento por cantidad de asientos.
const MONTO: u64 = 4321;
const AHORA: u64 = 1_000;

static CONTADOR_TEMP: AtomicU64 = AtomicU64::new(0);

/// Directorio temporal propio, vacío, para el WAL de una prueba.
fn dir_temporal() -> PathBuf {
    let n = CONTADOR_TEMP.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("tp_besteffort_cliente_{}_{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// "Arranca el nodo": abre el WAL de `dir` y recupera el motor.
fn arrancar(dir: &PathBuf) -> MotorRecuperado {
    let wal = GestorWal::nuevo_con_sincronizacion(dir, false).expect("abrir el WAL");
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    MotorRecuperado::desde_wal(Arc::new(wal), vec![evento]).expect("recuperar el motor")
}

fn solicitud(pedido: u64, asientos: &[u32]) -> SolicitudCompra {
    SolicitudCompra::nuevo(pedido, EVENTO, asientos.to_vec(), CLIENTE, MONTO)
}

/// Datos de la reserva temporal que hay en el WAL del evento, en orden.
fn reservas_del_wal(dir: &PathBuf) -> Vec<(u32, u64)> {
    let wal = GestorWal::nuevo_con_sincronizacion(dir, false).expect("abrir el WAL");
    wal.leer_evento(EVENTO)
        .expect("leer el WAL")
        .into_iter()
        .filter_map(|registro| match registro.tipo {
            TipoOperacionWal::ReservaTemporal {
                cliente_id, monto, ..
            } => Some((cliente_id, monto)),
            _ => None,
        })
        .collect()
}

#[test]
fn una_compra_deja_en_el_wal_el_cliente_y_el_monto() {
    let dir = dir_temporal();
    {
        let nodo = arrancar(&dir);
        let pagos = Arc::new(GestorPagosFalso::nuevo(ResultadoCobro::Aprobado));
        let orquestador = OrquestadorCompra::nuevo(nodo.motor, pagos);

        orquestador
            .comprar(&solicitud(1, &[1, 2]), AHORA)
            .expect("compra");
    }

    assert_eq!(reservas_del_wal(&dir), vec![(CLIENTE, MONTO)]);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn una_reserva_sin_datos_del_comprador_se_registra_con_cliente_y_monto_en_cero() {
    let dir = dir_temporal();
    {
        let nodo = arrancar(&dir);
        nodo.motor
            .reservar_asientos(EVENTO, &[1], 1, AHORA)
            .expect("reserva");
    }

    assert_eq!(reservas_del_wal(&dir), vec![(0, 0)]);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn tras_una_caida_la_reserva_en_vuelo_conserva_cliente_y_monto() {
    let dir = dir_temporal();
    {
        // El cobro queda incierto: la reserva sigue retenida, sin vender ni liberar.
        let nodo = arrancar(&dir);
        let incierto = ResultadoCobro::Incierto {
            motivo: String::from("timeout"),
        };
        let pagos = Arc::new(GestorPagosFalso::nuevo(incierto));
        OrquestadorCompra::nuevo(nodo.motor, pagos)
            .comprar(&solicitud(1, &[1, 2]), AHORA)
            .expect("compra");
    }

    let despues = arrancar(&dir);

    assert_eq!(despues.huerfanas.len(), 1);
    assert_eq!(despues.huerfanas[0].cliente_id, CLIENTE);
    assert_eq!(despues.huerfanas[0].monto, MONTO);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn el_resolutor_cobra_al_cliente_y_el_monto_que_se_registraron() {
    let dir = dir_temporal();
    {
        let nodo = arrancar(&dir);
        let incierto = ResultadoCobro::Incierto {
            motivo: String::from("timeout"),
        };
        let pagos = Arc::new(GestorPagosFalso::nuevo(incierto));
        OrquestadorCompra::nuevo(nodo.motor, pagos)
            .comprar(&solicitud(1, &[1, 2]), AHORA)
            .expect("compra");
    }
    let despues = arrancar(&dir);
    let procesador = GestorPagosFalso::nuevo(ResultadoCobro::Aprobado);

    let resumen =
        ResolutorHuerfanas::resolver(&despues.huerfanas, despues.motor.as_ref(), &procesador);

    assert_eq!(resumen.confirmadas, vec![String::from("TX-1-P1")]);
    let cobros = procesador.cobros_recibidos();
    assert_eq!(cobros.len(), 1);
    assert_eq!(cobros[0].cliente_id, CLIENTE);
    assert_eq!(cobros[0].monto, MONTO);
    // Resuelta, la reserva ya no queda en vuelo en el próximo arranque.
    assert!(arrancar(&dir).huerfanas.is_empty());
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn un_registro_viejo_sin_monto_se_lee_con_monto_cero() {
    let viejo = r#"{"ReservaTemporal":{"cliente_id":7,"asientos":[1,2],"expira_ts":99}}"#;

    let tipo: TipoOperacionWal = serde_json::from_str(viejo).expect("registro viejo");

    assert_eq!(
        tipo,
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 7,
            monto: 0,
            asientos: vec![1, 2],
            expira_ts: 99,
        }
    );
}

#[test]
fn sin_monto_registrado_el_resolutor_cobra_el_precio_por_asiento() {
    let dir = dir_temporal();
    let nodo = arrancar(&dir);
    nodo.motor
        .reservar_asientos(EVENTO, &[1, 2], 1, AHORA)
        .expect("reserva");
    let huerfana = OperacionHuerfana {
        evento_id: EVENTO,
        seq: 1,
        timestamp: AHORA,
        transaccion_id: String::from("TX-1-P1"),
        pedido_id: 1,
        cliente_id: CLIENTE,
        monto: 0,
        asientos: vec![1, 2],
        expira_ts: AHORA + 120_000,
    };
    let procesador = GestorPagosFalso::nuevo(ResultadoCobro::Aprobado);

    ResolutorHuerfanas::resolver(&[huerfana], nodo.motor.as_ref(), &procesador);

    assert_eq!(
        procesador.cobros_recibidos()[0].monto,
        2 * PRECIO_ASIENTO_DEFAULT
    );
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn los_motores_sin_wal_aceptan_los_datos_del_comprador_y_los_ignoran() {
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    let motor = MotorMutex::nuevo(vec![evento]);

    let primera = motor.reservar_asientos_de_cliente(EVENTO, &[1, 2], 1, CLIENTE, MONTO, AHORA);
    let repetida = motor.reservar_asientos_de_cliente(EVENTO, &[1, 2], 1, CLIENTE, MONTO, AHORA);

    assert_eq!(primera.as_ref().map(|r| r.asientos.clone()), Ok(vec![1, 2]));
    // Es idempotente por pedido, igual que `reservar_asientos`.
    assert_eq!(primera, repetida);
}
