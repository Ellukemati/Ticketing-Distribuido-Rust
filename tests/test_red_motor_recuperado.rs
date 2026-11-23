//! Pruebas del arranque con WAL: lo que se vendió antes de una caída se recupera al reiniciar.
//!
//! Una caída se simula soltando el motor y abriendo de nuevo el mismo directorio de WAL, como
//! hace `nodo_backend` al arrancar.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tp_besteffort::constantes::TTL_RESERVA_MS_DEFAULT;
use tp_besteffort::dominio::{ErrorReserva, Evento, MotorReserva, Ticket};
use tp_besteffort::persistencia::GestorWal;
use tp_besteffort::protocolo::{
    ReservarRequestJson, ReservarResponseJson, RespuestaServidor, SolicitudCliente,
};
use tp_besteffort::red::{MotorRecuperado, SesionCliente};

const EVENTO: u32 = 1;
const AHORA: u64 = 1_000;

static CONTADOR_TEMP: AtomicU64 = AtomicU64::new(0);

/// Directorio temporal propio, vacío, para el WAL de una prueba.
fn dir_temporal() -> PathBuf {
    let n = CONTADOR_TEMP.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tp_besteffort_recuperado_{}_{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// "Arranca el nodo": abre el WAL de `dir` y recupera el motor, con un evento de 2 x 5 asientos.
fn arrancar(dir: &PathBuf) -> MotorRecuperado {
    let wal = GestorWal::nuevo_con_sincronizacion(dir, false).expect("abrir el WAL");
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    MotorRecuperado::desde_wal(Arc::new(wal), vec![evento]).expect("recuperar el motor")
}

/// Asientos `(libres, reservados, vendidos)` del evento en el instante `ahora`.
fn conteo(motor: &dyn MotorReserva, ahora: u64) -> (usize, usize, usize) {
    let resumen = motor
        .listar_eventos(ahora)
        .expect("listar")
        .into_iter()
        .find(|r| r.evento_id == EVENTO)
        .expect("el evento está en el catálogo");
    (resumen.libres, resumen.reservados, resumen.vendidos)
}

#[test]
fn un_wal_vacio_arranca_con_el_evento_sin_vender() {
    let dir = dir_temporal();

    let recuperado = arrancar(&dir);

    assert_eq!(recuperado.ultimo_pedido, 0);
    assert_eq!(recuperado.registros_aplicados, 0);
    assert!(recuperado.huerfanas.is_empty());
    assert_eq!(conteo(recuperado.motor.as_ref(), AHORA), (10, 0, 0));
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn tras_una_caida_se_recuperan_ventas_ingresos_reservas_y_numeracion() {
    let dir = dir_temporal();

    // Antes de la caída: una venta con un ingreso, una liberación y una reserva en vuelo.
    let tickets: Vec<Ticket> = {
        let antes = arrancar(&dir);
        let motor = &antes.motor;
        motor.reservar_asientos(EVENTO, &[1, 2], 1, AHORA).unwrap();
        let tickets = motor.confirmar_reserva(EVENTO, 1).unwrap();
        assert_eq!(
            motor.validar_ingreso(EVENTO, &tickets[0].ticket_id, 7),
            Ok(true)
        );
        motor.reservar_asientos(EVENTO, &[3], 2, AHORA).unwrap();
        motor.liberar_reserva(EVENTO, 2).unwrap();
        motor.reservar_asientos(EVENTO, &[4, 5], 3, AHORA).unwrap();
        tickets
    };

    // Después: el nodo reinicia y encuentra todo como estaba.
    let despues = arrancar(&dir);
    let motor = &despues.motor;
    assert_eq!(despues.ultimo_pedido, 3);
    assert_eq!(despues.huerfanas.len(), 1);
    assert_eq!(despues.huerfanas[0].pedido_id, 3);
    assert_eq!(despues.huerfanas[0].asientos, vec![4, 5]);
    assert_eq!(conteo(motor.as_ref(), AHORA), (6, 2, 2));
    // El ingreso ya registrado también se recupera (se vuelve a contar al reproducir el WAL).
    let ingresados = motor
        .listar_eventos(AHORA)
        .expect("listar")
        .into_iter()
        .find(|r| r.evento_id == EVENTO)
        .expect("el evento está en el catálogo")
        .ingresados;
    assert_eq!(ingresados, 1);

    // El ticket que ya entró no vuelve a entrar; el que no entró todavía, sí.
    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[0].ticket_id, 7),
        Ok(false)
    );
    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[1].ticket_id, 7),
        Ok(true)
    );
    // Lo vendido y lo retenido no se puede volver a tomar.
    assert_eq!(
        motor.reservar_asientos(EVENTO, &[1], 10, AHORA).err(),
        Some(ErrorReserva::AsientoNoDisponible(1))
    );
    assert_eq!(
        motor.reservar_asientos(EVENTO, &[4], 11, AHORA).err(),
        Some(ErrorReserva::AsientoNoDisponible(4))
    );
    // Lo liberado antes de la caída vuelve a estar disponible.
    assert!(motor.reservar_asientos(EVENTO, &[3], 12, AHORA).is_ok());
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn una_reserva_recuperada_se_puede_confirmar_y_queda_en_el_wal() {
    let dir = dir_temporal();
    {
        let antes = arrancar(&dir);
        antes
            .motor
            .reservar_asientos(EVENTO, &[4, 5], 3, AHORA)
            .unwrap();
    }

    // Primer reinicio: la reserva está en vuelo y se confirma.
    {
        let primero = arrancar(&dir);
        assert_eq!(primero.huerfanas.len(), 1);
        let tickets = primero
            .motor
            .confirmar_reserva(EVENTO, 3)
            .expect("confirmar");
        assert_eq!(tickets.len(), 2);
    }

    // Segundo reinicio: la confirmación se escribió, así que ya no hay nada en vuelo.
    let segundo = arrancar(&dir);
    assert!(segundo.huerfanas.is_empty());
    assert_eq!(conteo(segundo.motor.as_ref(), AHORA), (8, 0, 2));
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn una_reserva_recuperada_ya_vencida_deja_sus_asientos_a_la_venta() {
    let dir = dir_temporal();
    {
        let antes = arrancar(&dir);
        antes
            .motor
            .reservar_asientos(EVENTO, &[4, 5], 3, AHORA)
            .unwrap();
    }

    let despues = arrancar(&dir);
    let vencida = AHORA + TTL_RESERVA_MS_DEFAULT;
    // Con el TTL cumplido los asientos cuentan como libres y otro pedido los puede tomar.
    assert_eq!(conteo(despues.motor.as_ref(), vencida), (10, 0, 0));
    assert!(despues
        .motor
        .reservar_asientos(EVENTO, &[4, 5], 20, vencida)
        .is_ok());
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn la_sesion_sigue_numerando_los_pedidos_desde_el_ultimo_del_wal() {
    let dir = dir_temporal();
    {
        let antes = arrancar(&dir);
        antes
            .motor
            .reservar_asientos(EVENTO, &[1], 7, AHORA)
            .unwrap();
        antes.motor.confirmar_reserva(EVENTO, 7).unwrap();
    }

    let despues = arrancar(&dir);
    let sesion = SesionCliente::nuevo(despues.motor).con_ultimo_pedido(despues.ultimo_pedido);
    let compra = ReservarRequestJson::nuevo(EVENTO, vec![2], 5);
    let respuesta = sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(compra));

    match respuesta {
        RespuestaServidor::ResultadoReserva(ReservarResponseJson { transaccion_id, .. }) => {
            assert_eq!(transaccion_id, "TX-1-P8");
        }
        otra => panic!("se esperaba un resultado de reserva, no {otra:?}"),
    }
    let _ = fs::remove_dir_all(dir);
}
