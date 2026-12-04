//! Casos de concurrencia compartidos (`tests/comun`) ejecutados sobre `MotorDesacoplado`.
//!
//! Además de K1 a K7, verifica las reglas de catálogo (`cat1`, `cat2`) y que ventas,
//! molinetes y lecturas de resumen en paralelo mantienen siempre `ingresados <= vendidos`.

mod comun;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use tp_besteffort::concurrencia::MotorDesacoplado;
use tp_besteffort::constantes::{EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS};
use tp_besteffort::dominio::{ErrorReserva, Evento, MotorReserva, Ticket};

const EVENTO: u32 = 1;
const OTRO_EVENTO: u32 = 2;
const EVENTO_INEXISTENTE: u32 = 99;

/// Motor nuevo con los eventos 1 y 2, ambos con la grilla por defecto.
fn motor() -> Arc<MotorDesacoplado> {
    let eventos = [EVENTO, OTRO_EVENTO]
        .into_iter()
        .map(|id| {
            Evento::nuevo(
                id,
                "Evento de prueba",
                EVENTO_DEFAULT_FILAS,
                EVENTO_DEFAULT_ASIENTOS_POR_FILA,
            )
            .expect("grilla válida")
        })
        .collect();
    Arc::new(MotorDesacoplado::nuevo(eventos))
}

#[test]
fn k1_mismos_asientos_un_solo_ganador() {
    comun::con_limite(motor(), |m| {
        comun::k1_mismos_asientos_un_solo_ganador(m, EVENTO)
    });
}

#[test]
fn k2_conjuntos_solapados_no_se_cuelgan_ni_se_pisan() {
    comun::con_limite(motor(), |m| {
        comun::k2_conjuntos_solapados_no_se_cuelgan_ni_se_pisan(m, EVENTO)
    });
}

#[test]
fn k3_venta_hasta_agotar_no_sobrevende() {
    comun::con_limite(motor(), |m| {
        comun::k3_venta_hasta_agotar_no_sobrevende(m, EVENTO)
    });
}

#[test]
fn k4_mismo_pedido_en_paralelo_confirma_una_sola_vez() {
    comun::con_limite(motor(), |m| {
        comun::k4_mismo_pedido_en_paralelo_confirma_una_sola_vez(m, EVENTO)
    });
}

#[test]
fn k5_un_ticket_entra_una_sola_vez() {
    comun::con_limite(motor(), |m| {
        comun::k5_un_ticket_entra_una_sola_vez(m, EVENTO)
    });
}

#[test]
fn k6_confirmar_y_liberar_en_carrera() {
    comun::con_limite(motor(), |m| {
        comun::k6_confirmar_y_liberar_en_carrera(m, EVENTO)
    });
}

#[test]
fn k7_eventos_independientes() {
    comun::con_limite(motor(), |m| {
        comun::k7_eventos_independientes(m, &[EVENTO, OTRO_EVENTO])
    });
}

#[test]
fn cat1_un_evento_inexistente_se_rechaza_en_todas_las_operaciones() {
    let motor = motor();
    let error = ErrorReserva::EventoInexistente(EVENTO_INEXISTENTE);

    assert_eq!(
        motor.sugerir_asientos(EVENTO_INEXISTENTE, 1, 0).err(),
        Some(error.clone())
    );
    assert_eq!(
        motor
            .reservar_asientos(EVENTO_INEXISTENTE, &[1], 1, 0)
            .err(),
        Some(error.clone())
    );
    assert_eq!(
        motor.confirmar_reserva(EVENTO_INEXISTENTE, 1).err(),
        Some(error.clone())
    );
    assert_eq!(
        motor.liberar_reserva(EVENTO_INEXISTENTE, 1),
        Err(error.clone())
    );
    assert_eq!(
        motor.puede_ingresar(EVENTO_INEXISTENTE, "EV99-S1-P1"),
        Ok(false)
    );
    assert_eq!(
        motor.validar_ingreso(EVENTO_INEXISTENTE, "EV99-S1-P1", 1),
        Ok(false)
    );
}

#[test]
fn cat2_un_ticket_solo_vale_en_su_evento() {
    let motor = motor();
    motor
        .reservar_asientos(EVENTO, &[1], 1, 0)
        .expect("reserva");
    let ticket_id = Ticket::emitir(EVENTO, 1, 1).ticket_id;
    motor.confirmar_reserva(EVENTO, 1).expect("confirmación");

    assert_eq!(motor.puede_ingresar(OTRO_EVENTO, &ticket_id), Ok(false));
    assert_eq!(motor.validar_ingreso(OTRO_EVENTO, &ticket_id, 1), Ok(false));
    // El rechazo en otro evento no consumió el ticket.
    assert_eq!(motor.puede_ingresar(EVENTO, &ticket_id), Ok(true));
    assert_eq!(motor.validar_ingreso(EVENTO, &ticket_id, 1), Ok(true));
    assert_eq!(motor.puede_ingresar(EVENTO, &ticket_id), Ok(false));
}

/// Compras, molinetes y lecturas de resumen en paralelo sobre el mismo evento: verifica que
/// leer `ingresados` antes del lock de asientos mantiene `ingresados <= vendidos` en cada foto.
#[test]
fn ventas_molinetes_y_resumenes_en_paralelo_mantienen_ingresados_menor_o_igual_a_vendidos() {
    const TOTAL: u32 = 400;
    let evento = Evento::nuevo(EVENTO, "Masivo", 20, 20).expect("grilla válida");
    let motor = Arc::new(MotorDesacoplado::nuevo(vec![evento]));
    let listo = Arc::new(AtomicBool::new(false));
    let barrera = Arc::new(Barrier::new(5));
    let ingresados_reales = Arc::new(AtomicUsize::new(0));

    thread::scope(|s| {
        // 2 vendedores compran asientos disjuntos y los pasan enseguida por el molinete.
        for hilo in 0..2u32 {
            let (motor, barrera, ingresados_reales) = (&motor, &barrera, &ingresados_reales);
            s.spawn(move || {
                barrera.wait();
                for offset in 0..(TOTAL / 2) {
                    let asiento = hilo * (TOTAL / 2) + offset + 1;
                    let pedido = u64::from(asiento);
                    motor
                        .reservar_asientos(EVENTO, &[asiento], pedido, 0)
                        .expect("reserva");
                    let tickets = motor.confirmar_reserva(EVENTO, pedido).expect("confirmar");
                    if motor
                        .validar_ingreso(EVENTO, &tickets[0].ticket_id, hilo + 1)
                        .expect("validar")
                    {
                        ingresados_reales.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }

        // 2 lectores consultan `listar_eventos` sin pausa mientras las ventas y molinetes avanzan.
        for _ in 0..2 {
            let (motor, barrera, listo) = (&motor, &barrera, &listo);
            s.spawn(move || {
                barrera.wait();
                while !listo.load(Ordering::Acquire) {
                    let resumenes = motor.listar_eventos(0).expect("listar");
                    let r = &resumenes[0];
                    assert_eq!(r.libres + r.reservados + r.vendidos, r.total);
                    assert!(
                        r.ingresados <= r.vendidos,
                        "ingresados ({}) superó a vendidos ({})",
                        r.ingresados,
                        r.vendidos
                    );
                }
            });
        }

        barrera.wait();
        // Esperamos a que se vendan e ingresen todos los asientos para detener a los lectores.
        while ingresados_reales.load(Ordering::Relaxed) < TOTAL as usize {
            thread::yield_now();
        }
        listo.store(true, Ordering::Release);
    });

    let final_ = &motor.listar_eventos(0).expect("listar final")[0];
    assert_eq!(final_.vendidos, TOTAL as usize);
    assert_eq!(final_.ingresados, TOTAL as usize);
    assert_eq!(final_.libres, 0);
    assert_eq!(final_.reservados, 0);
}
