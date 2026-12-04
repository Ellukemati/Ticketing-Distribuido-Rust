//! Pruebas de los motores construidos desde estados ya existentes, como los de un WAL recuperado.

use std::sync::{Arc, Barrier};
use std::thread;
use tp_besteffort::concurrencia::{EstadoEvento, MotorDesacoplado, MotorMpsc, MotorMutex};
use tp_besteffort::constantes::TTL_RESERVA_MS_DEFAULT;
use tp_besteffort::dominio::{ErrorReserva, Evento, MotorReserva, Ticket};

const EVENTO: u32 = 1;
const OTRO_EVENTO: u32 = 2;
const AHORA: u64 = 0;
const CONCURRENTES: u64 = 8;

/// Estado con historia: asientos 1 y 2 vendidos (el ticket del 1 ya se usó), asiento 3
/// reservado por un pedido sin cerrar y el resto libre. Devuelve también los tickets.
fn estado_con_historia(evento_id: u32) -> (EstadoEvento, Vec<Ticket>) {
    let evento = Evento::nuevo(evento_id, "Partido de prueba", 2, 5).expect("grilla válida");
    let mut estado = EstadoEvento::nuevo(evento);
    estado
        .reservar(1, &[1, 2], AHORA, TTL_RESERVA_MS_DEFAULT)
        .expect("reserva del pedido 1");
    let tickets = estado.confirmar(1).expect("confirmación del pedido 1");
    assert!(estado.validar_ingreso(&tickets[0].ticket_id));
    estado
        .reservar(2, &[3], AHORA, TTL_RESERVA_MS_DEFAULT)
        .expect("reserva del pedido 2");
    (estado, tickets)
}

fn con_mutex(estados: Vec<EstadoEvento>) -> Arc<dyn MotorReserva> {
    Arc::new(MotorMutex::desde_estados(estados))
}

fn con_mpsc(estados: Vec<EstadoEvento>) -> Arc<dyn MotorReserva> {
    Arc::new(MotorMpsc::desde_estados(estados))
}

fn con_desacoplado(estados: Vec<EstadoEvento>) -> Arc<dyn MotorReserva> {
    Arc::new(MotorDesacoplado::desde_estados(estados))
}

/// Motor recuperado con un solo evento, y los tickets que ya tenía emitidos.
fn recuperado(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) -> (Arc<dyn MotorReserva>, Vec<Ticket>) {
    let (estado, tickets) = estado_con_historia(EVENTO);
    (construir(vec![estado]), tickets)
}

fn un_asiento_vendido_no_se_puede_reservar(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (motor, _) = recuperado(construir);

    assert_eq!(
        motor.reservar_asientos(EVENTO, &[1], 9, AHORA),
        Err(ErrorReserva::AsientoNoDisponible(1))
    );
}

fn un_ticket_sin_usar_entra_una_sola_vez(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (motor, tickets) = recuperado(construir);

    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[1].ticket_id, 1),
        Ok(true)
    );
    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[1].ticket_id, 1),
        Ok(false)
    );
}

fn un_ticket_ya_usado_no_vuelve_a_entrar(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (motor, tickets) = recuperado(construir);
    // Un ticket desconocido y uno usado dan el mismo `false`: esta comprobación asegura que
    // los tickets sí se recuperaron, así el `false` del usado es por haberse usado.
    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[1].ticket_id, 1),
        Ok(true)
    );

    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[0].ticket_id, 1),
        Ok(false)
    );
}

fn una_reserva_pendiente_retiene_su_asiento(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (motor, _) = recuperado(construir);

    assert_eq!(
        motor.reservar_asientos(EVENTO, &[3], 9, AHORA),
        Err(ErrorReserva::AsientoNoDisponible(3))
    );
}

fn una_reserva_pendiente_se_puede_confirmar(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (motor, _) = recuperado(construir);

    let tickets = motor
        .confirmar_reserva(EVENTO, 2)
        .expect("el pedido 2 sigue reservado");

    assert_eq!(tickets.len(), 1);
    assert_eq!(tickets[0].asiento_id, 3);
    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[0].ticket_id, 1),
        Ok(true)
    );
}

fn una_reserva_pendiente_se_puede_liberar(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (motor, _) = recuperado(construir);
    // Sin esta comprobación el test pasaría aunque la reserva no se hubiera recuperado:
    // liberar un pedido desconocido también devuelve `Ok`.
    assert_eq!(
        motor.reservar_asientos(EVENTO, &[3], 9, AHORA),
        Err(ErrorReserva::AsientoNoDisponible(3))
    );

    assert_eq!(motor.liberar_reserva(EVENTO, 2), Ok(()));

    assert!(motor.reservar_asientos(EVENTO, &[3], 9, AHORA).is_ok());
}

fn los_asientos_libres_se_pueden_reservar(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (motor, _) = recuperado(construir);

    assert!(motor.reservar_asientos(EVENTO, &[4, 5], 9, AHORA).is_ok());
}

fn varios_estados_son_eventos_independientes(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (con_historia, _) = estado_con_historia(EVENTO);
    let nuevo = EstadoEvento::nuevo(
        Evento::nuevo(OTRO_EVENTO, "Otro partido", 2, 5).expect("grilla válida"),
    );
    let motor = construir(vec![con_historia, nuevo]);

    // El asiento 1 está vendido en el primer evento y libre en el segundo.
    assert!(motor.reservar_asientos(EVENTO, &[1], 9, AHORA).is_err());
    assert!(motor.reservar_asientos(OTRO_EVENTO, &[1], 9, AHORA).is_ok());
    assert_eq!(
        motor.reservar_asientos(3, &[1], 9, AHORA),
        Err(ErrorReserva::EventoInexistente(3))
    );
}

fn si_dos_estados_tienen_el_mismo_id_queda_el_ultimo(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (con_historia, _) = estado_con_historia(EVENTO);
    let vacio =
        EstadoEvento::nuevo(Evento::nuevo(EVENTO, "Partido vacío", 2, 5).expect("grilla válida"));
    let motor = construir(vec![con_historia, vacio]);

    // El estado vacío pisó al que tenía historia: el asiento 1 está libre.
    assert!(motor.reservar_asientos(EVENTO, &[1], 9, AHORA).is_ok());
}

fn compradores_concurrentes_se_disputan_los_asientos_libres(
    construir: fn(Vec<EstadoEvento>) -> Arc<dyn MotorReserva>,
) {
    let (motor, _) = recuperado(construir);
    let largada = Barrier::new(CONCURRENTES as usize);

    let ganadores = thread::scope(|alcance| {
        let hilos: Vec<_> = (10..10 + CONCURRENTES)
            .map(|pedido| {
                let (motor, largada) = (&motor, &largada);
                alcance.spawn(move || {
                    largada.wait();
                    motor
                        .reservar_asientos(EVENTO, &[4, 5], pedido, AHORA)
                        .is_ok()
                })
            })
            .collect::<Vec<_>>();
        hilos
            .into_iter()
            .map(|hilo| hilo.join().expect("el comprador no entró en pánico"))
            .filter(|&gano| gano)
            .count()
    });

    assert_eq!(ganadores, 1);
    // La disputa no alteró lo recuperado: vendidos y reservado siguen sin estar disponibles.
    for asiento in [1, 2, 3] {
        assert_eq!(
            motor.reservar_asientos(EVENTO, &[asiento], 99, AHORA),
            Err(ErrorReserva::AsientoNoDisponible(asiento))
        );
    }
}

macro_rules! para_todos_los_motores {
    ($($caso:ident),+ $(,)?) => {
        mod mutex {
            use super::*;
            $(
                #[test]
                fn $caso() {
                    super::$caso(con_mutex);
                }
            )+
        }
        mod mpsc {
            use super::*;
            $(
                #[test]
                fn $caso() {
                    super::$caso(con_mpsc);
                }
            )+
        }
        mod desacoplado {
            use super::*;
            $(
                #[test]
                fn $caso() {
                    super::$caso(con_desacoplado);
                }
            )+
        }
    };
}

para_todos_los_motores!(
    un_asiento_vendido_no_se_puede_reservar,
    un_ticket_sin_usar_entra_una_sola_vez,
    un_ticket_ya_usado_no_vuelve_a_entrar,
    una_reserva_pendiente_retiene_su_asiento,
    una_reserva_pendiente_se_puede_confirmar,
    una_reserva_pendiente_se_puede_liberar,
    los_asientos_libres_se_pueden_reservar,
    varios_estados_son_eventos_independientes,
    si_dos_estados_tienen_el_mismo_id_queda_el_ultimo,
    compradores_concurrentes_se_disputan_los_asientos_libres,
);
