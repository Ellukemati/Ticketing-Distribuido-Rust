//! Casos de concurrencia compartidos por todas las variantes de `MotorReserva`.
//!
//! Cada caso (`k1` a `k7`) recibe el motor como `&dyn MotorReserva`, así que el mismo
//! código se reutiliza contra el mock y contra cada variante de sincronización. Un
//! archivo de tests de integración lo incluye con `mod comun;`.
//!
//! Los casos asumen que el motor tiene los eventos pedidos, recién creados, con una
//! grilla de `EVENTO_DEFAULT_FILAS` x `EVENTO_DEFAULT_ASIENTOS_POR_FILA` asientos libres.
//! Los hilos arrancan juntos con un `Barrier` para maximizar la contención, y como el
//! tiempo es un parámetro todos usan `AHORA`, por lo que ninguna reserva vence.
//!
//! Desde el trait solo se observan resultados (`Ok`/`Err`, tickets y sugerencias), no
//! el estado interno, así que los invariantes se verifican con tickets únicos,
//! conteos y `SinDisponibilidad`.

use std::collections::HashSet;
use std::sync::mpsc;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;
use tp_besteffort::constantes::{EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS};
use tp_besteffort::dominio::{ErrorReserva, MotorReserva, PedidoId, Sugerencia, Ticket};

/// Cantidad de asientos de cada evento que usan estos casos.
const CAPACIDAD: usize = (EVENTO_DEFAULT_FILAS * EVENTO_DEFAULT_ASIENTOS_POR_FILA) as usize;

/// Instante que reciben todas las operaciones: nada vence durante la prueba.
const AHORA: u64 = 0;

/// Tiempo máximo que puede tardar un caso antes de darlo por colgado.
const LIMITE_DE_TIEMPO: Duration = Duration::from_secs(30);

/// Ejecuta `prueba` sobre `motor` en otro hilo y falla si tarda más de [`LIMITE_DE_TIEMPO`].
///
/// Un deadlock no hace fallar un test: lo deja colgado. Con este límite se convierte en un
/// fallo con mensaje. El límite cubre también el `Drop` del motor, que se ejecuta antes del
/// aviso de fin. Si la prueba entra en pánico, el pánico se propaga a quien llama.
pub fn con_limite<M, F>(motor: Arc<M>, prueba: F)
where
    M: MotorReserva + 'static,
    F: FnOnce(&M) + Send + 'static,
{
    con_limite_de(LIMITE_DE_TIEMPO, motor, prueba)
}

/// Igual que [`con_limite`], pero con un `limite` propio (por ejemplo, uno corto para
/// los tests que esperan un deadlock).
pub fn con_limite_de<M, F>(limite: Duration, motor: Arc<M>, prueba: F)
where
    M: MotorReserva + 'static,
    F: FnOnce(&M) + Send + 'static,
{
    let (fin, espera) = mpsc::channel();
    let hilo = thread::spawn(move || {
        prueba(motor.as_ref());
        // Se suelta el motor antes de avisar, para que el límite también cubra su `Drop`
        // (por ejemplo, el `join` de los hilos dueños de `MotorMpsc`).
        drop(motor);
        // Si nadie espera ya el aviso, el test ya falló por tiempo.
        let _ = fin.send(());
    });
    match espera.recv_timeout(limite) {
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("el caso superó {limite:?}: posible deadlock")
        }
        _ => {
            if let Err(causa) = hilo.join() {
                std::panic::resume_unwind(causa);
            }
        }
    }
}

/// Lanza `hilos` hilos que esperan en una barrera y ejecutan a la vez `tarea(indice)`.
///
/// Devuelve los resultados en orden de índice. Si algún hilo entra en pánico, falla.
fn en_grupo<T, F>(hilos: usize, tarea: F) -> Vec<T>
where
    T: Send,
    F: Fn(usize) -> T + Sync,
{
    let barrera = Barrier::new(hilos);
    thread::scope(|s| {
        let mut manejadores = Vec::with_capacity(hilos);
        for indice in 0..hilos {
            let (barrera, tarea) = (&barrera, &tarea);
            manejadores.push(s.spawn(move || {
                barrera.wait();
                tarea(indice)
            }));
        }
        manejadores
            .into_iter()
            .map(|manejador| manejador.join().expect("hilo de prueba sin pánico"))
            .collect()
    })
}

/// Identificador de pedido del hilo `indice` (empieza en 1).
fn pedido(indice: usize) -> PedidoId {
    indice as PedidoId + 1
}

/// Identificador de pedido único por evento, hilo e intento, para `llenar_evento`.
fn pedido_de(evento: u32, hilo: usize, intento: u64) -> PedidoId {
    PedidoId::from(evento) * 1_000_000_000 + hilo as PedidoId * 1_000_000 + intento
}

/// Pide una sugerencia de 2 asientos y, si no alcanzan, de 1. `None` si no queda ninguno libre.
fn sugerir_hasta_agotar(motor: &dyn MotorReserva, evento: u32) -> Option<Sugerencia> {
    match motor.sugerir_asientos(evento, 2, AHORA) {
        Ok(sugerencia) => Some(sugerencia),
        Err(ErrorReserva::SinDisponibilidad(_)) => match motor.sugerir_asientos(evento, 1, AHORA) {
            Ok(sugerencia) => Some(sugerencia),
            Err(ErrorReserva::SinDisponibilidad(_)) => None,
            Err(error) => panic!("sugerir falló: {error}"),
        },
        Err(error) => panic!("sugerir falló: {error}"),
    }
}

/// Compra todo el evento con `hilos` hilos y devuelve todos los tickets que obtuvieron.
///
/// Cada hilo repite sugerir, reservar y confirmar hasta que no queda nada libre. Perder una
/// carrera por un asiento (`AsientoNoDisponible`) es normal y se reintenta con otra sugerencia.
fn llenar_evento(motor: &dyn MotorReserva, evento: u32, hilos: usize) -> Vec<Ticket> {
    let por_hilo = en_grupo(hilos, |hilo| {
        let mut tickets = Vec::new();
        let mut intento = 0;
        while let Some(sugerencia) = sugerir_hasta_agotar(motor, evento) {
            intento += 1;
            let pedido = pedido_de(evento, hilo, intento);
            match motor.reservar_asientos(evento, &sugerencia.asientos, pedido, AHORA) {
                Ok(_) => tickets.extend(
                    motor
                        .confirmar_reserva(evento, pedido)
                        .expect("confirmar una reserva propia y vigente"),
                ),
                Err(ErrorReserva::AsientoNoDisponible(_)) => {}
                Err(error) => panic!("reservar falló: {error}"),
            }
        }
        tickets
    });
    por_hilo.into_iter().flatten().collect()
}

/// Verifica que `tickets` cubra todo el evento, sin asientos ni tickets repetidos.
fn verificar_venta_completa(motor: &dyn MotorReserva, evento: u32, tickets: &[Ticket]) {
    assert_eq!(
        tickets.len(),
        CAPACIDAD,
        "se vendió más o menos que la capacidad"
    );
    let asientos: HashSet<u32> = tickets.iter().map(|t| t.asiento_id).collect();
    assert_eq!(
        asientos.len(),
        CAPACIDAD,
        "un asiento quedó en más de un ticket"
    );
    let ids: HashSet<&str> = tickets.iter().map(|t| t.ticket_id.as_str()).collect();
    assert_eq!(ids.len(), CAPACIDAD, "un ticket se emitió más de una vez");
    assert!(
        tickets.iter().all(|t| t.evento_id == evento),
        "un ticket quedó asociado a otro evento"
    );
    assert_eq!(
        motor.sugerir_asientos(evento, 1, AHORA),
        Err(ErrorReserva::SinDisponibilidad(1)),
        "con todo vendido no debe quedar nada para sugerir"
    );
}

/// K1: 64 hilos piden los mismos 3 asientos con pedidos distintos.
///
/// Debe ganar exactamente uno. Los demás reciben `AsientoNoDisponible` y no pueden confirmar.
pub fn k1_mismos_asientos_un_solo_ganador(motor: &dyn MotorReserva, evento: u32) {
    const HILOS: usize = 64;
    const ASIENTOS: [u32; 3] = [1, 2, 3];

    let resultados = en_grupo(HILOS, |i| {
        motor.reservar_asientos(evento, &ASIENTOS, pedido(i), AHORA)
    });

    let ganadores: Vec<PedidoId> = resultados
        .iter()
        .filter_map(|r| r.as_ref().ok().map(|reserva| reserva.pedido))
        .collect();
    assert_eq!(ganadores.len(), 1, "debe haber un único ganador");
    for resultado in resultados.iter().filter(|r| r.is_err()) {
        assert!(
            matches!(resultado, Err(ErrorReserva::AsientoNoDisponible(_))),
            "un perdedor falló por otro motivo: {resultado:?}"
        );
    }

    let ganador = ganadores[0];
    for i in (0..HILOS).filter(|&i| pedido(i) != ganador) {
        assert_eq!(
            motor.confirmar_reserva(evento, pedido(i)),
            Err(ErrorReserva::ReservaNoVigente(pedido(i)))
        );
    }
    let tickets = motor
        .confirmar_reserva(evento, ganador)
        .expect("el ganador confirma");
    let vendidos: Vec<u32> = tickets.iter().map(|t| t.asiento_id).collect();
    assert_eq!(vendidos, ASIENTOS);

    let sugerencia = motor
        .sugerir_asientos(evento, 3, AHORA)
        .expect("quedan asientos libres");
    assert!(
        sugerencia.asientos.iter().all(|a| !ASIENTOS.contains(a)),
        "se sugirió un asiento ya vendido"
    );
}

/// K2: conjuntos solapados pedidos en órdenes opuestos (`[1,2]`, `[2,1]`, `[2,3]`...).
///
/// No debe colgarse (ver [`con_limite`]), los conjuntos ganadores deben ser disjuntos y los
/// perdedores no deben haber dejado asientos retenidos: la reserva es todo o nada.
pub fn k2_conjuntos_solapados_no_se_cuelgan_ni_se_pisan(motor: &dyn MotorReserva, evento: u32) {
    const HILOS: usize = 40;
    const CONJUNTOS: [&[u32]; 5] = [&[1, 2], &[2, 1], &[2, 3], &[3, 4], &[4, 1]];

    let resultados = en_grupo(HILOS, |i| {
        motor.reservar_asientos(evento, CONJUNTOS[i % CONJUNTOS.len()], pedido(i), AHORA)
    });

    let mut ocupados = HashSet::new();
    for resultado in &resultados {
        match resultado {
            Ok(reserva) => {
                for &asiento in &reserva.asientos {
                    assert!(
                        ocupados.insert(asiento),
                        "el asiento {asiento} se asignó a dos pedidos"
                    );
                }
            }
            Err(error) => assert!(
                matches!(error, ErrorReserva::AsientoNoDisponible(_)),
                "un perdedor falló por otro motivo: {error:?}"
            ),
        }
    }
    assert!(!ocupados.is_empty(), "al menos un pedido debía ganar");

    // Los asientos que ningún ganador tomó tienen que estar libres.
    for asiento in (1..=4).filter(|a| !ocupados.contains(a)) {
        motor
            .reservar_asientos(evento, &[asiento], 10_000 + PedidoId::from(asiento), AHORA)
            .expect("un perdedor dejó el asiento retenido");
    }
}

/// K3: más hilos que asientos compran todo el evento compitiendo entre sí.
///
/// Se deben entregar exactamente `CAPACIDAD` tickets, sin asientos repetidos.
pub fn k3_venta_hasta_agotar_no_sobrevende(motor: &dyn MotorReserva, evento: u32) {
    let tickets = llenar_evento(motor, evento, 32);
    verificar_venta_completa(motor, evento, &tickets);
}

/// K4: el mismo pedido reserva y confirma desde 8 hilos a la vez.
///
/// Mientras la reserva está activa, todos reciben el mismo resultado; al confirmar en paralelo,
/// exactamente un hilo cierra la venta y los demás reciben `ReservaNoVigente`.
pub fn k4_mismo_pedido_en_paralelo_confirma_una_sola_vez(motor: &dyn MotorReserva, evento: u32) {
    const HILOS: usize = 8;
    const PEDIDO: PedidoId = 77;
    const ASIENTOS: [u32; 3] = [5, 6, 7];

    let reservas = en_grupo(HILOS, |_| {
        motor.reservar_asientos(evento, &ASIENTOS, PEDIDO, AHORA)
    });
    let esperada = reservas[0]
        .clone()
        .expect("la reserva del pedido debe aceptarse");
    for reserva in &reservas {
        assert_eq!(reserva, &Ok(esperada.clone()));
    }

    let confirmaciones = en_grupo(HILOS, |_| motor.confirmar_reserva(evento, PEDIDO));
    let esperados: Vec<Ticket> = ASIENTOS
        .iter()
        .map(|&asiento| Ticket::emitir(evento, asiento, PEDIDO))
        .collect();
    let exitosas: Vec<_> = confirmaciones
        .iter()
        .filter(|resultado| resultado.is_ok())
        .collect();
    assert_eq!(exitosas, vec![&Ok(esperados)]);
    for rechazo in confirmaciones.iter().filter(|resultado| resultado.is_err()) {
        assert_eq!(rechazo, &Err(ErrorReserva::ReservaNoVigente(PEDIDO)));
    }
}

/// K5: 16 hilos validan el mismo ticket mientras otros 4 intentan confirmar de nuevo el pedido.
///
/// Debe entrar exactamente uno, y los reintentos de confirmación se rechazan sin volver a
/// habilitar el ticket.
pub fn k5_un_ticket_entra_una_sola_vez(motor: &dyn MotorReserva, evento: u32) {
    const VALIDADORES: usize = 16;
    const RECONFIRMADORES: usize = 4;
    const PEDIDO: PedidoId = 5;

    motor
        .reservar_asientos(evento, &[1], PEDIDO, AHORA)
        .expect("reserva");
    let tickets = motor
        .confirmar_reserva(evento, PEDIDO)
        .expect("confirmación");
    assert_eq!(tickets.len(), 1);
    let ticket_id = tickets[0].ticket_id.clone();

    // Los validadores devuelven si entraron; los reconfirmadores devuelven siempre `false`.
    let entradas = en_grupo(VALIDADORES + RECONFIRMADORES, |i| {
        if i < VALIDADORES {
            motor
                .validar_ingreso(evento, &ticket_id, i as u32)
                .expect("validar ingreso")
        } else {
            assert_eq!(
                motor.confirmar_reserva(evento, PEDIDO),
                Err(ErrorReserva::ReservaNoVigente(PEDIDO))
            );
            false
        }
    });

    assert_eq!(
        entradas.iter().filter(|&&entro| entro).count(),
        1,
        "el ticket debía entrar exactamente una vez"
    );
    assert_eq!(motor.validar_ingreso(evento, &ticket_id, 1), Ok(false));
}

/// K6: `confirmar` y `liberar` del mismo pedido en carrera, repetido en 100 rondas.
///
/// Solo hay dos resultados válidos: ganó `confirmar` (y `liberar` no tocó el asiento vendido)
/// o ganó `liberar` (y `confirmar` falló con `ReservaNoVigente`). El asiento debe quedar
/// coherente con el ganador de la carrera.
pub fn k6_confirmar_y_liberar_en_carrera(motor: &dyn MotorReserva, evento: u32) {
    const RONDAS: usize = 100;
    const OFFSET_OTRO_PEDIDO: PedidoId = 1_000_000;

    for ronda in 0..RONDAS {
        let asiento = ronda as u32 + 1;
        let pedido = pedido(ronda);
        let otro_pedido = pedido + OFFSET_OTRO_PEDIDO;
        motor
            .reservar_asientos(evento, &[asiento], pedido, AHORA)
            .expect("reserva inicial");

        let barrera = Barrier::new(2);
        let (confirmacion, liberacion) = thread::scope(|s| {
            let confirmar = s.spawn(|| {
                barrera.wait();
                motor.confirmar_reserva(evento, pedido)
            });
            let liberar = s.spawn(|| {
                barrera.wait();
                motor.liberar_reserva(evento, pedido)
            });
            (
                confirmar.join().expect("hilo de confirmar sin pánico"),
                liberar.join().expect("hilo de liberar sin pánico"),
            )
        });

        match (confirmacion, liberacion) {
            (Ok(tickets), Ok(())) => {
                assert_eq!(tickets.len(), 1);
                assert_eq!(
                    motor.reservar_asientos(evento, &[asiento], otro_pedido, AHORA),
                    Err(ErrorReserva::AsientoNoDisponible(asiento)),
                    "un asiento vendido no puede reservarse"
                );
                assert_eq!(
                    motor.validar_ingreso(evento, &tickets[0].ticket_id, 1),
                    Ok(true)
                );
            }
            (Err(ErrorReserva::ReservaNoVigente(p)), Ok(())) => {
                assert_eq!(p, pedido);
                motor
                    .reservar_asientos(evento, &[asiento], otro_pedido, AHORA)
                    .expect("un asiento liberado puede reservarse");
            }
            (confirmacion, liberacion) => {
                panic!("resultado imposible: confirmar={confirmacion:?}, liberar={liberacion:?}")
            }
        }
    }
}

/// K7: se llenan varios eventos a la vez, y cada uno debe quedar con sus propios tickets.
///
/// Verifica que las operaciones sobre un evento no afecten el inventario de otro.
pub fn k7_eventos_independientes(motor: &dyn MotorReserva, eventos: &[u32]) {
    const HILOS_POR_EVENTO: usize = 8;

    let por_evento = thread::scope(|s| {
        let mut manejadores = Vec::with_capacity(eventos.len());
        for &evento in eventos {
            manejadores
                .push(s.spawn(move || (evento, llenar_evento(motor, evento, HILOS_POR_EVENTO))));
        }
        manejadores
            .into_iter()
            .map(|manejador| manejador.join().expect("hilo de evento sin pánico"))
            .collect::<Vec<_>>()
    });

    for (evento, tickets) in &por_evento {
        verificar_venta_completa(motor, *evento, tickets);
    }
}
