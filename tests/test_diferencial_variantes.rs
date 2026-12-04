//! Test diferencial: cada motor responde igual que la referencia, operación por operación.
//!
//! La referencia es `EstadoEvento` usado desde un solo hilo, sin sincronización. A ella y a
//! cada motor se les aplica la misma secuencia pseudoaleatoria de operaciones, en un solo
//! hilo, y se comparan todas las respuestas. Si difieren, el error está en cómo el motor
//! envuelve al `EstadoEvento` (parámetros, enrutado por evento, errores), porque la regla de
//! negocio es la misma en ambos.
//!
//! No prueba concurrencia (de eso se ocupan los casos K) ni detecta un error dentro de
//! `EstadoEvento`, que estaría igual en la referencia y en los motores.
//!
//! Si un caso falla, el mensaje trae la semilla y el número de operación para reproducirlo.

mod diferencial;

use diferencial::{Generador, Operacion, Referencia, Respuesta, ASIENTOS, EVENTOS};
use std::collections::BTreeSet;
use tp_besteffort::concurrencia::{MotorDesacoplado, MotorMpsc, MotorMutex};
use tp_besteffort::constantes::TTL_RESERVA_MS_DEFAULT;
use tp_besteffort::dominio::{Evento, MotorReserva};

/// Cantidad de secuencias distintas (una por semilla).
const SEMILLAS: u64 = 20;

/// Operaciones por secuencia.
const LARGO: usize = 2000;

/// Filas y columnas de la grilla de prueba: `FILAS * COLUMNAS == ASIENTOS`.
const FILAS: u32 = 3;
const COLUMNAS: u32 = 5;

/// Eventos 1 y 2, recién creados y con una grilla chica para que haya conflictos seguido.
fn eventos() -> Vec<Evento> {
    assert_eq!(FILAS * COLUMNAS, ASIENTOS);
    EVENTOS
        .iter()
        .map(|&id| Evento::nuevo(id, "Diferencial", FILAS, COLUMNAS).expect("grilla válida"))
        .collect()
}

/// Aplica `operaciones` a la referencia y al motor, y exige respuestas idénticas.
fn comparar(
    motor: &dyn MotorReserva,
    referencia: &mut Referencia,
    operaciones: &[Operacion],
    semilla: u64,
) {
    for (indice, operacion) in operaciones.iter().enumerate() {
        let esperada = referencia.aplicar(operacion);
        let obtenida = operacion.ejecutar_en(motor);
        assert_eq!(
            obtenida, esperada,
            "semilla {semilla}, operación #{indice}: {operacion:?}"
        );
    }
}

/// Consultas de solo lectura sobre el estado final: sugerencias de varios tamaños, en el
/// último instante de la secuencia y mucho después (cuando todo lo reservado ya venció).
fn sondas(operaciones: &[Operacion]) -> Vec<Operacion> {
    let ultimo = operaciones
        .iter()
        .filter_map(Operacion::ahora)
        .max()
        .unwrap_or(0);
    let instantes = [ultimo, ultimo + 2 * TTL_RESERVA_MS_DEFAULT];
    let mut sondas = Vec::new();
    for evento in EVENTOS {
        for ahora in instantes {
            for cantidad in [1, 2, 3, 5, ASIENTOS as usize] {
                sondas.push(Operacion::Sugerir {
                    evento,
                    cantidad,
                    ahora,
                });
            }
        }
    }
    sondas
}

#[test]
fn dif1_mutex_responde_igual_que_la_referencia() {
    for semilla in 1..=SEMILLAS {
        let operaciones = Generador::nuevo(semilla).secuencia(LARGO);
        let motor = MotorMutex::nuevo(eventos());
        let mut referencia = Referencia::nuevo(eventos());

        comparar(&motor, &mut referencia, &operaciones, semilla);
    }
}

#[test]
fn dif2_mpsc_responde_igual_que_la_referencia() {
    for semilla in 1..=SEMILLAS {
        let operaciones = Generador::nuevo(semilla).secuencia(LARGO);
        let motor = MotorMpsc::nuevo(eventos());
        let mut referencia = Referencia::nuevo(eventos());

        comparar(&motor, &mut referencia, &operaciones, semilla);
    }
}

#[test]
fn dif2b_desacoplado_responde_igual_que_la_referencia() {
    for semilla in 1..=SEMILLAS {
        let operaciones = Generador::nuevo(semilla).secuencia(LARGO);
        let motor = MotorDesacoplado::nuevo(eventos());
        let mut referencia = Referencia::nuevo(eventos());

        comparar(&motor, &mut referencia, &operaciones, semilla);
    }
}

#[test]
fn dif3_la_secuencia_produce_todas_las_clases_de_respuesta() {
    const ESPERADAS: [&str; 17] = [
        "Sugerencia/Ok:Contigua",
        "Sugerencia/Ok:NoContigua",
        "Sugerencia/Err:CantidadInvalida",
        "Sugerencia/Err:SinDisponibilidad",
        "Sugerencia/Err:EventoInexistente",
        "Reserva/Ok",
        "Reserva/Err:AsientoNoDisponible",
        "Reserva/Err:PedidoConOtroConjunto",
        "Reserva/Err:AsientoInexistente",
        "Reserva/Err:AsientosDuplicados",
        "Reserva/Err:SolicitudVacia",
        "Reserva/Err:EventoInexistente",
        "Tickets/Ok",
        "Tickets/Err:ReservaNoVigente",
        "Liberacion/Ok",
        "Ingreso/Ok:true",
        "Ingreso/Ok:false",
    ];

    let mut vistas = BTreeSet::new();
    for semilla in 1..=SEMILLAS {
        let mut referencia = Referencia::nuevo(eventos());
        for operacion in Generador::nuevo(semilla).secuencia(LARGO) {
            vistas.insert(referencia.aplicar(&operacion).etiqueta());
        }
    }

    let faltan: Vec<&str> = ESPERADAS
        .into_iter()
        .filter(|etiqueta| !vistas.contains(*etiqueta))
        .collect();
    assert!(
        faltan.is_empty(),
        "la secuencia nunca produjo {faltan:?}; produjo {vistas:?}"
    );
}

#[test]
fn dif4_el_estado_final_visible_coincide() {
    for semilla in 1..=SEMILLAS {
        let operaciones = Generador::nuevo(semilla).secuencia(LARGO);
        let sondas = sondas(&operaciones);
        let mutex = MotorMutex::nuevo(eventos());
        let mpsc = MotorMpsc::nuevo(eventos());
        let desacoplado = MotorDesacoplado::nuevo(eventos());
        let motores: [(&str, &dyn MotorReserva); 3] = [
            ("mutex", &mutex),
            ("mpsc", &mpsc),
            ("desacoplado", &desacoplado),
        ];

        for (nombre, motor) in motores {
            let mut referencia = Referencia::nuevo(eventos());
            comparar(motor, &mut referencia, &operaciones, semilla);
            // Las sondas no modifican nada, pero se comparan contra el estado ya alcanzado.
            for sonda in &sondas {
                let esperada: Respuesta = referencia.aplicar(sonda);
                assert_eq!(
                    sonda.ejecutar_en(motor),
                    esperada,
                    "{nombre}, semilla {semilla}, sonda {sonda:?}"
                );
            }
        }
    }
}

#[test]
fn dif5_la_misma_semilla_genera_la_misma_secuencia() {
    let primera = Generador::nuevo(7).secuencia(LARGO);

    assert_eq!(primera, Generador::nuevo(7).secuencia(LARGO));
    assert_ne!(primera, Generador::nuevo(8).secuencia(LARGO));
}
