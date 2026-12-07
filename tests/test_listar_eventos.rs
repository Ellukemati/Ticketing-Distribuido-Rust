//! Pruebas de `listar_eventos`: la cartelera con la disponibilidad de cada evento.
//!
//! Las mismas pruebas corren contra `MotorMutex`, `MotorMpsc` y `MotorConWal`. Además hay una
//! prueba de concurrencia (compradores contra un lector que lista sin parar), otra de la
//! sesión de red y otra del formato NDJSON.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;
use tp_besteffort::concurrencia::{MotorDesacoplado, MotorMpsc, MotorMutex};
use tp_besteffort::constantes::{PRECIO_ASIENTO_DEFAULT, TTL_RESERVA_MS_DEFAULT};
use tp_besteffort::dominio::{Evento, MotorReserva, ResumenEvento};
use tp_besteffort::persistencia::{GestorWal, MotorConWal};
use tp_besteffort::protocolo::{
    EventoResumenJson, ListarEventosResponseJson, RespuestaServidor, SolicitudCliente,
};
use tp_besteffort::red::SesionCliente;

/// Tiempo máximo que puede tardar una prueba antes de darla por colgada.
const LIMITE: Duration = Duration::from_secs(30);

static CONTADOR_TEMP: AtomicU64 = AtomicU64::new(0);

/// Eventos de prueba, a propósito fuera de orden de id: (id, nombre, filas, asientos por fila).
const EVENTOS: [(u32, &str, u32, u32); 3] = [
    (7, "Amistoso", 1, 4),
    (1, "Final", 4, 5),
    (2, "Clásico", 2, 3),
];

/// Construye los eventos de prueba.
fn eventos() -> Vec<Evento> {
    EVENTOS
        .iter()
        .map(|&(id, nombre, filas, columnas)| {
            Evento::nuevo(id, nombre, filas, columnas).expect("grilla válida")
        })
        .collect()
}

/// Resumen esperado de un evento recién creado.
fn resumen_nuevo(id: u32, nombre: &str, total: usize) -> ResumenEvento {
    ResumenEvento {
        evento_id: id,
        nombre: nombre.to_owned(),
        total,
        libres: total,
        reservados: 0,
        vendidos: 0,
        ingresados: 0,
        precio_asiento: PRECIO_ASIENTO_DEFAULT,
    }
}

/// La cartelera que se espera de los eventos de prueba antes de vender nada, ordenada por id.
fn cartelera_inicial() -> Vec<ResumenEvento> {
    vec![
        resumen_nuevo(1, "Final", 20),
        resumen_nuevo(2, "Clásico", 6),
        resumen_nuevo(7, "Amistoso", 4),
    ]
}

/// Directorio temporal propio para el WAL de una prueba.
fn dir_temporal() -> PathBuf {
    let n = CONTADOR_TEMP.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("tp_besteffort_listar_{}_{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("directorio temporal");
    dir
}

/// Un motor con el nombre de su variante, para los mensajes de error.
type MotorNombrado = (&'static str, Arc<dyn MotorReserva>);

/// Un motor de cada variante, todos con los mismos eventos, y el directorio del WAL a borrar.
fn motores() -> (Vec<MotorNombrado>, PathBuf) {
    let dir = dir_temporal();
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

/// Ejecuta `prueba` con cada motor, cada una con un límite de tiempo, y limpia el WAL.
fn con_cada_motor(prueba: impl Fn(&str, Arc<dyn MotorReserva>) + Send + Sync + Clone + 'static) {
    let (motores, dir) = motores();
    for (nombre, motor) in motores {
        con_limite(nombre, {
            let prueba = prueba.clone();
            move || prueba(nombre, motor)
        });
    }
    let _ = fs::remove_dir_all(dir);
}

/// Corre `prueba` en otro hilo y falla si tarda más de [`LIMITE`]: un deadlock no hace fallar
/// un test, lo deja colgado.
fn con_limite(nombre: &str, prueba: impl FnOnce() + Send + 'static) {
    let (fin, espera) = mpsc::channel();
    let hilo = thread::spawn(move || {
        prueba();
        // Si nadie espera ya el aviso, la prueba ya falló por tiempo.
        let _ = fin.send(());
    });
    match espera.recv_timeout(LIMITE) {
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("[{nombre}] la prueba superó {LIMITE:?}: posible deadlock")
        }
        _ => {
            if let Err(causa) = hilo.join() {
                std::panic::resume_unwind(causa);
            }
        }
    }
}

#[test]
fn la_cartelera_inicial_lista_todos_los_eventos_ordenados_por_id() {
    con_cada_motor(|nombre, motor| {
        assert_eq!(
            motor.listar_eventos(0).expect("listar"),
            cartelera_inicial(),
            "[{nombre}]"
        );
    });
}

#[test]
fn un_motor_sin_eventos_devuelve_una_cartelera_vacia() {
    assert_eq!(MotorMutex::nuevo(Vec::new()).listar_eventos(0), Ok(vec![]));
    assert_eq!(MotorMpsc::nuevo(Vec::new()).listar_eventos(0), Ok(vec![]));
    assert_eq!(
        MotorDesacoplado::nuevo(Vec::new()).listar_eventos(0),
        Ok(vec![])
    );
}

#[test]
fn la_cartelera_sigue_reserva_venta_y_liberacion() {
    con_cada_motor(|nombre, motor| {
        let evento_1 = |resumenes: Vec<ResumenEvento>| {
            resumenes
                .into_iter()
                .find(|r| r.evento_id == 1)
                .expect("evento 1 en la cartelera")
        };

        motor
            .reservar_asientos(1, &[1, 2, 3], 10, 0)
            .expect("reserva");
        motor.reservar_asientos(1, &[4, 5], 11, 0).expect("reserva");
        let r = evento_1(motor.listar_eventos(0).expect("listar"));
        assert_eq!(
            (r.libres, r.reservados, r.vendidos),
            (15, 5, 0),
            "[{nombre}]"
        );

        motor.confirmar_reserva(1, 10).expect("confirmación");
        let r = evento_1(motor.listar_eventos(0).expect("listar"));
        assert_eq!(
            (r.libres, r.reservados, r.vendidos),
            (15, 2, 3),
            "[{nombre}]"
        );

        motor.liberar_reserva(1, 11).expect("liberación");
        let r = evento_1(motor.listar_eventos(0).expect("listar"));
        assert_eq!(
            (r.libres, r.reservados, r.vendidos),
            (17, 0, 3),
            "[{nombre}]"
        );
        assert_eq!(r.total, 20, "[{nombre}]");

        // Los demás eventos no se enteraron.
        let otros: Vec<_> = motor
            .listar_eventos(0)
            .expect("listar")
            .into_iter()
            .filter(|r| r.evento_id != 1)
            .collect();
        assert_eq!(
            otros,
            vec![
                resumen_nuevo(2, "Clásico", 6),
                resumen_nuevo(7, "Amistoso", 4)
            ],
            "[{nombre}]"
        );
    });
}

#[test]
fn una_reserva_vencida_cuenta_como_libre() {
    con_cada_motor(|nombre, motor| {
        let ahora = 1_000;
        motor
            .reservar_asientos(2, &[1, 2], 5, ahora)
            .expect("reserva");
        let en = |instante: u64| {
            motor
                .listar_eventos(instante)
                .expect("listar")
                .into_iter()
                .find(|r| r.evento_id == 2)
                .expect("evento 2")
        };

        // Un instante antes del vencimiento sigue retenida; en el vencimiento ya está libre.
        let vence = ahora + TTL_RESERVA_MS_DEFAULT;
        assert_eq!(en(vence - 1).reservados, 2, "[{nombre}]");
        let vencida = en(vence);
        assert_eq!((vencida.libres, vencida.reservados), (6, 0), "[{nombre}]");
    });
}

/// Compradores contra un lector: cada resumen debe ser consistente y las ventas solo crecen.
#[test]
fn listar_mientras_se_compra_es_consistente_y_no_se_cuelga() {
    const COMPRADORES: u64 = 8;

    con_cada_motor(|nombre, motor| {
        let terminaron = AtomicBool::new(false);

        thread::scope(|s| {
            let lector = s.spawn(|| {
                let mut vendidos_antes: HashMap<u32, usize> = HashMap::new();
                let mut lecturas = 0u64;
                // Una lectura más después de que terminan los compradores, para ver el final.
                loop {
                    let ultima = terminaron.load(Ordering::SeqCst);
                    for r in motor.listar_eventos(0).expect("listar") {
                        assert_eq!(
                            r.libres + r.reservados + r.vendidos,
                            r.total,
                            "[{nombre}] resumen inconsistente: {r:?}"
                        );
                        let antes = vendidos_antes.insert(r.evento_id, r.vendidos).unwrap_or(0);
                        assert!(r.vendidos >= antes, "[{nombre}] las ventas retrocedieron");
                    }
                    lecturas += 1;
                    if ultima {
                        break;
                    }
                }
                lecturas
            });

            let compradores: Vec<_> = (0..COMPRADORES)
                .map(|hilo| {
                    let motor = &motor;
                    s.spawn(move || {
                        // Cada comprador intenta un asiento propio del evento 1.
                        let pedido = hilo + 1;
                        let asiento = u32::try_from(hilo).expect("cabe") + 1;
                        motor
                            .reservar_asientos(1, &[asiento], pedido, 0)
                            .expect("reserva");
                        motor.confirmar_reserva(1, pedido).expect("confirmación");
                    })
                })
                .collect();
            for comprador in compradores {
                comprador.join().expect("comprador sin pánico");
            }
            terminaron.store(true, Ordering::SeqCst);
            assert!(lector.join().expect("lector sin pánico") > 0);
        });

        let r = motor
            .listar_eventos(0)
            .expect("listar")
            .into_iter()
            .find(|r| r.evento_id == 1)
            .expect("evento 1");
        assert_eq!(r.vendidos, 8, "[{nombre}]");
        assert_eq!(r.libres, 12, "[{nombre}]");
    });
}

#[test]
fn la_cartelera_de_la_sesion_responde_listar_eventos() {
    let sesion = SesionCliente::nuevo(Arc::new(MotorMutex::nuevo(eventos())));
    sesion.procesar_linea(
        r#"{"tipo":"ReservarAsientos","evento_id":2,"asientos":[1,2],"cliente_id":9}"#,
    );

    let respuesta = sesion.procesar_solicitud(SolicitudCliente::ListarEventos);

    // Sin cobros configurados la compra se confirma en el acto: quedan 2 vendidos.
    let esperada = RespuestaServidor::EventosListados(ListarEventosResponseJson::nuevo(vec![
        EventoResumenJson::nuevo(1, "Final", 20, 20, 0, 0),
        EventoResumenJson::nuevo(2, "Clásico", 6, 4, 0, 2),
        EventoResumenJson::nuevo(7, "Amistoso", 4, 4, 0, 0),
    ]));
    assert_eq!(respuesta, esperada);
}

#[test]
fn listar_eventos_viaja_como_una_linea_ndjson_plana() {
    let sesion = SesionCliente::nuevo(Arc::new(MotorMutex::nuevo(vec![Evento::nuevo(
        1, "Final", 1, 2,
    )
    .expect("grilla válida")])));

    let linea = sesion.procesar_linea(r#"{"tipo":"ListarEventos"}"#);

    assert_eq!(
        linea,
        r#"{"tipo":"EventosListados","eventos":[{"evento_id":1,"nombre":"Final","asientos_totales":2,"asientos_libres":2,"asientos_reservados":0,"asientos_vendidos":0}]}"#
    );
}
