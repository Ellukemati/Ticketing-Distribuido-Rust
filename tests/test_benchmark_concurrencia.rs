//! Pruebas del benchmark de concurrencia: argumentos, dimensionado, corridas completas y,
//! sobre todo, que las invariantes de consistencia detectan un motor o unos datos incorrectos.
//!
//! Un benchmark que no puede fallar no demuestra nada: igual que con los casos K, se
//! comprueba que la verificación se rompe cuando debe (motor con defectos de `tests/roto`,
//! y datos manipulados a mano).

mod roto;

use roto::{Defecto, MotorReservaRoto};
use std::time::Duration;
use tp_besteffort::benchmark::concurrencia::{
    ejecutar_con_motor, ejecutar_referencia, verificar, verificar_que_no_se_agoto, Azar,
    ConfiguracionCorrida, Confirmacion, ErrorBenchmark, Escenario, InformeCorrida, PlanDeCarga,
    ResultadoHilo, Servicio, ServicioReferencia, Variante,
};
use tp_besteffort::concurrencia::{MotorDesacoplado, MotorMpsc, MotorMutex};
use tp_besteffort::constantes::{
    BENCH_AHORA, BENCH_CAPACIDAD_MINIMA, BENCH_EVENTOS_REPARTIDOS, BENCH_MARGEN_CAPACIDAD,
    BENCH_PREVENTA_MINIMA, EVENTO_DEFAULT_ASIENTOS_POR_FILA,
};
use tp_besteffort::dominio::Ticket;

/// Configuración válida de prueba.
fn config(
    variante: Variante,
    escenario: Escenario,
    hilos: usize,
    llamadas: usize,
) -> ConfiguracionCorrida {
    ConfiguracionCorrida::nuevo(variante, escenario, hilos, llamadas, 1)
        .expect("configuración válida")
}

fn argumentos(texto: &str) -> Vec<String> {
    texto.split_whitespace().map(str::to_owned).collect()
}

/// Detalle de un `InvariantesRotos`, o falla el test si el resultado es otro.
fn detalle_de_invariantes(resultado: Result<(), ErrorBenchmark>) -> String {
    match resultado {
        Err(ErrorBenchmark::InvariantesRotos(detalle)) => detalle,
        otro => panic!("se esperaban invariantes rotas y se obtuvo {otro:?}"),
    }
}

// ---------------------------------------------------------------------------------------
// Argumentos y dimensionado
// ---------------------------------------------------------------------------------------

#[test]
fn b1_los_argumentos_se_interpretan_y_se_validan() {
    let valida = ConfiguracionCorrida::desde_argumentos(&argumentos(
        "--variante mpsc --escenario e2 --hilos 16 --llamadas 1000 --semilla 7",
    ));
    assert_eq!(
        valida,
        ConfiguracionCorrida::nuevo(Variante::Mpsc, Escenario::EventosRepartidos, 16, 1000, 7)
    );
    let desacoplado = ConfiguracionCorrida::desde_argumentos(&argumentos(
        "--variante desacoplado --escenario e1 --hilos 4 --llamadas 500 --semilla 3",
    ));
    assert_eq!(
        desacoplado,
        ConfiguracionCorrida::nuevo(Variante::Desacoplado, Escenario::EventoCaliente, 4, 500, 3)
    );

    let invalidas = [
        "--variante mutex --escenario e1 --hilos 4",
        "--variante otra --escenario e1 --hilos 4 --llamadas 100",
        "--variante mutex --escenario e9 --hilos 4 --llamadas 100",
        "--variante mutex --escenario e1 --hilos 0 --llamadas 100",
        "--variante mutex --escenario e1 --hilos 4 --llamadas 0",
        "--variante mutex --escenario e1 --hilos cuatro --llamadas 100",
        "--variante mutex --escenario e1 --hilos 4 --llamadas 100 --extra 1",
        "--variante mutex --escenario e1 --hilos",
        "--variante referencia --escenario e1 --hilos 4 --llamadas 100",
    ];
    for texto in invalidas {
        assert!(
            matches!(
                ConfiguracionCorrida::desde_argumentos(&argumentos(texto)),
                Err(ErrorBenchmark::Argumentos(_))
            ),
            "se aceptó {texto:?}"
        );
    }
}

#[test]
fn b2_el_plan_deja_capacidad_de_sobra_para_lo_que_se_prevee_vender() {
    let columnas = EVENTO_DEFAULT_ASIENTOS_POR_FILA as usize;
    for escenario in [Escenario::EventoCaliente, Escenario::EventosRepartidos] {
        for llamadas in [100, 1_000, 100_000, 1_000_000] {
            let plan =
                PlanDeCarga::nuevo(&config(Variante::Mutex, escenario, 4, llamadas)).expect("plan");
            let capacidad = plan.capacidad() as usize;

            assert_eq!(plan.eventos.len(), escenario.cantidad_eventos() as usize);
            assert!(capacidad >= BENCH_CAPACIDAD_MINIMA);
            assert_eq!(capacidad % columnas, 0);
            assert!(plan.preventa_por_evento * plan.eventos.len() >= BENCH_PREVENTA_MINIMA);
            // La preventa sola ocupa como mucho 1/margen del evento.
            assert!(capacidad >= BENCH_MARGEN_CAPACIDAD * plan.preventa_por_evento);
            assert_eq!(plan.eventos().expect("eventos").len(), plan.eventos.len());
        }
    }
    assert_eq!(
        Escenario::EventosRepartidos.cantidad_eventos(),
        BENCH_EVENTOS_REPARTIDOS
    );
}

#[test]
fn b3_el_azar_es_determinista_y_no_falla_con_tope_cero() {
    let mut a = Azar::nuevo(42);
    let mut b = Azar::nuevo(42);
    let mut c = Azar::nuevo(43);

    let secuencia_a: Vec<u64> = (0..50).map(|_| a.menor_que(1000)).collect();
    let secuencia_b: Vec<u64> = (0..50).map(|_| b.menor_que(1000)).collect();
    let secuencia_c: Vec<u64> = (0..50).map(|_| c.menor_que(1000)).collect();

    assert_eq!(secuencia_a, secuencia_b);
    assert_ne!(secuencia_a, secuencia_c);
    assert!(secuencia_a.iter().all(|&n| n < 1000));
    assert_eq!(Azar::nuevo(1).menor_que(0), 0);
}

#[test]
fn b4_el_informe_tiene_tantas_columnas_como_el_encabezado() {
    let informe = ejecutar_referencia(&config(
        Variante::Referencia,
        Escenario::EventoCaliente,
        1,
        500,
    ))
    .expect("corrida");

    assert_eq!(
        informe.a_csv().split(',').count(),
        InformeCorrida::encabezado_csv().split(',').count()
    );
    assert!(!informe.a_csv().contains('\n'));
}

// ---------------------------------------------------------------------------------------
// Corridas completas con cada motor
// ---------------------------------------------------------------------------------------

/// Comprueba lo que toda corrida válida debe cumplir.
fn comprobar_informe(informe: &InformeCorrida, config: &ConfiguracionCorrida) {
    assert!(informe.llamadas >= config.llamadas);
    assert!(informe.llamadas < config.llamadas + config.hilos * 4);
    assert_eq!(informe.sin_disponibilidad, 0, "el evento se agotó");
    assert!(informe.reservas_ok > 0);
    assert!(informe.confirmaciones > 0);
    assert!(informe.tickets > informe.confirmaciones);
    assert!(informe.throughput_ops_s > 0.0);
    assert!(informe.lat_p50_ns <= informe.lat_p95_ns);
    assert!(informe.lat_p95_ns <= informe.lat_p99_ns);
    assert!(informe.lat_p99_ns <= informe.lat_max_ns);
    // En Linux se miden la CPU, los cambios de contexto y la memoria de la ventana.
    #[cfg(target_os = "linux")]
    {
        assert!(informe.cpu_ventana_ms.is_some_and(|cpu| cpu > 0.0));
        assert!(informe.ctx_voluntarios_ventana.is_some());
        assert!(informe.ctx_involuntarios_ventana.is_some());
        assert!(informe.rss_pico_ventana_kb.is_some_and(|kb| kb > 0));
    }
}

#[test]
fn b5_mutex_en_un_evento_caliente_cumple_las_invariantes() {
    let config = config(Variante::Mutex, Escenario::EventoCaliente, 8, 20_000);
    let plan = PlanDeCarga::nuevo(&config).expect("plan");
    let motor = MotorMutex::nuevo(plan.eventos().expect("eventos"));

    let informe = ejecutar_con_motor(&config, &motor).expect("corrida válida");

    comprobar_informe(&informe, &config);
}

#[test]
fn b6_mpsc_con_eventos_repartidos_cumple_las_invariantes() {
    let config = config(Variante::Mpsc, Escenario::EventosRepartidos, 8, 20_000);
    let plan = PlanDeCarga::nuevo(&config).expect("plan");
    let motor = MotorMpsc::nuevo(plan.eventos().expect("eventos"));

    let informe = ejecutar_con_motor(&config, &motor).expect("corrida válida");

    comprobar_informe(&informe, &config);
}

#[test]
fn b6b_desacoplado_en_evento_caliente_cumple_las_invariantes() {
    let config = config(Variante::Desacoplado, Escenario::EventoCaliente, 8, 20_000);
    let plan = PlanDeCarga::nuevo(&config).expect("plan");
    let motor = MotorDesacoplado::nuevo(plan.eventos().expect("eventos"));

    let informe = ejecutar_con_motor(&config, &motor).expect("corrida válida");

    comprobar_informe(&informe, &config);
}

#[test]
fn b7_la_referencia_cumple_las_invariantes_y_es_reproducible() {
    let config = config(Variante::Referencia, Escenario::EventoCaliente, 1, 20_000);

    let primera = ejecutar_referencia(&config).expect("primera corrida");
    let segunda = ejecutar_referencia(&config).expect("segunda corrida");

    comprobar_informe(&primera, &config);
    // Con un solo hilo la carga es idéntica; solo cambian los tiempos.
    let contadores = |i: &InformeCorrida| {
        (
            i.llamadas,
            i.reservas_ok,
            i.conflictos,
            i.liberaciones,
            i.confirmaciones,
            i.tickets,
            i.ingresos_ok,
        )
    };
    assert_eq!(contadores(&primera), contadores(&segunda));
}

#[test]
fn b8_otra_semilla_pide_otra_carga() {
    let con_semilla = |semilla| {
        let config = ConfiguracionCorrida::nuevo(
            Variante::Referencia,
            Escenario::EventoCaliente,
            1,
            20_000,
            semilla,
        )
        .expect("configuración");
        ejecutar_referencia(&config).expect("corrida")
    };

    let (a, b) = (con_semilla(1), con_semilla(2));

    assert_ne!(
        (a.reservas_ok, a.conflictos, a.confirmaciones),
        (b.reservas_ok, b.conflictos, b.confirmaciones)
    );
}

// ---------------------------------------------------------------------------------------
// La verificación detecta un motor incorrecto
// ---------------------------------------------------------------------------------------

/// Agrega a `motor` los eventos del plan de `config`.
fn con_eventos(motor: MotorReservaRoto, config: &ConfiguracionCorrida) -> MotorReservaRoto {
    for evento in PlanDeCarga::nuevo(config)
        .and_then(|plan| plan.eventos())
        .expect("eventos")
    {
        motor.agregar_evento(evento).expect("alta del evento");
    }
    motor
}

#[test]
fn b9_control_el_motor_de_prueba_sin_defecto_pasa() {
    let config = config(Variante::Mutex, Escenario::EventoCaliente, 8, 2_000);
    let motor = con_eventos(MotorReservaRoto::nuevo(Defecto::Ninguno), &config);

    let informe = ejecutar_con_motor(&config, &motor).expect("corrida válida");

    comprobar_informe(&informe, &config);
}

#[test]
fn b10_una_actualizacion_perdida_rompe_las_invariantes() {
    let config = config(Variante::Mutex, Escenario::EventoCaliente, 8, 2_000);
    let motor = con_eventos(
        MotorReservaRoto::con_ventana(Defecto::ActualizacionPerdida, Duration::from_micros(300)),
        &config,
    );

    let resultado = ejecutar_con_motor(&config, &motor);

    assert!(
        matches!(resultado, Err(ErrorBenchmark::InvariantesRotos(_))),
        "la actualización perdida no se detectó: {resultado:?}"
    );
}

#[test]
fn b11_una_validacion_no_atomica_rompe_las_invariantes() {
    let config = config(Variante::Mutex, Escenario::EventoCaliente, 8, 2_000);
    let motor = con_eventos(
        MotorReservaRoto::con_ventana(Defecto::ValidarNoAtomico, Duration::from_micros(300)),
        &config,
    );

    let resultado = ejecutar_con_motor(&config, &motor);

    match resultado {
        Err(ErrorBenchmark::InvariantesRotos(detalle)) => {
            assert!(detalle.contains("entró"), "detalle inesperado: {detalle}")
        }
        otro => panic!("el ingreso doble no se detectó: {otro:?}"),
    }
}

// ---------------------------------------------------------------------------------------
// La verificación detecta datos manipulados
// ---------------------------------------------------------------------------------------

/// Plan de un evento y una referencia con una compra real (asientos 3 y 4, pedido 5).
///
/// Devuelve también los tickets de esa compra y su `Confirmacion` consistente.
fn escenario_con_una_compra() -> (PlanDeCarga, ServicioReferencia, Confirmacion) {
    let config = config(Variante::Referencia, Escenario::EventoCaliente, 1, 100);
    let plan = PlanDeCarga::nuevo(&config).expect("plan");
    let mut servicio = ServicioReferencia::nuevo(plan.eventos().expect("eventos"));
    servicio
        .reservar(1, &[3, 4], 5, BENCH_AHORA)
        .expect("reserva");
    let tickets = servicio.confirmar(1, 5).expect("confirmación");
    let confirmacion = Confirmacion {
        evento: 1,
        pedido: 5,
        asientos: vec![3, 4],
        tickets,
    };
    (plan, servicio, confirmacion)
}

fn resultado_con(confirmaciones: Vec<Confirmacion>, ingresos: Vec<String>) -> ResultadoHilo {
    ResultadoHilo {
        confirmaciones,
        ingresos,
        ..ResultadoHilo::default()
    }
}

#[test]
fn b12_datos_consistentes_pasan_la_verificacion() {
    let (plan, mut servicio, confirmacion) = escenario_con_una_compra();

    let resultado = verificar(
        &mut servicio,
        &plan,
        &[],
        &[resultado_con(vec![confirmacion], vec![])],
    );

    assert_eq!(resultado, Ok(()));
}

#[test]
fn b13_un_asiento_vendido_dos_veces_se_detecta() {
    let (plan, mut servicio, confirmacion) = escenario_con_una_compra();
    // Otro pedido que, según los datos, también recibió el asiento 3.
    let repetida = Confirmacion {
        pedido: 6,
        asientos: vec![3],
        tickets: vec![Ticket::emitir(1, 3, 6)],
        ..confirmacion.clone()
    };

    let detalle = detalle_de_invariantes(verificar(
        &mut servicio,
        &plan,
        &[],
        &[resultado_con(vec![confirmacion, repetida], vec![])],
    ));

    assert!(detalle.contains("se vendió dos veces"), "{detalle}");
}

#[test]
fn b14_una_confirmacion_que_no_entrega_lo_reservado_se_detecta() {
    let (plan, mut servicio, confirmacion) = escenario_con_una_compra();
    // Reservó los asientos 3 y 4, pero según los datos solo recibió el ticket del 3.
    let incompleta = Confirmacion {
        tickets: confirmacion.tickets[..1].to_vec(),
        ..confirmacion
    };

    let detalle = detalle_de_invariantes(verificar(
        &mut servicio,
        &plan,
        &[],
        &[resultado_con(vec![incompleta], vec![])],
    ));

    assert!(detalle.contains("reservó"), "{detalle}");
    assert!(detalle.contains("se entregaron 1 tickets"), "{detalle}");
}

#[test]
fn b15_un_pedido_confirmado_dos_veces_se_detecta() {
    let (plan, mut servicio, confirmacion) = escenario_con_una_compra();

    let detalle = detalle_de_invariantes(verificar(
        &mut servicio,
        &plan,
        &[],
        &[resultado_con(
            vec![confirmacion.clone(), confirmacion],
            vec![],
        )],
    ));

    assert!(detalle.contains("se confirmó dos veces"), "{detalle}");
}

#[test]
fn b16_un_ticket_que_entra_dos_veces_se_detecta() {
    let (plan, mut servicio, confirmacion) = escenario_con_una_compra();
    let ticket_id = confirmacion.tickets[0].ticket_id.clone();

    let detalle = detalle_de_invariantes(verificar(
        &mut servicio,
        &plan,
        &confirmacion.tickets,
        &[resultado_con(vec![], vec![ticket_id.clone(), ticket_id])],
    ));

    assert!(detalle.contains("entró 2 veces"), "{detalle}");
}

#[test]
fn b17_un_ticket_que_no_es_de_la_preventa_no_puede_entrar() {
    let (plan, mut servicio, confirmacion) = escenario_con_una_compra();

    let detalle = detalle_de_invariantes(verificar(
        &mut servicio,
        &plan,
        &[],
        &[resultado_con(
            vec![confirmacion],
            vec!["EV1-S99-P99".to_owned()],
        )],
    ));

    assert!(detalle.contains("no es de la preventa"), "{detalle}");
}

#[test]
fn b18_el_motor_con_asientos_vendidos_que_nadie_recibio_se_detecta() {
    // El motor vendió los asientos 3 y 4, pero los datos no registran ningún ticket.
    let (plan, mut servicio, _) = escenario_con_una_compra();

    let detalle = detalle_de_invariantes(verificar(&mut servicio, &plan, &[], &[]));

    assert!(
        detalle.contains("el motor tiene 2 asientos ocupados en el evento 1"),
        "{detalle}"
    );
}

#[test]
fn b19_un_ticket_entregado_sin_asiento_ocupado_en_el_motor_se_detecta() {
    // Los datos dicen que se entregó un ticket, pero el motor no tiene nada vendido.
    let config = config(Variante::Referencia, Escenario::EventoCaliente, 1, 100);
    let plan = PlanDeCarga::nuevo(&config).expect("plan");
    let mut servicio = ServicioReferencia::nuevo(plan.eventos().expect("eventos"));
    let fabricado = Confirmacion {
        evento: 1,
        pedido: 9,
        asientos: vec![7],
        tickets: vec![Ticket::emitir(1, 7, 9)],
    };

    let detalle = detalle_de_invariantes(verificar(
        &mut servicio,
        &plan,
        &[],
        &[resultado_con(vec![fabricado], vec![])],
    ));

    assert!(
        detalle.contains("el motor tiene 0 asientos ocupados en el evento 1"),
        "{detalle}"
    );
}

#[test]
fn b20_un_error_inesperado_invalida_la_corrida() {
    let (plan, mut servicio, confirmacion) = escenario_con_una_compra();
    let con_error = ResultadoHilo {
        confirmaciones: vec![confirmacion],
        errores_inesperados: 2,
        primer_error: Some("confirmar: reserva no vigente".to_owned()),
        ..ResultadoHilo::default()
    };

    let detalle = detalle_de_invariantes(verificar(&mut servicio, &plan, &[], &[con_error]));

    assert!(detalle.contains("2 llamadas fallaron"), "{detalle}");
}

#[test]
fn b21_un_evento_agotado_invalida_la_corrida() {
    let agotado = ResultadoHilo {
        sugerencias: 100,
        sin_disponibilidad: 50,
        ..ResultadoHilo::default()
    };
    let sano = ResultadoHilo {
        sugerencias: 100,
        ..ResultadoHilo::default()
    };

    assert!(matches!(
        verificar_que_no_se_agoto(&[agotado]),
        Err(ErrorBenchmark::CorridaInvalida(_))
    ));
    assert_eq!(verificar_que_no_se_agoto(&[sano]), Ok(()));
}
