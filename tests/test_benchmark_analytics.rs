//! Pruebas del benchmark de analytics: validación, corridas cortas, detección de fallas y resumen.

use std::fs;
use std::process::Command;
use tp_besteffort::benchmark::analytics::{
    ejecutar, medir, resumir, ConfiguracionAnalytics, ResultadoAnalytics,
};
use tp_besteffort::benchmark::concurrencia::{ErrorBenchmark, Variante};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{
    ErrorReserva, Evento, MotorReserva, PedidoId, ResultadoReserva, ResumenEvento, Sugerencia,
    Ticket,
};

const DURACION_MS: u64 = 100;

fn config(variante: Variante, lectores: usize, pausa: u64) -> ConfiguracionAnalytics {
    ConfiguracionAnalytics::nuevo(variante, 200, 2, lectores, pausa, DURACION_MS)
        .expect("configuración válida")
}

#[test]
fn rechaza_configuraciones_invalidas() {
    let nuevo = ConfiguracionAnalytics::nuevo;
    assert!(matches!(
        nuevo(Variante::Referencia, 200, 2, 1, 0, 100),
        Err(ErrorBenchmark::Argumentos(_))
    ));
    assert!(nuevo(Variante::Mutex, 0, 2, 1, 0, 100).is_err());
    assert!(nuevo(Variante::Mutex, 200, 0, 1, 0, 100).is_err());
    assert!(nuevo(Variante::Mutex, 200, 2, 1, 0, 0).is_err());
}

#[test]
fn los_asientos_se_redondean_a_filas_completas() {
    let config = ConfiguracionAnalytics::nuevo(Variante::Mutex, 25, 1, 0, 0, 10).unwrap();

    assert_eq!((config.filas(), config.capacidad()), (2, 40));
}

#[test]
fn mide_las_ventas_sin_lectores_en_los_motores() {
    for variante in [Variante::Mutex, Variante::Mpsc, Variante::Desacoplado] {
        let resultado = medir(&config(variante, 0, 0)).expect("corrida válida");

        assert!(resultado.ventas_ops_s > 0.0, "{variante:?}");
        assert_eq!(resultado.consultas_s, 0.0, "{variante:?}");
        assert_eq!(resultado.consulta_p99_ns, 0, "{variante:?}");
    }
}

#[test]
fn mide_las_consultas_de_los_lectores_en_los_motores() {
    for variante in [Variante::Mutex, Variante::Mpsc, Variante::Desacoplado] {
        for pausa in [0, 500] {
            let resultado = medir(&config(variante, 2, pausa)).expect("corrida válida");

            assert!(resultado.ventas_ops_s > 0.0, "{variante:?} pausa {pausa}");
            assert!(resultado.consultas_s > 0.0, "{variante:?} pausa {pausa}");
            assert!(resultado.consulta_p50_ns > 0, "{variante:?} pausa {pausa}");
        }
    }
}

#[test]
fn una_pausa_larga_reduce_las_consultas_por_segundo() {
    let sin_pausa = medir(&config(Variante::Mutex, 1, 0)).expect("corrida válida");
    let con_pausa = medir(&config(Variante::Mutex, 1, 2_000)).expect("corrida válida");

    assert!(con_pausa.consultas_s < sin_pausa.consultas_s);
    // Con 2 ms de pausa no puede superar 500 consultas por segundo por lector.
    assert!(con_pausa.consultas_s <= 500.0);
}

/// Motor que delega en un `MotorMutex`, pero con una falla elegida.
struct MotorConFalla {
    interno: MotorMutex,
    falla: Falla,
}

/// Qué rompe [`MotorConFalla`].
enum Falla {
    /// `liberar_reserva` no hace nada: quedan asientos retenidos.
    NoLibera,
    /// `listar_eventos` devuelve resúmenes que no suman el total.
    ResumenInconsistente,
}

impl MotorReserva for MotorConFalla {
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        let mut resumenes = self.interno.listar_eventos(ahora)?;
        if matches!(self.falla, Falla::ResumenInconsistente) {
            for resumen in &mut resumenes {
                resumen.vendidos += 1;
            }
        }
        Ok(resumenes)
    }

    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.interno.sugerir_asientos(evento_id, cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.interno
            .reservar_asientos(evento_id, asientos, pedido, ahora)
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        self.interno.confirmar_reserva(evento_id, pedido)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        match self.falla {
            Falla::NoLibera => Ok(()),
            Falla::ResumenInconsistente => self.interno.liberar_reserva(evento_id, pedido),
        }
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        self.interno
            .validar_ingreso(evento_id, ticket_id, molinete_id)
    }
}

fn motor_con(falla: Falla) -> MotorConFalla {
    let evento = Evento::nuevo(1, "Benchmark de analytics", 10, 20).expect("grilla válida");
    MotorConFalla {
        interno: MotorMutex::nuevo(vec![evento]),
        falla,
    }
}

#[test]
fn detecta_asientos_que_quedaron_retenidos() {
    let motor = motor_con(Falla::NoLibera);

    let resultado = ejecutar(&config(Variante::Mutex, 0, 0), &motor);

    assert!(
        matches!(resultado, Err(ErrorBenchmark::InvariantesRotos(_))),
        "{resultado:?}"
    );
}

#[test]
fn detecta_resumenes_que_no_suman_el_total() {
    let motor = motor_con(Falla::ResumenInconsistente);

    let resultado = ejecutar(&config(Variante::Mutex, 1, 0), &motor);

    assert!(
        matches!(resultado, Err(ErrorBenchmark::InvariantesRotos(_))),
        "{resultado:?}"
    );
}

#[test]
fn el_csv_tiene_una_columna_por_cada_nombre_del_encabezado() {
    let resultado = medir(&config(Variante::Mutex, 1, 0)).expect("corrida válida");

    let columnas = ResultadoAnalytics::encabezado_csv().split(',').count();

    assert_eq!(resultado.a_csv().split(',').count(), columnas);
}

/// Una corrida inventada, para probar el resumen sin depender de la velocidad del equipo.
fn inventada(variante: Variante, lectores: usize, ventas_ops_s: f64) -> ResultadoAnalytics {
    ResultadoAnalytics {
        config: config(variante, lectores, 0),
        duracion_s: 1.0,
        ventas_ops_s,
        ventas_p50_ns: 100,
        ventas_p99_ns: 2_000,
        consultas_s: 10.0,
        consulta_p50_ns: 3_000,
        consulta_p99_ns: 4_000,
        cpu_ventana_ms: Some(2_000.0),
        rss_pico_ventana_kb: None,
    }
}

#[test]
fn el_resumen_calcula_la_caida_contra_la_misma_variante_sin_lectores() {
    let resultados = [
        inventada(Variante::Mutex, 0, 1_000.0),
        inventada(Variante::Mutex, 4, 800.0),
        inventada(Variante::Mpsc, 0, 200.0),
        inventada(Variante::Mpsc, 4, 100.0),
    ];

    let texto = resumir(&resultados);

    assert!(texto.contains("## Evento de 200 asientos"), "{texto}");
    assert!(texto.contains("| mutex | 0 | 0 | 1000 | base |"), "{texto}");
    assert!(
        texto.contains("| mutex | 4 | 0 | 800 | -20.0 % |"),
        "{texto}"
    );
    // Cada variante se compara con su propia base, no con la del otro motor.
    assert!(
        texto.contains("| mpsc | 4 | 0 | 100 | -50.0 % |"),
        "{texto}"
    );
}

#[test]
fn el_resumen_usa_la_mediana_de_las_repeticiones() {
    let resultados = [
        inventada(Variante::Mutex, 0, 1_000.0),
        inventada(Variante::Mutex, 0, 100.0),
        inventada(Variante::Mutex, 0, 1_100.0),
    ];

    let texto = resumir(&resultados);

    assert!(texto.contains("| mutex | 0 | 0 | 1000 | base |"), "{texto}");
}

#[test]
fn el_binario_corre_la_matriz_y_guarda_el_csv() {
    let csv = std::env::temp_dir().join(format!(
        "tp_besteffort_analytics_{}.csv",
        std::process::id()
    ));

    let salida = Command::new(env!("CARGO_BIN_EXE_benchmark_analytics"))
        .args(["--duracion-ms", "60", "--repeticiones", "1", "--salida"])
        .arg(&csv)
        .output()
        .expect("ejecutar el binario");

    let texto = String::from_utf8_lossy(&salida.stdout);
    assert!(salida.status.success(), "{salida:?}");
    assert!(
        texto.contains("# Resumen del benchmark de analytics"),
        "{texto}"
    );
    let filas = fs::read_to_string(&csv).expect("el CSV existe");
    // Encabezado más 60 combinaciones: 4 motores (incl. desacoplado+cache) x 3 escenarios x 5 de lectores.
    assert_eq!(filas.lines().count(), 61);
    let _ = fs::remove_file(csv);
}

#[test]
fn rechaza_vendidas_previas_que_no_dejan_espacio_para_operar() {
    let base = ConfiguracionAnalytics::nuevo(Variante::Mutex, 200, 2, 1, 0, 50).unwrap();

    assert!(base.con_vendidas_previas(197).is_err());
    assert!(base.con_vendidas_previas(200).is_err());
    assert!(base.con_vendidas_previas(196).is_ok());
}

#[test]
fn mide_correctamente_con_ventas_confirmadas_precargadas() {
    for variante in [Variante::Mutex, Variante::Mpsc, Variante::Desacoplado] {
        let cfg = config(variante, 2, 0)
            .con_vendidas_previas(150)
            .expect("vendidas previas válidas");
        let resultado = medir(&cfg).expect("corrida válida con ventas precargadas");

        assert!(resultado.ventas_ops_s > 0.0, "{variante:?}");
        assert!(resultado.consultas_s > 0.0, "{variante:?}");
        let resumen = resumir(&[resultado]);
        assert!(
            resumen.contains("## Evento de 200 asientos (150 vendidas previas)"),
            "{resumen}"
        );
    }
}

#[test]
fn mide_desacoplado_con_cache_analytics_y_lo_etiqueta_en_resumen() {
    let base_cfg = config(Variante::Desacoplado, 0, 0).con_cache_ms(250);
    let lectores_cfg = config(Variante::Desacoplado, 2, 0).con_cache_ms(250);
    let r_base = medir(&base_cfg).expect("corrida base con caché");
    let r_lectores = medir(&lectores_cfg).expect("corrida con lectores y caché");

    assert!(r_base.ventas_ops_s > 0.0);
    assert!(r_lectores.ventas_ops_s > 0.0);
    assert!(r_lectores.consultas_s > 0.0);
    let texto = resumir(&[r_base, r_lectores]);
    assert!(
        texto.contains("| desacoplado+cache(250ms) | 0 | 0 |"),
        "{texto}"
    );
    assert!(
        texto.contains("| desacoplado+cache(250ms) | 2 | 0 |"),
        "{texto}"
    );
}

#[test]
fn el_binario_rechaza_argumentos_invalidos() {
    let salida = Command::new(env!("CARGO_BIN_EXE_benchmark_analytics"))
        .args(["--repeticiones", "0"])
        .output()
        .expect("ejecutar el binario");

    assert_eq!(salida.status.code(), Some(2));
}
