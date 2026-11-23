//! Pruebas de que las compras alimentan los logs de los reportes impositivos, de punta a punta.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use tp_besteffort::compra::{OrquestadorCompra, ResultadoCobro, ResultadoCompra, SolicitudCompra};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::persistencia::{
    LoggerBatch, ProcesadorBatch, RegistroComprasBatch, RegistroPagoBatch, RegistroVentaDiaria,
};
use tp_besteffort::protocolo::EstadoPago;

const EVENTO: u32 = 1;
const MONTO: u64 = 2000;
/// 2023-11-14 22:13:20 UTC.
const AHORA: u64 = 1_700_000_000_000;
const FECHA: &str = "2023-11-14";
const PERIODO: &str = "2023-11";

static CONTADOR_TEMP: AtomicU64 = AtomicU64::new(0);

/// Directorio temporal propio para los logs de una prueba.
fn dir_temporal() -> PathBuf {
    let n = CONTADOR_TEMP.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("tp_besteffort_batch_{}_{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// Orquestador sobre un evento de 10 x 20 asientos, con el registro batch en `dir`.
fn armar(dir: &Path, cobro: ResultadoCobro) -> (OrquestadorCompra, Arc<RegistroComprasBatch>) {
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 10, 20).expect("grilla válida");
    let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(vec![evento]));
    let logger = Arc::new(LoggerBatch::nuevo(dir).expect("directorio de logs"));
    let registro = Arc::new(RegistroComprasBatch::nuevo(logger));
    let orquestador = OrquestadorCompra::nuevo(motor, Arc::new(GestorPagosFalso::nuevo(cobro)))
        .con_registro(Arc::clone(&registro) as _);
    (orquestador, registro)
}

fn solicitud(pedido: u64, asientos: &[u32]) -> SolicitudCompra {
    SolicitudCompra::nuevo(pedido, EVENTO, asientos.to_vec(), 7, MONTO)
}

/// Lee un archivo NDJSON como una lista de registros.
fn leer<T: serde::de::DeserializeOwned>(ruta: &Path) -> Vec<T> {
    fs::read_to_string(ruta)
        .expect("el archivo existe")
        .lines()
        .map(|linea| serde_json::from_str(linea).expect("cada línea es un registro válido"))
        .collect()
}

#[test]
fn una_venta_aprobada_queda_en_los_logs_del_dia_y_del_mes() {
    let dir = dir_temporal();
    let (orquestador, registro) = armar(&dir, ResultadoCobro::Aprobado);

    let resultado = orquestador.comprar(&solicitud(1, &[2, 1]), AHORA);

    assert!(matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })));
    let ventas: Vec<RegistroVentaDiaria> = leer(&dir.join("ventas_2023_11_14.jsonl"));
    assert_eq!(ventas.len(), 1);
    assert_eq!(ventas[0].fecha, FECHA);
    assert_eq!(ventas[0].timestamp, AHORA);
    assert_eq!(ventas[0].transaccion_id, "TX-1-P1");
    assert_eq!(ventas[0].asientos, vec![1, 2]);
    assert_eq!(ventas[0].ticket_ids, vec!["EV1-S1-P1", "EV1-S2-P1"]);
    assert_eq!((ventas[0].cliente_id, ventas[0].monto), (7, MONTO));
    let pagos: Vec<RegistroPagoBatch> = leer(&dir.join("pagos_2023_11.jsonl"));
    assert_eq!(pagos.len(), 1);
    assert_eq!(pagos[0].estado, EstadoPago::Aprobado);
    assert_eq!(pagos[0].transaccion_id, "TX-1-P1");
    assert_eq!(pagos[0].timestamp, Some(AHORA));
    assert_eq!(registro.fallos(), 0);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn un_pago_rechazado_o_incierto_queda_solo_en_el_log_de_pagos() {
    let dir = dir_temporal();
    let rechazo = ResultadoCobro::Rechazado {
        motivo: String::from("sin fondos"),
    };
    let incierto = ResultadoCobro::Incierto {
        motivo: String::from("timeout"),
    };
    let (con_rechazo, _) = armar(&dir, rechazo);
    let (con_incierto, _) = armar(&dir, incierto);

    con_rechazo.comprar(&solicitud(1, &[1]), AHORA).unwrap();
    con_incierto.comprar(&solicitud(2, &[3]), AHORA).unwrap();

    assert!(!dir.join("ventas_2023_11_14.jsonl").exists());
    let pagos: Vec<RegistroPagoBatch> = leer(&dir.join("pagos_2023_11.jsonl"));
    assert_eq!(pagos.len(), 2);
    assert_eq!(pagos[0].estado, EstadoPago::Rechazado);
    assert_eq!(pagos[0].mensaje, "sin fondos");
    // Un cobro incierto se informa como falla del servicio de pagos.
    assert_eq!(pagos[1].estado, EstadoPago::ErrorServicio);
    assert_eq!(pagos[1].mensaje, "timeout");
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn los_reportes_diario_y_mensual_totalizan_lo_que_anotaron_las_compras() {
    let dir = dir_temporal();
    let rechazo = ResultadoCobro::Rechazado {
        motivo: String::from("sin fondos"),
    };
    let (aprobada, _) = armar(&dir, ResultadoCobro::Aprobado);
    let (rechazada, _) = armar(&dir, rechazo);
    // Dos ventas (3 entradas) y un rechazo.
    aprobada.comprar(&solicitud(1, &[1, 2]), AHORA).unwrap();
    aprobada.comprar(&solicitud(2, &[5]), AHORA).unwrap();
    rechazada.comprar(&solicitud(3, &[9]), AHORA).unwrap();

    let ventas = ProcesadorBatch::buscar_archivos_ventas(&dir, Some(FECHA)).unwrap();
    let diario = ProcesadorBatch::generar_reporte_diario(&ventas, FECHA).unwrap();
    let pagos = ProcesadorBatch::buscar_archivos_pagos(&dir, Some(PERIODO)).unwrap();
    let mensual = ProcesadorBatch::generar_reporte_mensual(&pagos, PERIODO).unwrap();

    assert_eq!(diario.ventas_totales, 2);
    assert_eq!(diario.entradas_totales, 3);
    // El monto es por compra, no por entrada: cada solicitud cobra MONTO.
    assert_eq!(diario.recaudacion_total, 2 * MONTO);
    assert_eq!(mensual.operaciones_totales, 3);
    assert_eq!(mensual.por_estado["Aprobado"].cantidad_operaciones, 2);
    assert_eq!(mensual.por_estado["Rechazado"].cantidad_operaciones, 1);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn compras_concurrentes_no_pierden_ni_mezclan_anotaciones() {
    const COMPRADORES: usize = 16;
    const COMPRAS_POR_HILO: usize = 5;
    let dir = dir_temporal();
    let (orquestador, registro) = armar(&dir, ResultadoCobro::Aprobado);
    let barrera = Barrier::new(COMPRADORES);

    thread::scope(|s| {
        for hilo in 0..COMPRADORES {
            let (orquestador, barrera) = (&orquestador, &barrera);
            s.spawn(move || {
                barrera.wait();
                for compra in 0..COMPRAS_POR_HILO {
                    // Un asiento propio por compra: ninguna choca con otra.
                    let indice = hilo * COMPRAS_POR_HILO + compra;
                    let pedido = u64::try_from(indice).expect("cabe") + 1;
                    let asiento = u32::try_from(indice).expect("cabe") + 1;
                    let resultado = orquestador.comprar(&solicitud(pedido, &[asiento]), AHORA);
                    assert!(matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })));
                }
            });
        }
    });

    let total = COMPRADORES * COMPRAS_POR_HILO;
    // `leer` falla si una sola línea está cortada o mezclada con otra.
    let ventas: Vec<RegistroVentaDiaria> = leer(&dir.join("ventas_2023_11_14.jsonl"));
    let pagos: Vec<RegistroPagoBatch> = leer(&dir.join("pagos_2023_11.jsonl"));
    assert_eq!((ventas.len(), pagos.len()), (total, total));
    let mut transacciones: Vec<&str> = ventas.iter().map(|v| v.transaccion_id.as_str()).collect();
    transacciones.sort_unstable();
    transacciones.dedup();
    assert_eq!(
        transacciones.len(),
        total,
        "cada venta se anotó una sola vez"
    );
    assert_eq!(registro.fallos(), 0);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn si_no_se_puede_escribir_la_compra_sigue_confirmada_y_el_fallo_se_cuenta() {
    let dir = dir_temporal();
    let (orquestador, registro) = armar(&dir, ResultadoCobro::Aprobado);
    // Sin el directorio, las dos anotaciones (cobro y venta) fallan.
    fs::remove_dir_all(&dir).expect("borrar el directorio de logs");

    let resultado = orquestador.comprar(&solicitud(1, &[1]), AHORA);

    assert!(matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })));
    assert_eq!(registro.fallos(), 2);
}
