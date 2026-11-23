//! Tests de integración para LoggerBatch, ProcesadorBatch (MapReduce) y binario `reporte_batch`.

use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use tp_besteffort::persistencia::{
    LoggerBatch, ProcesadorBatch, RegistroPagoBatch, RegistroVentaDiaria,
};
use tp_besteffort::protocolo::EstadoPago;

static CONTADOR_BATCH: AtomicU64 = AtomicU64::new(0);

fn crear_dir_temporal(prefijo: &str) -> PathBuf {
    let n = CONTADOR_BATCH.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tp_besteffort_batch_{prefijo}_{}_{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("crear directorio temporal");
    dir
}

/// Verifica escritura concurrente de ventas y consolidación MapReduce de reporte diario.
#[test]
fn batch_diario_consolida_multiples_archivos_y_exporta_csv_y_json() {
    let dir = crear_dir_temporal("diario");
    let logger = Arc::new(LoggerBatch::nuevo(&dir).expect("logger batch"));

    // Escribir ventas concurrentemente en dos fechas distintas
    let mut handles = Vec::new();
    for hilo in 0..4u32 {
        let logger_clon = Arc::clone(&logger);
        handles.push(thread::spawn(move || {
            let fecha = if hilo % 2 == 0 {
                "2026-11-22"
            } else {
                "2026-11-23"
            };
            let evento_id = (hilo % 2) + 1;
            for j in 0..5u32 {
                let venta = RegistroVentaDiaria {
                    fecha: fecha.to_owned(),
                    timestamp: 1_700_000_000_000 + u64::from(j),
                    transaccion_id: format!("TX-{evento_id}-H{hilo}-{j}"),
                    evento_id,
                    cliente_id: hilo * 10 + j,
                    asientos: vec![1, 2],
                    ticket_ids: vec![format!("T-{hilo}-{j}-1"), format!("T-{hilo}-{j}-2")],
                    monto: 2000,
                };
                logger_clon
                    .registrar_venta(&venta)
                    .expect("registrar venta");
            }
        }));
    }
    for h in handles {
        h.join().expect("join");
    }

    // Buscar todos los archivos de ventas (2 archivos -> activa MapReduce paralelo)
    let archivos = ProcesadorBatch::buscar_archivos_ventas(&dir, None).expect("buscar ventas");
    assert_eq!(archivos.len(), 2);

    let reporte =
        ProcesadorBatch::generar_reporte_diario(&archivos, "todas").expect("reporte diario");
    assert_eq!(reporte.archivos_procesados, 2);
    assert_eq!(reporte.ventas_totales, 20);
    assert_eq!(reporte.entradas_totales, 40);
    assert_eq!(reporte.recaudacion_total, 40_000);
    assert_eq!(reporte.por_evento[&1].ventas_concretadas, 10);
    assert_eq!(reporte.por_evento[&2].ventas_concretadas, 10);

    let ruta_csv = dir.join("reporte_diario.csv");
    let ruta_json = dir.join("reporte_diario.json");
    reporte.exportar_csv(&ruta_csv).expect("exportar csv");
    reporte.exportar_json(&ruta_json).expect("exportar json");

    let csv = fs::read_to_string(&ruta_csv).expect("leer csv");
    assert!(csv.contains("todas,1,10,20,20000"));
    assert!(csv.contains("todas,TOTAL,20,40,40000"));

    let json = fs::read_to_string(&ruta_json).expect("leer json");
    assert!(json.contains("\"recaudacion_total\": 40000"));

    // Filtrar por una fecha puntual
    let archivos_dia =
        ProcesadorBatch::buscar_archivos_ventas(&dir, Some("2026-11-22")).expect("buscar 1 día");
    assert_eq!(archivos_dia.len(), 1);
    let reporte_dia = ProcesadorBatch::generar_reporte_diario(&archivos_dia, "2026-11-22")
        .expect("reporte 1 día");
    assert_eq!(reporte_dia.ventas_totales, 10);
    assert_eq!(reporte_dia.recaudacion_total, 20_000);

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica totalización mensual por estado incluyendo compatibilidad con el log de `mock_pagos`.
#[test]
fn batch_mensual_agrupa_por_estado_y_soporta_formato_mock_pagos() {
    let dir = crear_dir_temporal("mensual");
    let logger = LoggerBatch::nuevo(&dir).expect("logger");

    let pagos = [
        RegistroPagoBatch {
            transaccion_id: String::from("TX-1-P1"),
            cliente_id: 1,
            evento_id: 1,
            monto: 3000,
            estado: EstadoPago::Aprobado,
            mensaje: String::from("OK"),
            timestamp: Some(1_700_000_001_000),
        },
        RegistroPagoBatch {
            transaccion_id: String::from("TX-1-P2"),
            cliente_id: 2,
            evento_id: 1,
            monto: 2000,
            estado: EstadoPago::Rechazado,
            mensaje: String::from("Sin fondos"),
            timestamp: Some(1_700_000_002_000),
        },
        RegistroPagoBatch {
            transaccion_id: String::from("TX-1-P3"),
            cliente_id: 3,
            evento_id: 1,
            monto: 1000,
            estado: EstadoPago::ErrorServicio,
            mensaje: String::from("Timeout"),
            timestamp: Some(1_700_000_003_000),
        },
    ];

    for pago in &pagos {
        logger
            .registrar_pago("2026-11", pago)
            .expect("registrar pago");
    }

    // Segundo archivo con el formato exacto de `logs/pagos_mes.jsonl` (sin campo timestamp)
    let archivo_mock = dir.join("pagos_2026_11_extra.jsonl");
    fs::write(
        &archivo_mock,
        concat!(
            r#"{"cliente_id":7,"estado":"Aprobado","evento_id":1,"mensaje":"Pago aprobado","monto":5000,"transaccion_id":"TX-MOCK-1"}"#,
            "\n",
            r#"{"cliente_id":8,"estado":"Rechazado","evento_id":1,"mensaje":"Sin fondos","monto":1500,"transaccion_id":"TX-MOCK-2"}"#,
            "\n"
        ),
    )
    .expect("escribir mock");

    let archivos = vec![logger.ruta_pagos_mes("2026-11"), archivo_mock];
    let reporte =
        ProcesadorBatch::generar_reporte_mensual(&archivos, "2026-11").expect("reporte mensual");

    assert_eq!(reporte.archivos_procesados, 2);
    assert_eq!(reporte.operaciones_totales, 5);
    assert_eq!(reporte.monto_total_general, 12_500);
    assert_eq!(reporte.por_estado["Aprobado"].cantidad_operaciones, 2);
    assert_eq!(reporte.por_estado["Aprobado"].monto_total, 8_000);
    assert_eq!(reporte.por_estado["Rechazado"].cantidad_operaciones, 2);
    assert_eq!(reporte.por_estado["Rechazado"].monto_total, 3_500);
    assert_eq!(reporte.por_estado["ErrorServicio"].cantidad_operaciones, 1);
    assert_eq!(reporte.por_estado["ErrorServicio"].monto_total, 1_000);

    let ruta_csv = dir.join("reporte_mensual.csv");
    reporte.exportar_csv(&ruta_csv).expect("csv mensual");
    let csv = fs::read_to_string(&ruta_csv).expect("leer csv");
    assert!(csv.contains("2026-11,Aprobado,2,8000"));
    assert!(csv.contains("2026-11,TOTAL,5,12500"));

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica la ejecución CLI real del binario `reporte_batch` en modo diario y mensual.
#[test]
fn binario_reporte_batch_ejecuta_diario_y_mensual_por_cli() {
    let dir = crear_dir_temporal("cli");
    let logger = LoggerBatch::nuevo(&dir).expect("logger");

    logger
        .registrar_venta(&RegistroVentaDiaria {
            fecha: String::from("2026-11-22"),
            timestamp: 1000,
            transaccion_id: String::from("TX-1-P1"),
            evento_id: 1,
            cliente_id: 10,
            asientos: vec![1, 2, 3],
            ticket_ids: vec![
                String::from("EV1-S1-P1"),
                String::from("EV1-S2-P1"),
                String::from("EV1-S3-P1"),
            ],
            monto: 3000,
        })
        .expect("venta cli");

    logger
        .registrar_pago(
            "2026-11",
            &RegistroPagoBatch {
                transaccion_id: String::from("TX-1-P1"),
                cliente_id: 10,
                evento_id: 1,
                monto: 3000,
                estado: EstadoPago::Aprobado,
                mensaje: String::from("Aprobado"),
                timestamp: Some(1000),
            },
        )
        .expect("pago cli");

    let binario = env!("CARGO_BIN_EXE_reporte_batch");
    let salida_diaria = dir.join("salida_diaria.csv");
    let out_diario = Command::new(binario)
        .args([
            "--tipo",
            "diario",
            "--fecha",
            "2026-11-22",
            "--dir",
            dir.to_str().unwrap(),
            "--salida",
            salida_diaria.to_str().unwrap(),
        ])
        .output()
        .expect("ejecutar reporte_batch diario");
    assert!(
        out_diario.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out_diario.stderr)
    );
    let stdout_diario = String::from_utf8_lossy(&out_diario.stdout);
    assert!(stdout_diario.contains("Ventas concretadas: 1"));
    assert!(salida_diaria.exists());

    let salida_mensual = dir.join("salida_mensual.json");
    let out_mensual = Command::new(binario)
        .args([
            "--tipo",
            "mensual",
            "--periodo",
            "2026-11",
            "--dir",
            dir.to_str().unwrap(),
            "--formato",
            "json",
            "--salida",
            salida_mensual.to_str().unwrap(),
        ])
        .output()
        .expect("ejecutar reporte_batch mensual");
    assert!(
        out_mensual.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out_mensual.stderr)
    );
    let stdout_mensual = String::from_utf8_lossy(&out_mensual.stdout);
    assert!(stdout_mensual.contains("Aprobado: 1 operaciones | $3000"));
    assert!(salida_mensual.exists());

    let _ = fs::remove_dir_all(&dir);
}
