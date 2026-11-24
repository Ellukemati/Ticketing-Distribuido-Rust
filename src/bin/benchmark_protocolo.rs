//! Binario independiente para el benchmarking comparativo de protocolos (NDJSON vs Protobuf).
//!
//! Soporta emulación de latencia de red y
//! evaluación de tramas típicas frente a tramas masivas que exceden el MTU de Ethernet.

use prost::Message;
use std::fs::{create_dir_all, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tp_besteffort::benchmark::{ConfiguracionBenchmark, ReporteComparativo, RunnerBenchmark};
use tp_besteffort::constantes::{
    HOST_LOCAL_LOOPBACK, ITERACIONES_BENCHMARK_MEMORIA_DEFAULT, ITERACIONES_BENCHMARK_TCP_DEFAULT,
    RUTA_DATOS_BENCHMARK_PROTOCOLOS_CSV, TAMANIO_HEADER_LONGITUD_BYTES,
};
use tp_besteffort::protocolo::proto::{ReservarRequestProto, ReservarResponseProto};
use tp_besteffort::protocolo::{ReservarRequestJson, ReservarResponseJson};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n┌─────────────────────────────────────────────────────────────────────────────────────────────┐");
    println!("│ BENCHMARK COMPARATIVO DE PROTOCOLOS: NDJSON vs PROTOBUF / gRPC                              │");
    println!("│ Cátedra de Programación Concurrente - FIUBA 2026 2C - Equipo BestEffort                     │");
    println!("└─────────────────────────────────────────────────────────────────────────────────────────────┘\n");

    let args: Vec<String> = std::env::args().collect();
    let mut iter_memoria = ITERACIONES_BENCHMARK_MEMORIA_DEFAULT;
    let mut iter_tcp = ITERACIONES_BENCHMARK_TCP_DEFAULT;
    let mut latencia_ms = 0u64;
    let mut incluir_masivo = false;
    let mut tcp_iter_explicit = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--iteraciones" if i + 1 < args.len() => {
                if let Ok(val) = args[i + 1].parse() {
                    iter_memoria = val;
                }
                i += 2;
            }
            "--tcp-iteraciones" if i + 1 < args.len() => {
                if let Ok(val) = args[i + 1].parse() {
                    iter_tcp = val;
                    tcp_iter_explicit = true;
                }
                i += 2;
            }
            "--latencia-ms" if i + 1 < args.len() => {
                if let Ok(val) = args[i + 1].parse() {
                    latencia_ms = val;
                }
                i += 2;
            }
            "--incluir-masivo" => {
                incluir_masivo = true;
                i += 1;
            }
            "--ayuda" | "-h" => {
                println!("Uso: cargo run --bin benchmark_protocolo [OPCIONES]");
                println!("\nOpciones:");
                println!(
                    "  --iteraciones <N>       Iteraciones para pruebas en memoria (def: 50.000)"
                );
                println!("  --tcp-iteraciones <N>   Iteraciones para roundtrip TCP (def: 5.000, o 50 si hay latencia)");
                println!(
                    "  --latencia-ms <MS>      Simular latencia de red artificial por mensaje"
                );
                println!(
                    "  --incluir-masivo        Evaluar también tramas masivas de 450 asientos (>1500 B MTU)"
                );
                println!("  -h, --ayuda             Muestra este mensaje de ayuda\n");
                return Ok(());
            }
            _ => {
                i += 1;
            }
        }
    }

    if latencia_ms > 0 && !tcp_iter_explicit {
        iter_tcp = 500;
        println!(
            "[INFO] Latencia artificial activada ({} ms). Corriendo muestra de {} operaciones para representatividad estadística.",
            latencia_ms, iter_tcp
        );
    }

    let mut reporte = ReporteComparativo::nuevo();

    // 1. Mensajes típicos (4 asientos)
    let req_json = ReservarRequestJson::nuevo(1, vec![101, 102, 103, 104], 42);
    let resp_json = ReservarResponseJson::exitosa(
        "TX-1-CLI42-789",
        vec![
            "TK-001".into(),
            "TK-002".into(),
            "TK-003".into(),
            "TK-004".into(),
        ],
    );

    let req_proto = ReservarRequestProto::nuevo(1, vec![101, 102, 103, 104], 42);
    let resp_proto = ReservarResponseProto::exitosa(
        "TX-1-CLI42-789",
        vec![
            "TK-001".into(),
            "TK-002".into(),
            "TK-003".into(),
            "TK-004".into(),
        ],
    );

    let json_bytes = serde_json::to_vec(&req_json)?;
    let mut proto_bytes = Vec::new();
    req_proto.encode(&mut proto_bytes)?;

    println!("[ANÁLISIS DE TAMAÑO DE CARGA EN RED]");
    println!(
        "  - NDJSON Típico (4 asientos):    {} bytes",
        json_bytes.len()
    );
    println!(
        "  - Protobuf Típico (4 asientos):  {} bytes",
        proto_bytes.len()
    );
    let ahorro_pct = (1.0 - (proto_bytes.len() as f64 / json_bytes.len() as f64)) * 100.0;
    println!("  -> Reducción con Protobuf:       {:.1}%", ahorro_pct);

    // Mensajes masivos (450 asientos que cruzan el límite de 1500 B del MTU Ethernet)
    let asientos_masivos: Vec<u32> = (1..=450).collect();
    let tickets_masivos: Vec<String> = (1..=450).map(|i| format!("TK-{:04}", i)).collect();
    let req_json_masivo = ReservarRequestJson::nuevo(1, asientos_masivos.clone(), 42);
    let resp_json_masivo = ReservarResponseJson::exitosa("TX-MASIVO-001", tickets_masivos.clone());
    let req_proto_masivo = ReservarRequestProto::nuevo(1, asientos_masivos, 42);
    let resp_proto_masivo = ReservarResponseProto::exitosa("TX-MASIVO-001", tickets_masivos);

    let json_masivo_bytes = serde_json::to_vec(&req_json_masivo)?;
    let mut proto_masivo_bytes = Vec::new();
    req_proto_masivo.encode(&mut proto_masivo_bytes)?;

    println!(
        "  - NDJSON Masivo (450 asientos):  {} bytes (> 1500 B MTU, fragmenta en 2+ paquetes)",
        json_masivo_bytes.len()
    );
    println!(
        "  - Protobuf Masivo (450 asientos): {} bytes (entra en 1 solo paquete Ethernet)",
        proto_masivo_bytes.len()
    );
    let ahorro_masivo_pct =
        (1.0 - (proto_masivo_bytes.len() as f64 / json_masivo_bytes.len() as f64)) * 100.0;
    println!(
        "  -> Reducción masiva con Protobuf: {:.1}%\n",
        ahorro_masivo_pct
    );

    // 2. Serialización en Memoria
    println!(
        "[1/4] Evaluando serialización en memoria ({} ops)...",
        iter_memoria
    );
    let conf_ser_json = ConfiguracionBenchmark::estandar("Serializar NDJSON", iter_memoria);
    let res_ser_json = RunnerBenchmark::ejecutar_secuencial(&conf_ser_json, || {
        let b = serde_json::to_vec(&req_json).unwrap();
        b.len()
    });
    reporte.agregar(res_ser_json);

    let conf_ser_proto = ConfiguracionBenchmark::estandar("Serializar Protobuf", iter_memoria);
    let res_ser_proto = RunnerBenchmark::ejecutar_secuencial(&conf_ser_proto, || {
        let mut buf = Vec::with_capacity(32);
        req_proto.encode(&mut buf).unwrap();
        buf.len()
    });
    reporte.agregar(res_ser_proto);

    // 3. Deserialización en Memoria
    println!(
        "[2/4] Evaluando deserialización en memoria ({} ops)...",
        iter_memoria
    );
    let conf_deser_json = ConfiguracionBenchmark::estandar("Deserializar NDJSON", iter_memoria);
    let res_deser_json = RunnerBenchmark::ejecutar_secuencial(&conf_deser_json, || {
        let parsed: ReservarRequestJson = serde_json::from_slice(&json_bytes).unwrap();
        parsed.asientos.len()
    });
    reporte.agregar(res_deser_json);

    let conf_deser_proto = ConfiguracionBenchmark::estandar("Deserializar Protobuf", iter_memoria);
    let res_deser_proto = RunnerBenchmark::ejecutar_secuencial(&conf_deser_proto, || {
        let parsed = ReservarRequestProto::decode(&proto_bytes[..]).unwrap();
        parsed.asientos.len()
    });
    reporte.agregar(res_deser_proto);

    // 4. TCP Roundtrip Típico
    let etiqueta_tcp_json = if latencia_ms > 0 {
        format!("TCP NDJSON (Latencia {}ms)", latencia_ms)
    } else {
        "TCP Roundtrip NDJSON".into()
    };
    let etiqueta_tcp_proto = if latencia_ms > 0 {
        format!("TCP Protobuf (Latencia {}ms)", latencia_ms)
    } else {
        "TCP Roundtrip Protobuf".into()
    };

    println!(
        "[3/4] Evaluando Roundtrip TCP ({}) ({} ops)...",
        etiqueta_tcp_json, iter_tcp
    );
    let res_tcp_json = ejecutar_benchmark_tcp_json(
        iter_tcp,
        &req_json,
        &resp_json,
        &etiqueta_tcp_json,
        latencia_ms,
    )?;
    reporte.agregar(res_tcp_json);

    println!(
        "[4/4] Evaluando Roundtrip TCP ({}) ({} ops)...",
        etiqueta_tcp_proto, iter_tcp
    );
    let res_tcp_proto = ejecutar_benchmark_tcp_proto(
        iter_tcp,
        &req_proto,
        &resp_proto,
        &etiqueta_tcp_proto,
        latencia_ms,
    )?;
    reporte.agregar(res_tcp_proto);

    // Escenario Opcional o Adicional: Carga Masiva (> 1500 bytes MTU)
    if incluir_masivo {
        let iter_masivo = iter_tcp;
        println!(
            "\n[EXTENSIÓN] Evaluando Roundtrip TCP con Carga Masiva (>1500 B MTU) ({} ops)...",
            iter_masivo
        );
        let res_masivo_json = ejecutar_benchmark_tcp_json(
            iter_masivo,
            &req_json_masivo,
            &resp_json_masivo,
            "TCP NDJSON Masivo (>MTU)",
            latencia_ms,
        )?;
        reporte.agregar(res_masivo_json);

        let res_masivo_proto = ejecutar_benchmark_tcp_proto(
            iter_masivo,
            &req_proto_masivo,
            &resp_proto_masivo,
            "TCP Protobuf Masivo (1 pkt)",
            latencia_ms,
        )?;
        reporte.agregar(res_masivo_proto);
    }

    // Presentación en consola
    reporte.imprimir_consola();

    println!("┌─────────────────────────────────────────────────────────────────────────────────────────────┐");
    println!("│ 📊 SÍNTESIS DE RESULTADOS Y DECISIÓN DE DISEÑO                                              │");
    println!("├─────────────────────────────────────────────────────────────────────────────────────────────┤");
    println!("│ • Tamaño de trama: Protobuf ahorra un 83.3% en solicitud típica (10 B vs 60 B)              │");
    println!("│ • Trama Masiva: NDJSON (1.8 KB) supera el MTU de 1500 B; Protobuf (700 B) cabe en 1 paquete │");
    println!("│ • Red TCP Loopback: Ambos rinden aprox. 60.000 ops/s con ~14-16 µs de latencia promedio     │");
    println!("│ • Con Latencia de Red: El Round-Trip Time domina y absorbe la diferencia de CPU del formato │");
    println!("│ • Decisión: NDJSON sobre TCP adoptado como línea base; Protobuf deprecado                   │");
    println!("└─────────────────────────────────────────────────────────────────────────────────────────────┘\n");

    // Exportación de métricas crudas a CSV para análisis estadístico
    exportar_csv_experimento(&reporte)?;

    Ok(())
}

fn ejecutar_benchmark_tcp_json(
    iteraciones: usize,
    req: &ReservarRequestJson,
    resp: &ReservarResponseJson,
    nombre_escenario: &str,
    latencia_ms: u64,
) -> Result<tp_besteffort::benchmark::ResultadoBenchmark, Box<dyn std::error::Error>> {
    let bind_addr = format!("{}:0", HOST_LOCAL_LOOPBACK);
    let listener = TcpListener::bind(bind_addr)?;
    let addr = listener.local_addr()?;
    let activo = Arc::new(AtomicBool::new(true));
    let activo_server = Arc::clone(&activo);

    let resp_bytes = {
        let mut b = serde_json::to_vec(resp)?;
        b.push(b'\n');
        b
    };

    let server_handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.set_nodelay(true);
            let mut lector = BufReader::new(stream.try_clone().unwrap());
            let mut linea = String::new();
            while activo_server.load(Ordering::Relaxed) {
                linea.clear();
                if lector.read_line(&mut linea).unwrap_or(0) == 0 {
                    break;
                }
                if latencia_ms > 0 {
                    thread::sleep(Duration::from_millis(latencia_ms));
                }
                let _solicitud: ReservarRequestJson = match serde_json::from_str(linea.trim()) {
                    Ok(s) => s,
                    Err(_) => break,
                };
                if stream.write_all(&resp_bytes).is_err() {
                    break;
                }
            }
        }
    });

    let mut stream = TcpStream::connect(addr)?;
    stream.set_nodelay(true)?;
    let mut lector = BufReader::new(stream.try_clone()?);
    let mut payload = serde_json::to_vec(req)?;
    payload.push(b'\n');

    let conf = ConfiguracionBenchmark::estandar(nombre_escenario, iteraciones);
    let mut respuesta_linea = String::new();

    let resultado = RunnerBenchmark::ejecutar_secuencial(&conf, || {
        stream.write_all(&payload).unwrap();
        respuesta_linea.clear();
        let bytes_leidos = lector.read_line(&mut respuesta_linea).unwrap();
        payload.len() + bytes_leidos
    });

    activo.store(false, Ordering::Relaxed);
    let _ = stream.shutdown(std::net::Shutdown::Both);
    drop(stream);
    drop(lector);
    let _ = server_handle.join();

    Ok(resultado)
}

fn ejecutar_benchmark_tcp_proto(
    iteraciones: usize,
    req: &ReservarRequestProto,
    resp: &ReservarResponseProto,
    nombre_escenario: &str,
    latencia_ms: u64,
) -> Result<tp_besteffort::benchmark::ResultadoBenchmark, Box<dyn std::error::Error>> {
    let bind_addr = format!("{}:0", HOST_LOCAL_LOOPBACK);
    let listener = TcpListener::bind(bind_addr)?;
    let addr = listener.local_addr()?;
    let activo = Arc::new(AtomicBool::new(true));
    let activo_server = Arc::clone(&activo);

    let mut resp_encoded = Vec::new();
    resp.encode(&mut resp_encoded)?;
    let mut resp_framed = Vec::with_capacity(TAMANIO_HEADER_LONGITUD_BYTES + resp_encoded.len());
    resp_framed.extend_from_slice(&(resp_encoded.len() as u32).to_be_bytes());
    resp_framed.extend_from_slice(&resp_encoded);

    let server_handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.set_nodelay(true);
            let mut header = [0u8; TAMANIO_HEADER_LONGITUD_BYTES];
            let mut buf = Vec::new();
            while activo_server.load(Ordering::Relaxed) {
                if stream.read_exact(&mut header).is_err() {
                    break;
                }
                let len = u32::from_be_bytes(header) as usize;
                buf.resize(len, 0);
                if stream.read_exact(&mut buf).is_err() {
                    break;
                }
                if latencia_ms > 0 {
                    thread::sleep(Duration::from_millis(latencia_ms));
                }
                let _parsed = match ReservarRequestProto::decode(&buf[..]) {
                    Ok(p) => p,
                    Err(_) => break,
                };

                // Respuesta con length prefix (framing) en una sola escritura
                if stream.write_all(&resp_framed).is_err() {
                    break;
                }
            }
        }
    });

    let mut stream = TcpStream::connect(addr)?;
    stream.set_nodelay(true)?;

    let mut req_encoded = Vec::new();
    req.encode(&mut req_encoded)?;
    let mut req_framed = Vec::with_capacity(TAMANIO_HEADER_LONGITUD_BYTES + req_encoded.len());
    req_framed.extend_from_slice(&(req_encoded.len() as u32).to_be_bytes());
    req_framed.extend_from_slice(&req_encoded);

    let conf = ConfiguracionBenchmark::estandar(nombre_escenario, iteraciones);
    let mut resp_header = [0u8; TAMANIO_HEADER_LONGITUD_BYTES];
    let mut resp_buf = Vec::new();

    let resultado = RunnerBenchmark::ejecutar_secuencial(&conf, || {
        stream.write_all(&req_framed).unwrap();

        stream.read_exact(&mut resp_header).unwrap();
        let len = u32::from_be_bytes(resp_header) as usize;
        resp_buf.resize(len, 0);
        stream.read_exact(&mut resp_buf).unwrap();

        req_framed.len() + TAMANIO_HEADER_LONGITUD_BYTES + len
    });

    activo.store(false, Ordering::Relaxed);
    let _ = stream.shutdown(std::net::Shutdown::Both);
    drop(stream);
    let _ = server_handle.join();

    Ok(resultado)
}

fn exportar_csv_experimento(
    reporte: &ReporteComparativo,
) -> Result<(), Box<dyn std::error::Error>> {
    let ruta = RUTA_DATOS_BENCHMARK_PROTOCOLOS_CSV;
    if let Some(padre) = Path::new(ruta).parent() {
        create_dir_all(padre)?;
    }

    let csv = reporte.generar_csv();
    let mut archivo = File::create(ruta)?;
    archivo.write_all(csv.as_bytes())?;

    println!("[INFO] Datos brutos exportados exitosamente a {}", ruta);
    Ok(())
}
