//! Servidor TCP para la simulación del procesador de pagos.

use crate::constantes::{
    HOST_LOCAL_ESCUCHA, MAX_BYTES_LINEA_SOLICITUD, MAX_ENTRADAS_CACHE_IDEMPOTENCIA,
    TIMEOUT_CONEXION_MOCK_SEGUNDOS,
};
use crate::mocks::configuracion_mock_pagos::ConfiguracionMockPagos;
use crate::protocolo::respuesta_pago_json::RespuestaPagoJson;
use crate::protocolo::solicitud_pago_json::SolicitudPagoJson;
use std::collections::{HashMap, VecDeque};
use std::fs::{create_dir_all, File, OpenOptions};
use std::io::{self, BufRead, BufReader, IsTerminal, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

/// Máximo de conexiones TCP atendidas simultáneamente por el mock de pagos.
const MAX_CONEXIONES_MOCK_PAGOS: usize = 256;

/// Caché de idempotencia acotado con desalojo FIFO para conservar las transacciones recientes.
type CacheIdempotencia = (HashMap<String, RespuestaPagoJson>, VecDeque<String>);

/// Servidor independiente de mocking para el sistema externo de transacciones de pago.
pub struct ServidorMockPagos {
    config: ConfiguracionMockPagos,
    cache_idempotencia: Arc<Mutex<CacheIdempotencia>>,
    archivo_log: Arc<Mutex<Option<File>>>,
    conexiones_activas: Arc<AtomicUsize>,
}

impl ServidorMockPagos {
    /// Inicializa una nueva instancia del servidor mock.
    pub fn nuevo(config: ConfiguracionMockPagos) -> Self {
        Self {
            config,
            cache_idempotencia: Arc::new(Mutex::new((HashMap::new(), VecDeque::new()))),
            archivo_log: Arc::new(Mutex::new(None)),
            conexiones_activas: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Inicia el bucle de escucha del socket TCP.
    pub fn iniciar(&self) -> Result<(), Box<dyn std::error::Error>> {
        let direccion = format!("{}:{}", HOST_LOCAL_ESCUCHA, self.config.puerto);
        let listener = TcpListener::bind(&direccion)?;

        if let Some(padre) = Path::new(&self.config.ruta_log).parent() {
            let _ = create_dir_all(padre);
        }

        Self::imprimir_consola(&format!(
            "[MOCK PAGOS] Servidor escuchando en {}",
            direccion
        ));
        Self::imprimir_consola(&format!(
            "[MOCK PAGOS] Latencia: {}ms | Forzar rechazo: {} | Forzar error: {}",
            self.config.latencia_ms, self.config.forzar_rechazo, self.config.forzar_error
        ));

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let previas = self.conexiones_activas.fetch_add(1, Ordering::AcqRel);
                    if previas >= MAX_CONEXIONES_MOCK_PAGOS {
                        self.conexiones_activas.fetch_sub(1, Ordering::AcqRel);
                        drop(stream);
                        continue;
                    }
                    let config = self.config.clone();
                    let cache = Arc::clone(&self.cache_idempotencia);
                    let archivo_log = Arc::clone(&self.archivo_log);
                    let activas = Arc::clone(&self.conexiones_activas);
                    if thread::Builder::new()
                        .spawn(move || {
                            let _ = catch_unwind(AssertUnwindSafe(|| {
                                if let Err(e) =
                                    Self::atender_cliente(stream, config, cache, archivo_log)
                                {
                                    eprintln!("[MOCK PAGOS] Error atendiendo conexión: {}", e);
                                }
                            }));
                            activas.fetch_sub(1, Ordering::AcqRel);
                        })
                        .is_err()
                    {
                        self.conexiones_activas.fetch_sub(1, Ordering::AcqRel);
                    }
                }
                Err(e) => {
                    eprintln!("[MOCK PAGOS] Error en accept de conexión: {}", e);
                }
            }
        }

        Ok(())
    }

    fn atender_cliente(
        stream: TcpStream,
        config: ConfiguracionMockPagos,
        cache: Arc<Mutex<CacheIdempotencia>>,
        archivo_log: Arc<Mutex<Option<File>>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let timeout = Duration::from_secs(TIMEOUT_CONEXION_MOCK_SEGUNDOS);
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(timeout));
        let _ = stream.set_write_timeout(Some(timeout));
        let mut lector = BufReader::new(stream);
        let mut linea = String::new();
        let limite = u64::try_from(MAX_BYTES_LINEA_SOLICITUD)
            .unwrap_or(u64::MAX)
            .saturating_add(1);

        loop {
            linea.clear();
            let leidos = lector.by_ref().take(limite).read_line(&mut linea)?;
            if leidos == 0 {
                break;
            }
            if leidos > MAX_BYTES_LINEA_SOLICITUD && !linea.ends_with('\n') {
                let respuesta =
                    RespuestaPagoJson::rechazada("INVALID", "Solicitud supera el tamaño máximo");
                Self::escribir_respuesta(lector.get_mut(), &respuesta)?;
                break;
            }

            let linea_recibida = linea.trim();
            if linea_recibida.is_empty() {
                continue;
            }

            let solicitud: SolicitudPagoJson = match serde_json::from_str(linea_recibida) {
                Ok(s) => s,
                Err(err) => {
                    eprintln!(
                        "[MOCK PAGOS] Formato JSON inválido recibido: '{}' (Error: {})",
                        linea_recibida, err
                    );
                    let respuesta = RespuestaPagoJson::rechazada(
                        "INVALID",
                        format!("Solicitud JSON inválida: {err}"),
                    );
                    Self::escribir_respuesta(lector.get_mut(), &respuesta)?;
                    continue;
                }
            };

            if config.latencia_ms > 0 {
                thread::sleep(Duration::from_millis(config.latencia_ms));
            }

            // Se resuelve idempotencia bajo el lock del caché sin hacer I/O ni `println!` dentro.
            let (respuesta, es_nueva, log_consola) = {
                let mut guard = cache
                    .lock()
                    .map_err(|_| "Lock de caché de idempotencia envenenado")?;
                let (mapa, orden) = &mut *guard;
                if let Some(previo) = mapa.get(&solicitud.transaccion_id) {
                    let mut reintento = previo.clone();
                    reintento.fue_reintento_idempotente = true;
                    let msg = format!(
                        "[MOCK PAGOS] Tx #{} | REINTENTO (Idempotente) -> {:?} previo confirmado",
                        solicitud.transaccion_id, previo.estado
                    );
                    (reintento, false, msg)
                } else if solicitud.solo_consulta {
                    let msg = format!(
                        "[MOCK PAGOS] Tx #{} | CONSULTA -> NO REGISTRADA (no se ejecuta cobro)",
                        solicitud.transaccion_id
                    );
                    (
                        RespuestaPagoJson::rechazada(
                            &solicitud.transaccion_id,
                            "Transacción no registrada en pagos",
                        ),
                        false,
                        msg,
                    )
                } else {
                    let (res, msg) = Self::resolver_cobro(&config, &solicitud);
                    if mapa.len() >= MAX_ENTRADAS_CACHE_IDEMPOTENCIA {
                        if let Some(antigua) = orden.pop_front() {
                            mapa.remove(&antigua);
                        }
                    }
                    orden.push_back(solicitud.transaccion_id.clone());
                    mapa.insert(solicitud.transaccion_id.clone(), res.clone());
                    (res, true, msg)
                }
            };

            Self::imprimir_consola(&log_consola);

            if es_nueva {
                Self::registrar_log(&config.ruta_log, &solicitud, &respuesta, &archivo_log);
            }

            Self::escribir_respuesta(lector.get_mut(), &respuesta)?;
        }

        Ok(())
    }

    /// Imprime una línea de consola coloreada si stdout es una terminal interactiva.
    fn imprimir_consola(linea: &str) {
        if !io::stdout().is_terminal() {
            println!("{linea}");
            return;
        }
        let color = if linea.contains("-> APROBADO") {
            "\x1b[1;92m"
        } else if linea.contains("-> ERROR") {
            "\x1b[1;91m"
        } else if linea.contains("-> RECHAZADO") {
            "\x1b[1;93m"
        } else if linea.contains("REINTENTO") || linea.contains("CONSULTA") {
            "\x1b[1;95m"
        } else {
            "\x1b[1;96m"
        };
        println!("{color}{linea}\x1b[0m");
    }

    fn escribir_respuesta(
        stream: &mut TcpStream,
        respuesta: &RespuestaPagoJson,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut respuesta_json = serde_json::to_string(respuesta)?;
        respuesta_json.push('\n');
        stream.write_all(respuesta_json.as_bytes())?;
        stream.flush()?;
        Ok(())
    }

    fn resolver_cobro(
        config: &ConfiguracionMockPagos,
        solicitud: &SolicitudPagoJson,
    ) -> (RespuestaPagoJson, String) {
        if config.forzar_error {
            (
                RespuestaPagoJson::error_servicio(&solicitud.transaccion_id),
                format!(
                    "[MOCK PAGOS] Tx #{} | Cliente {} | ${} -> ERROR: Falla técnica forzada por flag ({}ms)",
                    solicitud.transaccion_id,
                    solicitud.cliente_id,
                    solicitud.monto,
                    config.latencia_ms
                ),
            )
        } else if config.forzar_rechazo {
            (
                RespuestaPagoJson::rechazada(
                    &solicitud.transaccion_id,
                    "Fondos insuficientes en la cuenta",
                ),
                format!(
                    "[MOCK PAGOS] Tx #{} | Cliente {} | ${} -> RECHAZADO: Fondos insuficientes forzado por flag ({}ms)",
                    solicitud.transaccion_id,
                    solicitud.cliente_id,
                    solicitud.monto,
                    config.latencia_ms
                ),
            )
        } else {
            (
                RespuestaPagoJson::aprobada(&solicitud.transaccion_id, false),
                format!(
                    "[MOCK PAGOS] Tx #{} | Cliente {} | ${} -> APROBADO ({}ms)",
                    solicitud.transaccion_id,
                    solicitud.cliente_id,
                    solicitud.monto,
                    config.latencia_ms
                ),
            )
        }
    }

    /// Persiste la operación de pago en NDJSON reutilizando el archivo abierto bajo su `Mutex`.
    fn registrar_log(
        ruta_log: &str,
        solicitud: &SolicitudPagoJson,
        respuesta: &RespuestaPagoJson,
        archivo_log: &Mutex<Option<File>>,
    ) {
        let registro = serde_json::json!({
            "transaccion_id": solicitud.transaccion_id,
            "cliente_id": solicitud.cliente_id,
            "evento_id": solicitud.evento_id,
            "monto": solicitud.monto,
            "estado": respuesta.estado,
            "mensaje": respuesta.mensaje
        });
        let linea = format!("{registro}\n");
        let mut guard = archivo_log.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            if let Ok(archivo) = OpenOptions::new().create(true).append(true).open(ruta_log) {
                *guard = Some(archivo);
            }
        }
        if let Some(archivo) = guard.as_mut() {
            if archivo.write_all(linea.as_bytes()).is_err() || archivo.flush().is_err() {
                *guard = None;
            }
        }
    }
}
