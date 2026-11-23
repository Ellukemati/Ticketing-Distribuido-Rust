//! Servidor TCP para la simulación del procesador de pagos.

use crate::constantes::HOST_LOCAL_ESCUCHA;
use crate::mocks::configuracion_mock_pagos::ConfiguracionMockPagos;
use crate::protocolo::respuesta_pago_json::RespuestaPagoJson;
use crate::protocolo::solicitud_pago_json::SolicitudPagoJson;
use std::collections::HashMap;
use std::fs::{create_dir_all, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// Servidor independiente de mocking para el sistema externo de transacciones de pago.
pub struct ServidorMockPagos {
    config: ConfiguracionMockPagos,
    cache_idempotencia: Arc<Mutex<HashMap<String, RespuestaPagoJson>>>,
    lock_log: Arc<Mutex<()>>,
}

impl ServidorMockPagos {
    /// Inicializa una nueva instancia del servidor mock.
    pub fn nuevo(config: ConfiguracionMockPagos) -> Self {
        Self {
            config,
            cache_idempotencia: Arc::new(Mutex::new(HashMap::new())),
            lock_log: Arc::new(Mutex::new(())),
        }
    }

    /// Inicia el bucle de escucha del socket TCP.
    pub fn iniciar(&self) -> Result<(), Box<dyn std::error::Error>> {
        let direccion = format!("{}:{}", HOST_LOCAL_ESCUCHA, self.config.puerto);
        let listener = TcpListener::bind(&direccion)?;

        if let Some(padre) = Path::new(&self.config.ruta_log).parent() {
            let _ = create_dir_all(padre);
        }

        println!("[MOCK PAGOS] Servidor escuchando en {}", direccion);
        println!(
            "[MOCK PAGOS] Latencia: {}ms | Forzar rechazo: {} | Forzar error: {}",
            self.config.latencia_ms, self.config.forzar_rechazo, self.config.forzar_error
        );

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let config = self.config.clone();
                    let cache = Arc::clone(&self.cache_idempotencia);
                    let lock_log = Arc::clone(&self.lock_log);
                    thread::spawn(move || {
                        if let Err(e) = Self::atender_cliente(stream, config, cache, lock_log) {
                            eprintln!("[MOCK PAGOS] Error atendiendo conexión: {}", e);
                        }
                    });
                }
                Err(e) => {
                    eprintln!("[MOCK PAGOS] Error en accept de conexión: {}", e);
                }
            }
        }

        Ok(())
    }

    fn atender_cliente(
        mut stream: TcpStream,
        config: ConfiguracionMockPagos,
        cache: Arc<Mutex<HashMap<String, RespuestaPagoJson>>>,
        lock_log: Arc<Mutex<()>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let _ = stream.set_nodelay(true);
        let stream_clone = stream.try_clone()?;
        let mut lector = BufReader::new(stream_clone);
        let mut linea = String::new();

        while lector.read_line(&mut linea)? > 0 {
            let linea_recibida = linea.trim();
            if linea_recibida.is_empty() {
                linea.clear();
                continue;
            }

            let solicitud: SolicitudPagoJson = match serde_json::from_str(linea_recibida) {
                Ok(s) => s,
                Err(err) => {
                    eprintln!(
                        "[MOCK PAGOS] Formato JSON inválido recibido: '{}' (Error: {})",
                        linea_recibida, err
                    );
                    linea.clear();
                    continue;
                }
            };

            if config.latencia_ms > 0 {
                thread::sleep(Duration::from_millis(config.latencia_ms));
            }

            // Se resuelve idempotencia bajo el lock del caché y se suelta antes del I/O a disco.
            let (respuesta, es_nueva) = {
                let mut guard = cache
                    .lock()
                    .map_err(|_| "Lock de caché de idempotencia envenenado")?;
                if let Some(previo) = guard.get(&solicitud.transaccion_id) {
                    let mut reintento = previo.clone();
                    reintento.fue_reintento_idempotente = true;
                    println!(
                        "[MOCK PAGOS] Tx #{} | REINTENTO (Idempotente) -> {:?} previo confirmado",
                        solicitud.transaccion_id, previo.estado
                    );
                    (reintento, false)
                } else {
                    let res = Self::resolver_cobro(&config, &solicitud);
                    guard.insert(solicitud.transaccion_id.clone(), res.clone());
                    (res, true)
                }
            };

            if es_nueva {
                Self::registrar_log(&config.ruta_log, &solicitud, &respuesta, &lock_log);
            }

            let mut respuesta_json = serde_json::to_string(&respuesta)?;
            respuesta_json.push('\n');
            stream.write_all(respuesta_json.as_bytes())?;
            stream.flush()?;

            linea.clear();
        }

        Ok(())
    }

    fn resolver_cobro(
        config: &ConfiguracionMockPagos,
        solicitud: &SolicitudPagoJson,
    ) -> RespuestaPagoJson {
        if config.forzar_error {
            println!(
                "[MOCK PAGOS] Tx #{} | Cliente {} | ${} -> ERROR: Falla técnica forzada por flag ({}ms)",
                solicitud.transaccion_id,
                solicitud.cliente_id,
                solicitud.monto,
                config.latencia_ms
            );
            RespuestaPagoJson::error_servicio(&solicitud.transaccion_id)
        } else if config.forzar_rechazo {
            println!(
                "[MOCK PAGOS] Tx #{} | Cliente {} | ${} -> RECHAZADO: Fondos insuficientes forzado por flag ({}ms)",
                solicitud.transaccion_id,
                solicitud.cliente_id,
                solicitud.monto,
                config.latencia_ms
            );
            RespuestaPagoJson::rechazada(
                &solicitud.transaccion_id,
                "Fondos insuficientes en la cuenta",
            )
        } else {
            println!(
                "[MOCK PAGOS] Tx #{} | Cliente {} | ${} -> APROBADO ({}ms)",
                solicitud.transaccion_id, solicitud.cliente_id, solicitud.monto, config.latencia_ms
            );
            RespuestaPagoJson::aprobada(&solicitud.transaccion_id, false)
        }
    }

    /// Persiste la operación de pago en NDJSON bajo su propio `Mutex` fuera del lock del caché.
    fn registrar_log(
        ruta_log: &str,
        solicitud: &SolicitudPagoJson,
        respuesta: &RespuestaPagoJson,
        lock_log: &Mutex<()>,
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
        if let Ok(_guard) = lock_log.lock() {
            if let Ok(mut archivo) = OpenOptions::new().create(true).append(true).open(ruta_log) {
                let _ = archivo.write_all(linea.as_bytes());
                let _ = archivo.flush();
            }
        }
    }
}
