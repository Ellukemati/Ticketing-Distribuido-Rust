//! Servidor TCP para la simulación del despacho de correos electrónicos.

use crate::constantes::HOST_LOCAL_ESCUCHA;
use crate::mocks::configuracion_mock_mail::ConfiguracionMockMail;
use crate::protocolo::respuesta_mail_json::RespuestaMailJson;
use crate::protocolo::solicitud_mail_json::SolicitudMailJson;
use std::fs::{create_dir_all, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// Mensaje con el que se responde cuando el mock simula una falla del servicio.
const MENSAJE_FALLA_SIMULADA: &str = "Falla simulada del servicio de mail";

/// Estado que el log registra para un mail despachado.
const ESTADO_ENVIADO: &str = "ENVIADO";

/// Estado que el log registra para un mail que el mock rechazó.
const ESTADO_ERROR: &str = "ERROR";

/// Servidor independiente de mocking para la emisión y confirmación de mails con tickets.
///
/// Puede simular un servicio lento (`latencia_ms`) o con fallas (`forzar_error` y
/// `fallar_primeros`), para probar cómo reacciona quien le manda los mails.
pub struct ServidorMockMail {
    config: ConfiguracionMockMail,
    /// Solicitudes de mail recibidas hasta ahora, compartido por todas las conexiones.
    recibidas: Arc<Mutex<u64>>,
    /// Lock exclusivo para serializar escrituras al archivo de log entre conexiones concurrentes.
    lock_log: Arc<Mutex<()>>,
}

impl ServidorMockMail {
    /// Inicializa una nueva instancia del servidor mock de mails.
    pub fn nuevo(config: ConfiguracionMockMail) -> Self {
        Self {
            config,
            recibidas: Arc::new(Mutex::new(0)),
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

        println!("[MOCK MAIL] Servidor escuchando en {}", direccion);
        println!(
            "[MOCK MAIL] Registrando despachos en {}",
            self.config.ruta_log
        );
        println!(
            "[MOCK MAIL] Latencia: {}ms | Forzar error: {} | Fallar primeros: {}",
            self.config.latencia_ms, self.config.forzar_error, self.config.fallar_primeros
        );

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let config = self.config.clone();
                    let recibidas = Arc::clone(&self.recibidas);
                    let lock_log = Arc::clone(&self.lock_log);
                    thread::spawn(move || {
                        if let Err(e) = Self::atender_cliente(stream, config, recibidas, lock_log) {
                            eprintln!("[MOCK MAIL] Error atendiendo conexión: {}", e);
                        }
                    });
                }
                Err(e) => {
                    eprintln!("[MOCK MAIL] Error en accept de conexión: {}", e);
                }
            }
        }

        Ok(())
    }

    /// Atiende una conexión: lee una solicitud por línea y responde cada una.
    fn atender_cliente(
        mut stream: TcpStream,
        config: ConfiguracionMockMail,
        recibidas: Arc<Mutex<u64>>,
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

            let solicitud: SolicitudMailJson = match serde_json::from_str(linea_recibida) {
                Ok(s) => s,
                Err(err) => {
                    eprintln!(
                        "[MOCK MAIL] Formato JSON inválido recibido: '{}' (Error: {})",
                        linea_recibida, err
                    );
                    let respuesta =
                        RespuestaMailJson::fallido(format!("Solicitud inválida: {err}"));
                    Self::responder(&mut stream, &respuesta)?;
                    linea.clear();
                    continue;
                }
            };

            // La decisión se toma al llegar, antes de dormir: "los primeros N" son los
            // primeros en llegar, no los primeros en terminar de esperar.
            let falla = Self::debe_fallar(&config, &recibidas);

            if config.latencia_ms > 0 {
                thread::sleep(Duration::from_millis(config.latencia_ms));
            }

            let estado = if falla { ESTADO_ERROR } else { ESTADO_ENVIADO };
            println!(
                "[MOCK MAIL] {} | Destino {} | Evento {} | Asientos {:?} | Tickets {:?}",
                estado,
                solicitud.email_destino,
                solicitud.evento_id,
                solicitud.asientos,
                solicitud.tickets_ids
            );

            // El log se escribe antes de responder: quien recibe la respuesta ya puede leerlo.
            Self::registrar_log(&config.ruta_log, &solicitud, estado, &lock_log);

            let respuesta = if falla {
                RespuestaMailJson::fallido(MENSAJE_FALLA_SIMULADA)
            } else {
                RespuestaMailJson::exitoso()
            };
            Self::responder(&mut stream, &respuesta)?;

            linea.clear();
        }

        Ok(())
    }

    /// Cuenta una solicitud más y dice si, según la configuración, tiene que fallar.
    ///
    /// Protege el contador de solicitudes recibidas, que comparten todas las conexiones.
    /// Incrementar y comparar ocurren bajo el mismo lock: si fueran dos pasos, dos
    /// conexiones podrían leer el mismo valor y hacer fallar más (o menos) de
    /// `fallar_primeros` solicitudes. El lock se suelta al volver, antes de dormir, escribir
    /// en el log o escribir en el socket: nunca se sostiene junto con `lock_log`.
    ///
    /// Si el lock está envenenado el contador ya no es confiable y se responde con error.
    fn debe_fallar(config: &ConfiguracionMockMail, recibidas: &Mutex<u64>) -> bool {
        match recibidas.lock() {
            Ok(mut cantidad) => {
                *cantidad = cantidad.saturating_add(1);
                config.forzar_error || *cantidad <= config.fallar_primeros
            }
            Err(_) => true,
        }
    }

    /// Serializa la respuesta como una línea JSON y la envía por el socket.
    fn responder(
        stream: &mut TcpStream,
        respuesta: &RespuestaMailJson,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut respuesta_json = serde_json::to_string(respuesta)?;
        respuesta_json.push('\n');
        stream.write_all(respuesta_json.as_bytes())?;
        stream.flush()?;
        Ok(())
    }

    /// Agrega al log una línea con el mail y su estado (`ENVIADO` o `ERROR`) bajo `lock_log`.
    fn registrar_log(
        ruta_log: &str,
        solicitud: &SolicitudMailJson,
        estado: &str,
        lock_log: &Mutex<()>,
    ) {
        let linea = format!(
            "DESTINO: {} | EVENTO: {} | ASIENTOS: {:?} | TICKETS: {:?} | ESTADO: {}\n",
            solicitud.email_destino,
            solicitud.evento_id,
            solicitud.asientos,
            solicitud.tickets_ids,
            estado
        );
        if let Ok(_guard) = lock_log.lock() {
            if let Ok(mut archivo) = OpenOptions::new().create(true).append(true).open(ruta_log) {
                let _ = archivo.write_all(linea.as_bytes());
                let _ = archivo.flush();
            }
        }
    }
}
