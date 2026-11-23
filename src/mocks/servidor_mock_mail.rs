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

/// Servidor independiente de mocking para la emisión y confirmación de mails con tickets.
pub struct ServidorMockMail {
    config: ConfiguracionMockMail,
    lock_log: Arc<Mutex<()>>,
}

impl ServidorMockMail {
    /// Inicializa una nueva instancia del servidor mock de mails.
    pub fn nuevo(config: ConfiguracionMockMail) -> Self {
        Self {
            config,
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

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let config = self.config.clone();
                    let lock_log = Arc::clone(&self.lock_log);
                    thread::spawn(move || {
                        if let Err(e) = Self::atender_cliente(stream, config, lock_log) {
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

    fn atender_cliente(
        mut stream: TcpStream,
        config: ConfiguracionMockMail,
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
                    linea.clear();
                    continue;
                }
            };

            println!(
                "[MOCK MAIL] Enviado a {} | Evento {} | Asientos {:?} | Tickets {:?}",
                solicitud.email_destino,
                solicitud.evento_id,
                solicitud.asientos,
                solicitud.tickets_ids
            );

            Self::registrar_log(&config.ruta_log, &solicitud, &lock_log);

            let respuesta = RespuestaMailJson::exitoso();
            let mut respuesta_json = serde_json::to_string(&respuesta)?;
            respuesta_json.push('\n');
            stream.write_all(respuesta_json.as_bytes())?;
            stream.flush()?;

            linea.clear();
        }

        Ok(())
    }

    /// Escribe la línea de despacho bajo un `Mutex` propio para evitar intercalado entre hilos.
    fn registrar_log(ruta_log: &str, solicitud: &SolicitudMailJson, lock_log: &Mutex<()>) {
        let linea = format!(
            "DESTINO: {} | EVENTO: {} | ASIENTOS: {:?} | TICKETS: {:?}\n",
            solicitud.email_destino, solicitud.evento_id, solicitud.asientos, solicitud.tickets_ids
        );
        if let Ok(_guard) = lock_log.lock() {
            if let Ok(mut archivo) = OpenOptions::new().create(true).append(true).open(ruta_log) {
                let _ = archivo.write_all(linea.as_bytes());
                let _ = archivo.flush();
            }
        }
    }
}
