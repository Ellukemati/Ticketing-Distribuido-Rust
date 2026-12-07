//! Servidor TCP para la simulación del despacho de correos electrónicos.

use crate::constantes::{
    HOST_LOCAL_ESCUCHA, MAX_BYTES_LINEA_SOLICITUD, TIMEOUT_CONEXION_MOCK_SEGUNDOS,
};
use crate::mocks::configuracion_mock_mail::ConfiguracionMockMail;
use crate::protocolo::respuesta_mail_json::RespuestaMailJson;
use crate::protocolo::solicitud_mail_json::SolicitudMailJson;
use std::fs::{create_dir_all, File, OpenOptions};
use std::io::{self, BufRead, BufReader, IsTerminal, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

/// Máximo de conexiones TCP atendidas simultáneamente por el mock de mail.
const MAX_CONEXIONES_MOCK_MAIL: usize = 256;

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
    recibidas: Arc<AtomicU64>,
    /// Archivo de log compartido y protegido por `Mutex` para reutilizar el descriptor.
    archivo_log: Arc<Mutex<Option<File>>>,
    /// Conexiones simultáneas activas para acotar hilos del SO.
    conexiones_activas: Arc<AtomicUsize>,
}

impl ServidorMockMail {
    /// Inicializa una nueva instancia del servidor mock de mails.
    pub fn nuevo(config: ConfiguracionMockMail) -> Self {
        Self {
            config,
            recibidas: Arc::new(AtomicU64::new(0)),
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

        Self::imprimir_consola(&format!("[MOCK MAIL] Servidor escuchando en {}", direccion));
        Self::imprimir_consola(&format!(
            "[MOCK MAIL] Registrando despachos en {}",
            self.config.ruta_log
        ));
        Self::imprimir_consola(&format!(
            "[MOCK MAIL] Latencia: {}ms | Forzar error: {} | Fallar primeros: {}",
            self.config.latencia_ms, self.config.forzar_error, self.config.fallar_primeros
        ));

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let previas = self.conexiones_activas.fetch_add(1, Ordering::AcqRel);
                    if previas >= MAX_CONEXIONES_MOCK_MAIL {
                        self.conexiones_activas.fetch_sub(1, Ordering::AcqRel);
                        drop(stream);
                        continue;
                    }
                    let config = self.config.clone();
                    let recibidas = Arc::clone(&self.recibidas);
                    let archivo_log = Arc::clone(&self.archivo_log);
                    let activas = Arc::clone(&self.conexiones_activas);
                    if thread::Builder::new()
                        .spawn(move || {
                            let _ = catch_unwind(AssertUnwindSafe(|| {
                                if let Err(e) =
                                    Self::atender_cliente(stream, config, recibidas, archivo_log)
                                {
                                    eprintln!("[MOCK MAIL] Error atendiendo conexión: {}", e);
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
                    eprintln!("[MOCK MAIL] Error en accept de conexión: {}", e);
                }
            }
        }

        Ok(())
    }

    /// Atiende una conexión: lee una solicitud acotada por línea y responde cada una.
    fn atender_cliente(
        stream: TcpStream,
        config: ConfiguracionMockMail,
        recibidas: Arc<AtomicU64>,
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
                let respuesta = RespuestaMailJson::fallido("Solicitud supera el tamaño máximo");
                Self::responder(lector.get_mut(), &respuesta)?;
                break;
            }

            let linea_recibida = linea.trim();
            if linea_recibida.is_empty() {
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
                    Self::responder(lector.get_mut(), &respuesta)?;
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
            Self::imprimir_consola(&format!(
                "[MOCK MAIL] {} | Destino {} | Evento {} | Asientos {:?} | Tickets {:?}",
                estado,
                solicitud.email_destino,
                solicitud.evento_id,
                solicitud.asientos,
                solicitud.tickets_ids
            ));

            // El log se escribe antes de responder: quien recibe la respuesta ya puede leerlo.
            Self::registrar_log(&config.ruta_log, &solicitud, estado, &archivo_log);

            let respuesta = if falla {
                RespuestaMailJson::fallido(MENSAJE_FALLA_SIMULADA)
            } else {
                RespuestaMailJson::exitoso()
            };
            Self::responder(lector.get_mut(), &respuesta)?;
        }

        Ok(())
    }

    /// Imprime una línea de consola coloreada si stdout es una terminal interactiva.
    fn imprimir_consola(linea: &str) {
        if !io::stdout().is_terminal() {
            println!("{linea}");
            return;
        }
        let color = if linea.contains("] ENVIADO ") {
            "\x1b[1;92m"
        } else if linea.contains("] ERROR ") {
            "\x1b[1;91m"
        } else {
            "\x1b[1;96m"
        };
        println!("{color}{linea}\x1b[0m");
    }

    /// Cuenta una solicitud más y dice si, según la configuración, tiene que fallar.
    fn debe_fallar(config: &ConfiguracionMockMail, recibidas: &AtomicU64) -> bool {
        let numero = recibidas.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        config.forzar_error || numero <= config.fallar_primeros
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

    /// Agrega al log una línea con el mail y su estado (`ENVIADO` o `ERROR`), reutilizando el `File`.
    fn registrar_log(
        ruta_log: &str,
        solicitud: &SolicitudMailJson,
        estado: &str,
        archivo_log: &Mutex<Option<File>>,
    ) {
        let linea = format!(
            "DESTINO: {} | EVENTO: {} | ASIENTOS: {:?} | TICKETS: {:?} | ESTADO: {}\n",
            solicitud.email_destino,
            solicitud.evento_id,
            solicitud.asientos,
            solicitud.tickets_ids,
            estado
        );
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
