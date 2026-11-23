//! Arranque del mock de mail real dentro del proceso de test, para pruebas de extremo a extremo.

use std::fs;
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::constantes::HOST_LOCAL_LOOPBACK;
use tp_besteffort::mocks::{ConfiguracionMockMail, ServidorMockMail};

/// Cuánto se espera, como máximo, a que el mock empiece a escuchar.
const ESPERA_MAXIMA_MS: u64 = 3_000;
/// Pausa entre intentos de conexión mientras el mock arranca.
const PAUSA_MS: u64 = 10;

/// Levanta el mock de mail en un hilo y espera hasta que acepte conexiones.
pub fn levantar_mock_mail(config: ConfiguracionMockMail) {
    let puerto = config.puerto;
    let servidor = ServidorMockMail::nuevo(config);
    thread::spawn(move || {
        let _ = servidor.iniciar();
    });
    let limite = Instant::now() + Duration::from_millis(ESPERA_MAXIMA_MS);
    while TcpStream::connect((HOST_LOCAL_LOOPBACK, puerto)).is_err() {
        assert!(Instant::now() < limite, "el mock no empezó a escuchar");
        thread::sleep(Duration::from_millis(PAUSA_MS));
    }
}

/// Ruta de un archivo propio del test en el directorio temporal, sin restos de corridas previas.
pub fn ruta_temporal(nombre: &str, extension: &str) -> String {
    let ruta = std::env::temp_dir().join(format!("tp_besteffort_sesion_{nombre}.{extension}"));
    let _ = fs::remove_file(&ruta);
    ruta.to_string_lossy().into_owned()
}

/// Espera hasta que el archivo `ruta` cumpla `condicion`; si no ocurre a tiempo, falla el test.
pub fn esperar_log(ruta: &str, descripcion: &str, condicion: impl Fn(&str) -> bool) -> String {
    let limite = Instant::now() + Duration::from_millis(ESPERA_MAXIMA_MS);
    loop {
        let contenido = fs::read_to_string(ruta).unwrap_or_default();
        if condicion(&contenido) {
            return contenido;
        }
        assert!(
            Instant::now() < limite,
            "no se cumplió a tiempo: {descripcion}. Log: {contenido}"
        );
        thread::sleep(Duration::from_millis(PAUSA_MS));
    }
}
