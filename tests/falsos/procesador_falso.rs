//! Procesador de pagos falso: un servidor TCP mínimo que atiende una sola conexión.

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Servidor que acepta una conexión, lee la línea de cobro y se comporta como el test indica.
pub struct ProcesadorFalso {
    direccion: String,
    hilo: JoinHandle<String>,
}

impl ProcesadorFalso {
    /// Arranca un servidor que, tras leer la solicitud, ejecuta `comportamiento`.
    ///
    /// El comportamiento recibe la conexión y la línea recibida.
    fn con(comportamiento: impl FnOnce(TcpStream, &str) + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("puerto libre");
        let direccion = listener.local_addr().expect("dirección local").to_string();
        let hilo = thread::spawn(move || {
            let (conexion, _) = listener.accept().expect("llega un cliente");
            let mut linea = String::new();
            BufReader::new(&conexion)
                .read_line(&mut linea)
                .expect("llega la solicitud");
            comportamiento(conexion, &linea);
            linea
        });
        Self { direccion, hilo }
    }

    /// Responde con la línea indicada.
    pub fn respondiendo(respuesta: String) -> Self {
        Self::con(move |mut conexion, _| {
            writeln!(conexion, "{respuesta}").expect("se envía la respuesta");
        })
    }

    /// Recibe la solicitud y no responde nada durante `espera`, con la conexión abierta.
    pub fn en_silencio(espera: Duration) -> Self {
        Self::con(move |_conexion, _| thread::sleep(espera))
    }

    /// Recibe la solicitud y cierra la conexión sin responder.
    pub fn que_corta() -> Self {
        Self::con(|conexion, _| drop(conexion))
    }

    /// Dirección (`host:puerto`) donde escucha.
    pub fn direccion(&self) -> &str {
        &self.direccion
    }

    /// Espera a que el servidor termine y devuelve la línea que recibió.
    pub fn solicitud_recibida(self) -> String {
        self.hilo.join().expect("el procesador falso no falló")
    }
}

/// Dirección donde no escucha nadie: se abre un puerto libre y se cierra enseguida.
pub fn direccion_sin_procesador() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("puerto libre");
    listener.local_addr().expect("dirección local").to_string()
}
