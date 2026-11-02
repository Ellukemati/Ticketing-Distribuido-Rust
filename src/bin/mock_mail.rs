//! Binario ejecutable independiente para el servicio Mock de Mails.

use std::env;
use tp_besteffort::mocks::{ConfiguracionMockMail, ServidorMockMail};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let config = ConfiguracionMockMail::desde_argumentos(&args);
    let servidor = ServidorMockMail::nuevo(config);
    servidor.iniciar()
}
