//! Binario ejecutable independiente para el servicio Mock de Pagos.

use std::env;
use tp_besteffort::mocks::{ConfiguracionMockPagos, ServidorMockPagos};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let config = ConfiguracionMockPagos::desde_argumentos(&args);
    let servidor = ServidorMockPagos::nuevo(config);
    servidor.iniciar()
}
