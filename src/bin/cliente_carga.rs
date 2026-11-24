//! Cliente de carga: dispara muchos clientes a la vez contra un nodo y verifica el resultado.
//!
//! # Ejemplos de uso
//! ```text
//! cargo run --release --bin cliente_carga -- --escenario misma-entrada --clientes 100
//! cargo run --release --bin cliente_carga -- --escenario ticket-repetido --clientes 50 --ticket EV1-S1-P1
//! cargo run --release --bin cliente_carga -- --escenario compras-distintas --clientes 150
//! cargo run --release --bin cliente_carga -- --escenario compras-aleatorias --clientes 40 --capacidad 10
//! ```
//!
//! Termina con código 0 si el sistema se comportó de forma consistente, 1 si no (por ejemplo,
//! si dos clientes lograron comprar el mismo asiento) y 2 si los argumentos son inválidos.

use std::env;
use std::process::ExitCode;
use std::time::Duration;
use tp_besteffort::constantes::{HOST_LOCAL_LOOPBACK, PUERTO_NODO_BACKEND_DEFAULT};
use tp_besteffort::red::{ClienteCarga, EscenarioCarga};

/// Texto de ayuda.
fn uso() -> String {
    String::from(
        "Uso: cliente_carga --escenario misma-entrada|ticket-repetido|compras-distintas|compras-aleatorias\n\
         \x20      [--direccion HOST:PUERTO] [--clientes N] [--evento ID]\n\
         \x20      [--asientos 1,2,3] [--ticket ID] [--asiento-inicial N]\n\
         \x20      [--capacidad N] [--semilla N] [--timeout-ms N] [--email DIR|aleatorio]\n\
         \x20 --escenario       qué hacen a la vez todos los clientes (obligatorio)\n\
         \x20 --direccion       nodo al que se conectan (por defecto 127.0.0.1:8080)\n\
         \x20 --clientes        clientes simultáneos (por defecto 50)\n\
         \x20 --asientos        asientos que pelean en misma-entrada (por defecto 1,2,3)\n\
         \x20 --ticket          ticket que presentan en ticket-repetido (por defecto EV1-S1-P1)\n\
         \x20 --asiento-inicial primer asiento de compras-distintas (por defecto 1)\n\
         \x20 --capacidad       asientos del evento en compras-aleatorias (por defecto 200)\n\
         \x20 --semilla         semilla del azar en compras-aleatorias (0 = reloj)\n\
         \x20 --email           correo de las compras; `aleatorio` usa uno distinto por cliente",
    )
}

/// Valor que sigue a la opción en la posición `indice`.
fn valor<'a>(args: &'a [String], indice: usize, nombre: &str) -> Result<&'a str, String> {
    args.get(indice + 1)
        .map(String::as_str)
        .ok_or_else(|| format!("Falta el valor luego de {nombre}"))
}

/// Interpreta un número de la línea de comandos.
fn numero<T: std::str::FromStr>(args: &[String], indice: usize, nombre: &str) -> Result<T, String> {
    valor(args, indice, nombre)?
        .parse()
        .map_err(|_| format!("El valor de {nombre} no es un número"))
}

/// Interpreta los argumentos y arma el cliente y el escenario.
fn desde_argumentos(args: &[String]) -> Result<(ClienteCarga, EscenarioCarga), String> {
    let mut cliente = ClienteCarga::nuevo(
        format!("{HOST_LOCAL_LOOPBACK}:{PUERTO_NODO_BACKEND_DEFAULT}"),
        50,
    );
    let mut escenario = None;
    let mut indice = 1;
    while indice < args.len() {
        match args[indice].as_str() {
            "--escenario" => {
                escenario = Some(EscenarioCarga::desde_texto(valor(
                    args,
                    indice,
                    "--escenario",
                )?)?)
            }
            "--direccion" => cliente.direccion = valor(args, indice, "--direccion")?.to_owned(),
            "--clientes" => cliente.clientes = numero(args, indice, "--clientes")?,
            "--evento" => cliente.evento_id = numero(args, indice, "--evento")?,
            "--ticket" => cliente.ticket_id = valor(args, indice, "--ticket")?.to_owned(),
            "--asiento-inicial" => {
                cliente.asiento_inicial = numero(args, indice, "--asiento-inicial")?
            }
            "--capacidad" => cliente.capacidad = numero(args, indice, "--capacidad")?,
            "--semilla" => cliente.semilla = numero(args, indice, "--semilla")?,
            "--timeout-ms" => {
                cliente.timeout = Duration::from_millis(numero(args, indice, "--timeout-ms")?)
            }
            "--email" => {
                let email = valor(args, indice, "--email")?;
                if email == "aleatorio" {
                    cliente.email_aleatorio = true;
                    cliente.email = None;
                } else {
                    cliente.email = Some(email.to_owned());
                    cliente.email_aleatorio = false;
                }
            }
            "--asientos" => {
                cliente.asientos = valor(args, indice, "--asientos")?
                    .split(',')
                    .map(|asiento| {
                        asiento
                            .trim()
                            .parse()
                            .map_err(|_| format!("Asiento inválido: {asiento}"))
                    })
                    .collect::<Result<_, _>>()?;
            }
            "--ayuda" | "-h" => return Err(uso()),
            otro => return Err(format!("Argumento desconocido: {otro}\n\n{}", uso())),
        }
        indice += 2;
    }
    let escenario = escenario.ok_or_else(|| format!("Falta --escenario\n\n{}", uso()))?;
    Ok((cliente, escenario))
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let (cliente, escenario) = match desde_argumentos(&args) {
        Ok(configuracion) => configuracion,
        Err(mensaje) => {
            eprintln!("{mensaje}");
            return ExitCode::from(2);
        }
    };
    match cliente.ejecutar(escenario) {
        Ok(resultado) => {
            print!("{}", resultado.formatear());
            if resultado.consistente() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(mensaje) => {
            eprintln!("{mensaje}");
            ExitCode::from(2)
        }
    }
}
