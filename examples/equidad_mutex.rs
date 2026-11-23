//! Demostración de que el `Mutex` de la biblioteca estándar no es equitativo.
//!
//! Varios hilos toman un mismo `Mutex` en bucle durante un segundo, reteniéndolo cada uno el
//! tiempo que se indica, y se cuenta cuántas veces logró entrar cada hilo. Reproduce el
//! comportamiento de `MotorMutex` cuando unos lectores consultan sin pausa un evento grande:
//! el lector vuelve a tomar el lock antes de que despierte el hilo que esperaba, y los
//! vendedores casi no avanzan. Ver `docs/experimentos/03_analytics/reporte.md`.
//!
//! Uso: `cargo run --release --example equidad_mutex`. Los números cambian de una ejecución a
//! otra, pero no el patrón.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Cuánto dura cada corrida de la demostración.
const DURACION: Duration = Duration::from_secs(1);

/// Ocupa la CPU `nanosegundos`, para simular el trabajo que se hace con el lock tomado.
fn trabajar(nanosegundos: u128) {
    let inicio = Instant::now();
    while inicio.elapsed().as_nanos() < nanosegundos {}
}

/// Lanza un hilo por cada elemento de `retencion_ns` y devuelve cuántas veces entró cada uno.
///
/// Cada hilo repite: tomar el lock, trabajar el tiempo indicado y soltarlo.
fn correr(retencion_ns: &[u128]) -> Vec<u64> {
    let lock = Arc::new(Mutex::new(0u64));
    let parar = Arc::new(AtomicBool::new(false));
    let hilos: Vec<_> = retencion_ns
        .iter()
        .map(|&nanosegundos| {
            let (lock, parar) = (Arc::clone(&lock), Arc::clone(&parar));
            thread::spawn(move || {
                let mut entradas = 0u64;
                while !parar.load(Ordering::Relaxed) {
                    if let Ok(mut contador) = lock.lock() {
                        trabajar(nanosegundos);
                        *contador += 1;
                    }
                    entradas += 1;
                }
                entradas
            })
        })
        .collect();

    thread::sleep(DURACION);
    parar.store(true, Ordering::Relaxed);
    hilos
        .into_iter()
        .map(|hilo| hilo.join().unwrap_or(0))
        .collect()
}

fn main() {
    println!("A) 4 hilos iguales que retienen el lock 29 µs (4 lectores de 50.000 asientos).");
    let iguales = correr(&[29_000; 4]);
    println!("   Veces que entró cada hilo: {iguales:?}");
    println!("   Entre hilos idénticos, el reparto no es parejo.\n");

    println!("B) 1 lector que retiene 29 µs y 4 vendedores que retienen 0,3 µs.");
    let grande = correr(&[29_000, 300, 300, 300, 300]);
    println!(
        "   Lector: {} veces | vendedores: {:?}",
        grande[0],
        &grande[1..]
    );
    println!("   El lector acapara el lock y los vendedores casi no avanzan.\n");

    println!("C) 1 lector que retiene 0,15 µs (evento de 200 asientos) y 4 vendedores.");
    let chico = correr(&[150, 300, 300, 300, 300]);
    println!(
        "   Lector: {} veces | vendedores: {:?}",
        chico[0],
        &chico[1..]
    );
    println!("   Con retenciones cortas los vendedores sí se cuelan: no hay inanición.");
}
