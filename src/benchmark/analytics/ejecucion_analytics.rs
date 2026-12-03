//! Ejecución de una corrida del benchmark de analytics.
//!
//! Unos hilos venden (reservan y liberan, sin confirmar, para que el evento no se agote) y
//! otros consultan la cartelera del mismo evento, todos a la vez durante una ventana de
//! tiempo fija. Al terminar se comprueba que no se perdió ni se duplicó ningún asiento.

use super::configuracion_analytics::ConfiguracionAnalytics;
use super::registro_hilo::RegistroHilo;
use super::resultado_analytics::ResultadoAnalytics;
use crate::benchmark::concurrencia::{
    Azar, Barreras, ConsumoVentana, ErrorBenchmark, MuestraRecursos, Variante,
};
use crate::concurrencia::{CacheAnalytics, EstadoEvento, MotorDesacoplado, MotorMpsc, MotorMutex};
use crate::constantes::{
    ANALYTICS_ASIENTOS_POR_FILA, ANALYTICS_EVENTO_ID, BENCH_AHORA, BENCH_BITS_CONTADOR_PEDIDO,
    BENCH_MAX_ASIENTOS_POR_PEDIDO, TTL_RESERVA_MS_DEFAULT,
};
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::evento::Evento;
use crate::dominio::motor_reserva::MotorReserva;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// Mide la configuración, después de calentar con otro motor descartable.
///
/// El calentamiento usa un motor aparte para que el que se mide arranque sin historia.
pub fn medir(config: &ConfiguracionAnalytics) -> Result<ResultadoAnalytics, ErrorBenchmark> {
    let calentamiento = config.para_calentamiento();
    correr_con_motor(&calentamiento)?;
    correr_con_motor(config)
}

/// Crea el motor (y su caché opcional), corre la ventana y verifica contra el motor subyacente.
fn correr_con_motor(config: &ConfiguracionAnalytics) -> Result<ResultadoAnalytics, ErrorBenchmark> {
    let motor_base = crear_motor(config)?;
    if config.cache_ms > 0 {
        let cache = CacheAnalytics::nuevo(
            Arc::clone(&motor_base),
            Duration::from_millis(config.cache_ms),
            BENCH_AHORA,
        );
        ejecutar_con_verificador(config, &cache, motor_base.as_ref())
    } else {
        ejecutar_con_verificador(config, motor_base.as_ref(), motor_base.as_ref())
    }
}

/// Crea el motor de la variante con su único evento y las ventas confirmadas precargadas.
fn crear_motor(config: &ConfiguracionAnalytics) -> Result<Arc<dyn MotorReserva>, ErrorBenchmark> {
    let evento = Evento::nuevo(
        ANALYTICS_EVENTO_ID,
        "Benchmark de analytics",
        config.filas(),
        ANALYTICS_ASIENTOS_POR_FILA,
    )?;
    let mut estado = EstadoEvento::nuevo(evento);
    for asiento in 1..=config.vendidas_previas {
        let pedido = u64::from(asiento);
        estado.reservar(pedido, &[asiento], BENCH_AHORA, TTL_RESERVA_MS_DEFAULT)?;
        estado.confirmar(pedido)?;
    }
    match config.variante {
        Variante::Mutex => Ok(Arc::new(MotorMutex::desde_estados(vec![estado]))),
        Variante::Mpsc => Ok(Arc::new(MotorMpsc::desde_estados(vec![estado]))),
        Variante::Desacoplado => Ok(Arc::new(MotorDesacoplado::desde_estados(vec![estado]))),
        Variante::Referencia => Err(ErrorBenchmark::Argumentos(
            "la referencia no se puede medir con lectores".to_owned(),
        )),
    }
}

/// Corre la carga durante la ventana y devuelve las métricas, o falla si algo no cierra.
pub fn ejecutar(
    config: &ConfiguracionAnalytics,
    motor: &dyn MotorReserva,
) -> Result<ResultadoAnalytics, ErrorBenchmark> {
    ejecutar_con_verificador(config, motor, motor)
}

/// Ejecuta la ventana sobre `motor_carga` y comprueba el estado final sobre `motor_verificacion`.
///
/// Separar ambos permite medir [`CacheAnalytics`] durante la ventana sin que la verificación final
/// lea una foto cacheada anterior a la liberación de las últimas reservas.
fn ejecutar_con_verificador(
    config: &ConfiguracionAnalytics,
    motor_carga: &dyn MotorReserva,
    motor_verificacion: &dyn MotorReserva,
) -> Result<ResultadoAnalytics, ErrorBenchmark> {
    let capacidad = config.capacidad();
    let barreras = Barreras::nuevo(config.hilos + config.lectores + 1);
    let detener = AtomicBool::new(false);

    let (vendedores, lectores, duracion, consumo) = thread::scope(|s| {
        let vendedores: Vec<_> = (0..config.hilos)
            .map(|hilo| {
                let (barreras, detener) = (&barreras, &detener);
                s.spawn(move || {
                    en_la_ventana(barreras, || {
                        vender(motor_carga, config, hilo, capacidad, detener)
                    })
                })
            })
            .collect();
        let lectores: Vec<_> = (0..config.lectores)
            .map(|_| {
                let (barreras, detener) = (&barreras, &detener);
                s.spawn(move || en_la_ventana(barreras, || consultar(motor_carga, config, detener)))
            })
            .collect();

        // La ventana va de que todos están listos a que todos terminaron su operación en
        // curso. Las muestras de recursos se toman con todos los hilos todavía vivos.
        MuestraRecursos::reiniciar_pico_rss();
        let antes = MuestraRecursos::tomar();
        barreras.inicio.wait();
        let inicio = Instant::now();
        thread::sleep(Duration::from_millis(config.duracion_ms));
        detener.store(true, Ordering::SeqCst);
        barreras.fin.wait();
        let duracion = inicio.elapsed();
        let despues = MuestraRecursos::tomar();
        let consumo = ConsumoVentana::entre(
            antes.as_ref(),
            despues.as_ref(),
            MuestraRecursos::pico_rss_kb(),
        );
        barreras.salida.wait();

        let recoger = |manejadores: Vec<thread::ScopedJoinHandle<'_, Option<RegistroHilo>>>| {
            let mut registros = Vec::with_capacity(manejadores.len());
            for manejador in manejadores {
                match manejador.join() {
                    Ok(Some(registro)) => registros.push(registro),
                    _ => {
                        return Err(ErrorBenchmark::CorridaInvalida(
                            "un hilo de la corrida entró en pánico".to_owned(),
                        ))
                    }
                }
            }
            Ok(registros)
        };
        Ok::<_, ErrorBenchmark>((recoger(vendedores)?, recoger(lectores)?, duracion, consumo))
    })?;

    verificar(motor_verificacion, config, &vendedores, &lectores)?;
    Ok(ResultadoAnalytics::construir(
        config,
        duracion,
        &vendedores,
        &lectores,
        &consumo,
    ))
}

/// Espera el inicio, corre la carga y espera la salida sin terminar antes de tiempo.
///
/// Devuelve `None` si la carga entró en pánico. Se atrapa para que el hilo igual llegue a las
/// barreras: si no, el principal se quedaría esperándolo para siempre.
fn en_la_ventana(
    barreras: &Barreras,
    carga: impl FnOnce() -> RegistroHilo,
) -> Option<RegistroHilo> {
    barreras.inicio.wait();
    let registro = catch_unwind(AssertUnwindSafe(carga));
    barreras.fin.wait();
    barreras.salida.wait();
    registro.ok()
}

/// Vendedor: reserva un bloque de asientos libres al azar y lo libera, hasta que se pide detener.
///
/// Opera sobre los asientos posteriores a `vendidas_previas` para que el nivel de conflictos sea
/// comparable con y sin ventas precargadas. Termina siempre el ciclo en curso, así que al final
/// no queda ninguna reserva sin liberar.
fn vender(
    motor: &dyn MotorReserva,
    config: &ConfiguracionAnalytics,
    hilo: usize,
    capacidad: u32,
    detener: &AtomicBool,
) -> RegistroHilo {
    let mut azar =
        Azar::nuevo(config.semilla ^ (hilo as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut registro = RegistroHilo::default();
    let mut contador = 0u64;
    let disponibles = capacidad.saturating_sub(config.vendidas_previas);

    while !detener.load(Ordering::Relaxed) {
        let k = 1 + azar.menor_que(BENCH_MAX_ASIENTOS_POR_PEDIDO) as u32;
        let offset = azar.menor_que(u64::from(disponibles.saturating_sub(k) + 1)) as u32;
        let primero = config.vendidas_previas + 1 + offset;
        let asientos: Vec<u32> = (primero..primero + k).collect();
        contador += 1;
        let pedido = ((hilo as u64 + 1) << BENCH_BITS_CONTADOR_PEDIDO) | contador;

        let reserva = registro.cronometrar(|| {
            motor.reservar_asientos(ANALYTICS_EVENTO_ID, &asientos, pedido, BENCH_AHORA)
        });
        match reserva {
            Ok(_) => {
                let liberada =
                    registro.cronometrar(|| motor.liberar_reserva(ANALYTICS_EVENTO_ID, pedido));
                if let Err(error) = liberada {
                    registro.anotar_error(format!("liberar: {error}"));
                }
            }
            Err(ErrorReserva::AsientoNoDisponible(_)) => registro.conflictos += 1,
            Err(error) => registro.anotar_error(format!("reservar: {error}")),
        }
    }
    registro
}

/// Lector: pide la cartelera del evento, con la pausa configurada, hasta que se pide detener.
///
/// Cada respuesta se revisa: en una foto consistente, libres, reservados y vendidos suman el
/// total de asientos aunque haya ventas en curso.
fn consultar(
    motor: &dyn MotorReserva,
    config: &ConfiguracionAnalytics,
    detener: &AtomicBool,
) -> RegistroHilo {
    let mut registro = RegistroHilo::default();
    while !detener.load(Ordering::Relaxed) {
        match registro.cronometrar(|| motor.listar_eventos(BENCH_AHORA)) {
            Ok(resumenes) => {
                for resumen in resumenes {
                    if resumen.libres + resumen.reservados + resumen.vendidos != resumen.total {
                        registro.anotar_error(format!("resumen inconsistente: {resumen:?}"));
                    }
                }
            }
            Err(error) => registro.anotar_error(format!("listar: {error}")),
        }
        if config.pausa_lector_us > 0 {
            thread::sleep(Duration::from_micros(config.pausa_lector_us));
        }
    }
    registro
}

/// Comprueba que no hubo fallas y que no quedó ningún asiento retenido.
///
/// No exige que se haya vendido algo: con lectores que no paran las ventas pueden quedar casi
/// en cero, y eso es justamente lo que se mide.
fn verificar(
    motor: &dyn MotorReserva,
    config: &ConfiguracionAnalytics,
    vendedores: &[RegistroHilo],
    lectores: &[RegistroHilo],
) -> Result<(), ErrorBenchmark> {
    if let Some(detalle) = vendedores
        .iter()
        .chain(lectores)
        .find_map(|r| r.primer_error.clone())
    {
        return Err(ErrorBenchmark::InvariantesRotos(detalle));
    }
    let vendidos_esperados = config.vendidas_previas as usize;
    for resumen in motor.listar_eventos(BENCH_AHORA)? {
        // Todo lo que se reservó durante la ventana se liberó: solo quedan las ventas previas.
        let libres_esperados = resumen.total.saturating_sub(vendidos_esperados);
        if resumen.libres != libres_esperados
            || resumen.reservados != 0
            || resumen.vendidos != vendidos_esperados
        {
            return Err(ErrorBenchmark::InvariantesRotos(format!(
                "el evento no volvió al estado inicial al terminar: {resumen:?}"
            )));
        }
    }
    Ok(())
}
