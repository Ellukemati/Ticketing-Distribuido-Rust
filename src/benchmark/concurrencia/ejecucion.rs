//! Ejecución de una corrida: preventa, carga con varios hilos, verificación e informe.
//!
//! Cada hilo repite un ciclo estacionario: sugerir, reservar asientos al azar, confirmar
//! (el 10 %) o liberar (el resto) y validar un ticket de la preventa. Como casi todo se
//! libera, los eventos no se agotan y la carga no cambia a lo largo de la corrida.

use super::azar::Azar;
use super::barreras::Barreras;
use super::configuracion_corrida::ConfiguracionCorrida;
use super::confirmacion::Confirmacion;
use super::consumo_ventana::ConsumoVentana;
use super::error_benchmark::ErrorBenchmark;
use super::informe_corrida::InformeCorrida;
use super::muestra_recursos::MuestraRecursos;
use super::plan_de_carga::PlanDeCarga;
use super::resultado_hilo::ResultadoHilo;
use super::servicio::Servicio;
use super::servicio_motor::ServicioMotor;
use super::servicio_referencia::ServicioReferencia;
use super::verificacion::{verificar, verificar_que_no_se_agoto};
use crate::constantes::{
    BENCH_AHORA, BENCH_BITS_CONTADOR_PEDIDO, BENCH_LLAMADAS_POR_CICLO,
    BENCH_MAX_ASIENTOS_POR_PEDIDO, BENCH_PORCENTAJE_CONFIRMAR,
};
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::ticket::Ticket;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread;
use std::time::Instant;

/// Mide `motor` con la carga de `config`.
///
/// El motor debe estar recién creado con los eventos de `PlanDeCarga::eventos`.
pub fn ejecutar_con_motor(
    config: &ConfiguracionCorrida,
    motor: &dyn MotorReserva,
) -> Result<InformeCorrida, ErrorBenchmark> {
    let plan = PlanDeCarga::nuevo(config)?;
    let mut servicios: Vec<ServicioMotor> = (0..config.hilos)
        .map(|_| ServicioMotor::nuevo(motor))
        .collect();
    correr(config, &plan, &mut servicios)
}

/// Mide la línea base: `EstadoEvento` en un solo hilo, sin sincronización.
pub fn ejecutar_referencia(
    config: &ConfiguracionCorrida,
) -> Result<InformeCorrida, ErrorBenchmark> {
    let plan = PlanDeCarga::nuevo(config)?;
    let mut servicios = [ServicioReferencia::nuevo(plan.eventos()?)];
    correr(config, &plan, &mut servicios)
}

/// Hace la preventa, lanza un hilo por servicio, verifica y arma el informe.
fn correr<S: Servicio + Send>(
    config: &ConfiguracionCorrida,
    plan: &PlanDeCarga,
    servicios: &mut [S],
) -> Result<InformeCorrida, ErrorBenchmark> {
    let preventa = match servicios.first_mut() {
        Some(servicio) => preventa(servicio, plan)?,
        None => return Err(ErrorBenchmark::Argumentos("no hay hilos".to_owned())),
    };

    let semilla = config.semilla;
    let presupuesto = config.llamadas.div_ceil(servicios.len());
    let barreras = Barreras::nuevo(servicios.len() + 1);
    let (resultados, duracion, consumo) = thread::scope(|s| {
        let manejadores: Vec<_> = servicios
            .iter_mut()
            .enumerate()
            .map(|(hilo, servicio)| {
                let (barreras, preventa) = (&barreras, preventa.as_slice());
                s.spawn(move || {
                    ejecutar_hilo(
                        servicio,
                        plan,
                        preventa,
                        hilo,
                        presupuesto,
                        semilla,
                        barreras,
                    )
                })
            })
            .collect();

        // La ventana medida va de que todos están listos a que el último termina. Las
        // muestras de recursos se toman con todos los hilos de carga todavía vivos.
        MuestraRecursos::reiniciar_pico_rss();
        let antes = MuestraRecursos::tomar();
        barreras.inicio.wait();
        let inicio = Instant::now();
        barreras.fin.wait();
        let duracion = inicio.elapsed();
        let despues = MuestraRecursos::tomar();
        let consumo = ConsumoVentana::entre(
            antes.as_ref(),
            despues.as_ref(),
            MuestraRecursos::pico_rss_kb(),
        );
        barreras.salida.wait();

        let mut resultados = Vec::with_capacity(manejadores.len());
        for manejador in manejadores {
            match manejador.join() {
                Ok(Some(resultado)) => resultados.push(resultado),
                _ => {
                    return Err(ErrorBenchmark::CorridaInvalida(
                        "un hilo de carga entró en pánico".to_owned(),
                    ))
                }
            }
        }
        Ok::<_, ErrorBenchmark>((resultados, duracion, consumo))
    })?;

    verificar_que_no_se_agoto(&resultados)?;
    if let Some(servicio) = servicios.first_mut() {
        verificar(servicio, plan, &preventa, &resultados)?;
    }
    Ok(InformeCorrida::construir(
        config,
        duracion,
        &resultados,
        preventa.len(),
        &consumo,
    ))
}

/// Vende de antemano `plan.preventa_por_evento` tickets por evento, desde el último asiento.
///
/// Van al final de la grilla para que `sugerir`, que busca desde el primer asiento, no
/// tenga que recorrerlos en cada llamada.
fn preventa<S: Servicio>(
    servicio: &mut S,
    plan: &PlanDeCarga,
) -> Result<Vec<Ticket>, ErrorBenchmark> {
    let capacidad = plan.capacidad();
    let mut tickets = Vec::new();
    let mut pedido = 0;
    for &evento in &plan.eventos {
        for desplazamiento in 0..plan.preventa_por_evento {
            let asiento = capacidad.saturating_sub(desplazamiento as u32);
            pedido += 1;
            servicio.reservar(evento, &[asiento], pedido, BENCH_AHORA)?;
            tickets.extend(servicio.confirmar(evento, pedido)?);
        }
    }
    Ok(tickets)
}

/// Un hilo de carga: espera el inicio, carga, y espera la salida sin terminar antes de tiempo.
///
/// Devuelve `None` si la carga entró en pánico. Se atrapa el pánico para que el hilo igual
/// llegue a las barreras: si no, el principal se quedaría esperándolo para siempre.
fn ejecutar_hilo<S: Servicio>(
    servicio: &mut S,
    plan: &PlanDeCarga,
    preventa: &[Ticket],
    hilo: usize,
    presupuesto: usize,
    semilla: u64,
    barreras: &Barreras,
) -> Option<ResultadoHilo> {
    barreras.inicio.wait();
    let resultado = catch_unwind(AssertUnwindSafe(|| {
        cargar(servicio, plan, preventa, hilo, presupuesto, semilla)
    }));
    barreras.fin.wait();
    barreras.salida.wait();
    resultado.ok()
}

/// Cuerpo de la carga: repite el ciclo hasta completar el presupuesto de llamadas del hilo.
fn cargar<S: Servicio>(
    servicio: &mut S,
    plan: &PlanDeCarga,
    preventa: &[Ticket],
    hilo: usize,
    presupuesto: usize,
    semilla: u64,
) -> ResultadoHilo {
    let mut azar = Azar::nuevo(semilla ^ (hilo as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut registro = ResultadoHilo::con_capacidad(presupuesto + BENCH_LLAMADAS_POR_CICLO);
    let capacidad = plan.capacidad();
    let mut contador = 0u64;

    while registro.latencias_ns.len() < presupuesto {
        let evento = plan.evento_al_azar(&mut azar);

        // 1. Navegar: pedir una sugerencia (no se usa, solo se mide).
        let cantidad = 1 + azar.menor_que(BENCH_MAX_ASIENTOS_POR_PEDIDO) as usize;
        registro.sugerencias += 1;
        match registro.cronometrar(|| servicio.sugerir(evento, cantidad, BENCH_AHORA)) {
            Ok(_) => {}
            Err(ErrorReserva::SinDisponibilidad(_)) => registro.sin_disponibilidad += 1,
            Err(error) => registro.error_inesperado("sugerir", &error),
        }

        // 2. Reservar un bloque de asientos al azar, con un pedido único.
        let k = 1 + azar.menor_que(BENCH_MAX_ASIENTOS_POR_PEDIDO) as u32;
        let primero = 1 + azar.menor_que(u64::from(capacidad.saturating_sub(k) + 1)) as u32;
        let asientos: Vec<u32> = (primero..primero + k).collect();
        contador += 1;
        let pedido = ((hilo as u64 + 1) << BENCH_BITS_CONTADOR_PEDIDO) | contador;
        match registro.cronometrar(|| servicio.reservar(evento, &asientos, pedido, BENCH_AHORA)) {
            Ok(_) => {
                registro.reservas_ok += 1;
                // 3. Pagar (confirmar) o abandonar (liberar).
                if azar.menor_que(100) < BENCH_PORCENTAJE_CONFIRMAR {
                    match registro.cronometrar(|| servicio.confirmar(evento, pedido)) {
                        Ok(tickets) => registro.confirmaciones.push(Confirmacion {
                            evento,
                            pedido,
                            asientos,
                            tickets,
                        }),
                        Err(error) => registro.error_inesperado("confirmar", &error),
                    }
                } else {
                    match registro.cronometrar(|| servicio.liberar(evento, pedido)) {
                        Ok(()) => registro.liberaciones += 1,
                        Err(error) => registro.error_inesperado("liberar", &error),
                    }
                }
            }
            Err(ErrorReserva::AsientoNoDisponible(_)) => registro.conflictos += 1,
            Err(error) => registro.error_inesperado("reservar", &error),
        }

        // 4. Molinete: validar el ticket de la preventa elegido al azar.
        let indice = azar.menor_que(preventa.len() as u64) as usize;
        if let Some(ticket) = preventa.get(indice) {
            let resultado =
                registro.cronometrar(|| servicio.validar(ticket.evento_id, &ticket.ticket_id));
            match resultado {
                Ok(true) => registro.ingresos.push(ticket.ticket_id.clone()),
                Ok(false) => {}
                Err(error) => registro.error_inesperado("validar", &error),
            }
        }
    }
    registro
}
