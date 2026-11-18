//! Verificación de las invariantes de consistencia al terminar una corrida.
//!
//! Una corrida solo vale si el motor no vendió un asiento dos veces, si los tickets
//! entregados coinciden con las confirmaciones exitosas y si nadie entró dos veces con el
//! mismo ticket. Estas comprobaciones no se miden: corren después de la ventana de tiempo.

use super::error_benchmark::ErrorBenchmark;
use super::plan_de_carga::PlanDeCarga;
use super::resultado_hilo::ResultadoHilo;
use super::servicio::Servicio;
use crate::constantes::{
    BENCH_AHORA, BENCH_MAX_AGOTAMIENTO_PORCENTAJE, BENCH_MAX_FALLAS_DETALLADAS,
};
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::ticket::Ticket;
use std::collections::{HashMap, HashSet};

/// Bit alto que distingue a los pedidos de sondeo de los de la carga y la preventa.
const BIT_SONDEO: u64 = 1 << 62;

/// Verifica la corrida y falla con el detalle de lo que se rompió.
///
/// Se comprueba, en este orden:
///
/// 1. Ninguna llamada falló por un motivo que no sea un rechazo de negocio esperable.
/// 2. Cada confirmación devolvió exactamente un ticket por asiento que el pedido reservó, y
///    ningún pedido se confirmó dos veces.
/// 3. La cantidad de tickets entregados es la preventa más los asientos de las confirmaciones.
/// 4. Ningún asiento ni ningún ticket está repetido en lo entregado.
/// 5. Ningún ticket entró dos veces, y todos los que entraron fueron de la preventa.
/// 6. El propio motor coincide: al intentar reservar de nuevo cada asiento del evento, los
///    rechazados por "no disponible" son exactamente los tickets entregados de ese evento.
///
/// Con el paso 6 la reserva de cada asiento libre queda hecha: la verificación deja el
/// motor modificado, así que va después de la medición.
pub fn verificar<S: Servicio>(
    servicio: &mut S,
    plan: &PlanDeCarga,
    preventa: &[Ticket],
    resultados: &[ResultadoHilo],
) -> Result<(), ErrorBenchmark> {
    let mut fallas = Vec::new();

    for resultado in resultados.iter().filter(|r| r.errores_inesperados > 0) {
        anotar(
            &mut fallas,
            format!(
                "{} llamadas fallaron sin ser un rechazo de negocio (la primera: {})",
                resultado.errores_inesperados,
                resultado.primer_error.as_deref().unwrap_or("?")
            ),
        );
    }

    let mut entregados: Vec<&Ticket> = preventa.iter().collect();
    let mut asientos_confirmados = 0;
    let mut pedidos = HashSet::new();
    for confirmacion in resultados.iter().flat_map(|r| r.confirmaciones.iter()) {
        let mut reservados = confirmacion.asientos.clone();
        reservados.sort_unstable();
        let mut recibidos: Vec<u32> = confirmacion.tickets.iter().map(|t| t.asiento_id).collect();
        recibidos.sort_unstable();
        let propios = confirmacion
            .tickets
            .iter()
            .all(|t| t.pedido_id == confirmacion.pedido && t.evento_id == confirmacion.evento);
        if reservados != recibidos || !propios {
            anotar(
                &mut fallas,
                format!(
                    "el pedido {} del evento {} reservó {:?} y recibió {:?}",
                    confirmacion.pedido, confirmacion.evento, reservados, recibidos
                ),
            );
        }
        if !pedidos.insert((confirmacion.evento, confirmacion.pedido)) {
            anotar(
                &mut fallas,
                format!(
                    "el pedido {} del evento {} se confirmó dos veces",
                    confirmacion.pedido, confirmacion.evento
                ),
            );
        }
        asientos_confirmados += confirmacion.asientos.len();
        entregados.extend(confirmacion.tickets.iter());
    }

    let esperados = preventa.len() + asientos_confirmados;
    if entregados.len() != esperados {
        anotar(
            &mut fallas,
            format!(
                "se entregaron {} tickets pero la preventa y las confirmaciones suman {esperados}",
                entregados.len()
            ),
        );
    }

    let mut asientos = HashSet::new();
    let mut ids = HashSet::new();
    for ticket in &entregados {
        if !asientos.insert((ticket.evento_id, ticket.asiento_id)) {
            anotar(
                &mut fallas,
                format!(
                    "el asiento {} del evento {} se vendió dos veces",
                    ticket.asiento_id, ticket.evento_id
                ),
            );
        }
        if !ids.insert(ticket.ticket_id.as_str()) {
            anotar(
                &mut fallas,
                format!("el ticket {} se emitió dos veces", ticket.ticket_id),
            );
        }
    }

    let de_preventa: HashSet<&str> = preventa.iter().map(|t| t.ticket_id.as_str()).collect();
    let mut ingresos: HashMap<&str, usize> = HashMap::new();
    for ticket_id in resultados.iter().flat_map(|r| r.ingresos.iter()) {
        *ingresos.entry(ticket_id.as_str()).or_insert(0) += 1;
    }
    for (ticket_id, veces) in &ingresos {
        if *veces > 1 {
            anotar(
                &mut fallas,
                format!("el ticket {ticket_id} entró {veces} veces"),
            );
        }
        if !de_preventa.contains(ticket_id) {
            anotar(
                &mut fallas,
                format!("entró el ticket {ticket_id}, que no es de la preventa"),
            );
        }
    }

    sondear(servicio, plan, &entregados, &mut fallas);

    if fallas.is_empty() {
        Ok(())
    } else {
        Err(ErrorBenchmark::InvariantesRotos(fallas.join("; ")))
    }
}

/// Falla si el evento se agotó: una corrida que termina en `SinDisponibilidad` mide otra cosa.
pub fn verificar_que_no_se_agoto(resultados: &[ResultadoHilo]) -> Result<(), ErrorBenchmark> {
    let sugerencias: usize = resultados.iter().map(|r| r.sugerencias).sum();
    let agotadas: usize = resultados.iter().map(|r| r.sin_disponibilidad).sum();
    if agotadas * 100 > sugerencias * BENCH_MAX_AGOTAMIENTO_PORCENTAJE {
        return Err(ErrorBenchmark::CorridaInvalida(format!(
            "{agotadas} de {sugerencias} sugerencias fallaron por falta de disponibilidad: \
             el evento se agotó y la corrida no mide la carga prevista"
        )));
    }
    Ok(())
}

/// Paso 6: compara el estado del propio motor con los tickets entregados.
fn sondear<S: Servicio>(
    servicio: &mut S,
    plan: &PlanDeCarga,
    entregados: &[&Ticket],
    fallas: &mut Vec<String>,
) {
    let mut por_evento: HashMap<u32, usize> = HashMap::new();
    for ticket in entregados {
        *por_evento.entry(ticket.evento_id).or_insert(0) += 1;
    }

    for &evento in &plan.eventos {
        let mut ocupados = 0;
        for asiento in 1..=plan.capacidad() {
            let pedido = BIT_SONDEO | (u64::from(evento) << 32) | u64::from(asiento);
            match servicio.reservar(evento, &[asiento], pedido, BENCH_AHORA) {
                Err(ErrorReserva::AsientoNoDisponible(_)) => ocupados += 1,
                Ok(_) => {}
                Err(error) => {
                    anotar(
                        fallas,
                        format!(
                            "el sondeo del asiento {asiento} del evento {evento} falló: {error}"
                        ),
                    );
                    break;
                }
            }
        }
        let entregados_del_evento = por_evento.get(&evento).copied().unwrap_or(0);
        if ocupados != entregados_del_evento {
            anotar(
                fallas,
                format!(
                    "el motor tiene {ocupados} asientos ocupados en el evento {evento}, \
                     pero se entregaron {entregados_del_evento} tickets"
                ),
            );
        }
    }
}

/// Agrega una falla al informe, hasta el máximo que se detalla.
fn anotar(fallas: &mut Vec<String>, mensaje: String) {
    match fallas.len().cmp(&BENCH_MAX_FALLAS_DETALLADAS) {
        std::cmp::Ordering::Less => fallas.push(mensaje),
        std::cmp::Ordering::Equal => fallas.push("(hay más fallas, no se detallan)".to_owned()),
        std::cmp::Ordering::Greater => {}
    }
}
