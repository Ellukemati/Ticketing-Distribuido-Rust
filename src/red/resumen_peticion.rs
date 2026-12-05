//! Resúmenes de una petición y de su respuesta, en una línea legible para la traza.

use crate::protocolo::{RespuestaServidor, SolicitudCliente};

/// Resumen de una solicitud, o `None` si no debe aparecer en la traza.
///
/// Las consultas de monitoreo (el estado del nodo y los analytics) no se muestran: las repiten
/// cada segundo las terminales y los scripts, y taparían las operaciones de los clientes, que
/// son las que interesa ver.
pub fn resumir_solicitud(solicitud: &SolicitudCliente) -> Option<String> {
    Some(match solicitud {
        SolicitudCliente::ConsultarEstado | SolicitudCliente::ConsultarAnalytics => return None,
        SolicitudCliente::ListarEventos => String::from("ListarEventos"),
        SolicitudCliente::SugerirAsientos(pedido) => format!(
            "SugerirAsientos evento={} cantidad={}",
            pedido.evento_id, pedido.cantidad
        ),
        SolicitudCliente::ReservarAsientos(pedido) => format!(
            "ReservarAsientos evento={} asientos={:?} cliente={}",
            pedido.evento_id, pedido.asientos, pedido.cliente_id
        ),
        SolicitudCliente::ValidarIngreso(pedido) => format!(
            "ValidarIngreso evento={} ticket={} molinete={}",
            pedido.evento_id, pedido.ticket_id, pedido.molinete_id
        ),
    })
}

/// Resumen de la respuesta del servidor.
pub fn resumir_respuesta(respuesta: &RespuestaServidor) -> String {
    match respuesta {
        RespuestaServidor::EstadoNodo(estado) => format!("estado (líder: {:?})", estado.lider_id),
        RespuestaServidor::EventosListados(lista) => format!("{} evento(s)", lista.eventos.len()),
        RespuestaServidor::Analytics(analytics) => {
            format!("analytics de {} evento(s)", analytics.eventos.len())
        }
        RespuestaServidor::AsientosSugeridos(sugerencia) => {
            format!("asientos {:?}", sugerencia.asientos_sugeridos)
        }
        RespuestaServidor::ResultadoReserva(reserva) if reserva.exito => format!(
            "COMPRA OK {} ({} ticket(s))",
            reserva.transaccion_id,
            reserva.tickets_ids.len()
        ),
        RespuestaServidor::ResultadoReserva(reserva) => {
            format!("COMPRA RECHAZADA: {}", reserva.mensaje_error)
        }
        RespuestaServidor::ResultadoIngreso(ingreso) if ingreso.permitido => {
            String::from("INGRESO PERMITIDO")
        }
        RespuestaServidor::ResultadoIngreso(ingreso) => {
            format!("INGRESO DENEGADO: {}", ingreso.motivo)
        }
        RespuestaServidor::NoSoyLider {
            lider_id: Some(id),
            direccion: Some(direccion),
            ..
        } => format!("NoSoyLider (líder #{id} en {direccion})"),
        RespuestaServidor::NoSoyLider { .. } => String::from("NoSoyLider (todavía no hay líder)"),
        RespuestaServidor::Error { mensaje } => format!("ERROR: {mensaje}"),
    }
}
