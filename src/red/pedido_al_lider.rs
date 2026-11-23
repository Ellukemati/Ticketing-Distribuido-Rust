//! Envío de una solicitud al líder del cluster, siguiendo las redirecciones.

use crate::compra::conexion_lineas::{abrir, enviar_json, leer_json};
use crate::protocolo::{RespuestaServidor, SolicitudCliente};
use std::time::Duration;

/// Nombre con el que se nombra al nodo en los mensajes de error.
const SERVICIO: &str = "nodo backend";

/// Cantidad máxima de redirecciones que se siguen en un mismo pedido.
///
/// Un nodo réplica contesta con la dirección del líder; si el líder también redirigiera
/// (por ejemplo, en medio de una elección), no se insiste para siempre.
pub const MAX_REDIRECCIONES: usize = 3;

/// Manda `solicitud` al nodo en `direccion` y, si ese nodo no es el líder, la repite contra el
/// líder que indica. Devuelve la respuesta y la dirección del nodo que la dio.
///
/// Abre una conexión nueva por cada intento. Falla, con un mensaje, si no se puede conectar,
/// si el nodo no responde a tiempo, si todavía no hay líder elegido (el nodo contesta
/// `NoSoyLider` sin dirección) o si hay demasiadas redirecciones seguidas.
pub fn pedir_al_lider(
    direccion: &str,
    timeout: Duration,
    solicitud: &SolicitudCliente,
) -> Result<(RespuestaServidor, String), String> {
    let mut destino = direccion.to_owned();
    for _ in 0..=MAX_REDIRECCIONES {
        let mut conexion = abrir(&destino, timeout, SERVICIO)?;
        enviar_json(&mut conexion, solicitud, SERVICIO)?;
        match leer_json::<RespuestaServidor>(&conexion, SERVICIO)? {
            RespuestaServidor::NoSoyLider {
                direccion: Some(lider),
                ..
            } => destino = lider,
            RespuestaServidor::NoSoyLider {
                direccion: None, ..
            } => {
                return Err(format!(
                    "El nodo {destino} todavía no conoce al líder del cluster (elección en curso)"
                ))
            }
            respuesta => return Ok((respuesta, destino)),
        }
    }
    Err(format!(
        "Demasiadas redirecciones al consultar el cluster (última dirección: {destino})"
    ))
}
