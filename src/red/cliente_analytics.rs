//! Cliente de consola de la API de analytics del nodo backend.

use crate::compra::conexion_lineas::{abrir, enviar_json, leer_json};
use crate::protocolo::{AnalyticsResponseJson, RespuestaServidor, SolicitudCliente};
use std::time::Duration;

/// Nombre con el que se nombra al nodo en los mensajes de error.
const SERVICIO: &str = "nodo backend";

/// Cantidad máxima de redirecciones que se siguen en una misma consulta.
///
/// Un nodo réplica contesta con la dirección del líder; si el líder también redirigiera
/// (por ejemplo, en medio de una elección), no se insiste para siempre.
const MAX_REDIRECCIONES: usize = 3;

/// Consulta las métricas en vivo de ventas e ingresos que expone un nodo backend.
///
/// Cada consulta abre su propia conexión: es una operación por línea de comandos que se repite
/// cada tanto, y así un nodo que se reinicia entre dos consultas no deja una conexión rota.
/// Si el nodo consultado es una réplica, la consulta sigue la redirección al líder y se queda
/// con su dirección para las consultas siguientes. Si todavía no hay líder elegido, falla y la
/// terminal reintenta en la próxima consulta.
pub struct ClienteAnalytics {
    direccion: String,
    timeout: Duration,
}

impl ClienteAnalytics {
    /// Crea un cliente que consulta al nodo en `direccion` (`host:puerto`).
    ///
    /// El `timeout` se aplica a cada paso: conectar, enviar y esperar la respuesta.
    pub fn nuevo(direccion: impl Into<String>, timeout: Duration) -> Self {
        Self {
            direccion: direccion.into(),
            timeout,
        }
    }

    /// Dirección del nodo al que se consulta ahora (cambia si hubo una redirección).
    pub fn direccion(&self) -> &str {
        &self.direccion
    }

    /// Pide las métricas actuales.
    ///
    /// Falla, con un mensaje, si no se puede conectar, si el nodo no responde a tiempo o si
    /// contesta un error. Si el nodo redirige al líder, lo consulta a él.
    pub fn consultar(&mut self) -> Result<AnalyticsResponseJson, String> {
        for _ in 0..=MAX_REDIRECCIONES {
            let mut conexion = abrir(&self.direccion, self.timeout, SERVICIO)?;
            enviar_json(
                &mut conexion,
                &SolicitudCliente::ConsultarAnalytics,
                SERVICIO,
            )?;
            match leer_json::<RespuestaServidor>(&conexion, SERVICIO)? {
                RespuestaServidor::Analytics(analytics) => return Ok(analytics),
                RespuestaServidor::NoSoyLider {
                    direccion: Some(direccion),
                    ..
                } => self.direccion = direccion,
                RespuestaServidor::NoSoyLider {
                    direccion: None, ..
                } => {
                    return Err(format!(
                        "El nodo {} todavía no conoce al líder del cluster (elección en curso)",
                        self.direccion
                    ))
                }
                RespuestaServidor::Error { mensaje } => {
                    return Err(format!("El nodo respondió un error: {mensaje}"))
                }
                otra => return Err(format!("Respuesta inesperada del nodo: {otra:?}")),
            }
        }
        Err(format!(
            "Demasiadas redirecciones al consultar los analytics (última dirección: {})",
            self.direccion
        ))
    }

    /// Arma el texto para mostrar en consola las métricas recibidas.
    pub fn formatear(analytics: &AnalyticsResponseJson) -> String {
        let mut texto = String::new();
        for evento in &analytics.eventos {
            texto.push_str(&format!(
                "Evento #{} - {}\n\
                 \x20 Asientos:    {} en total | {} libres | {} reservados | {} vendidos\n\
                 \x20 Ingreso:     {} ingresados | {} pendientes de ingreso\n\
                 \x20 Recaudación: ${}\n",
                evento.evento_id,
                evento.nombre,
                evento.asientos_totales,
                evento.asientos_libres,
                evento.asientos_reservados,
                evento.entradas_vendidas,
                evento.ingresados,
                evento.pendientes_de_ingreso,
                evento.recaudacion,
            ));
        }
        let compras = &analytics.compras;
        texto.push_str(&format!(
            "Compras de este nodo (desde que arrancó):\n\
             \x20 Cobros: {} aprobados | {} rechazados | {} inciertos\n\
             \x20 Ventas: {} confirmadas | {} entradas | ${}\n",
            compras.cobros_aprobados,
            compras.cobros_rechazados,
            compras.cobros_inciertos,
            compras.ventas_confirmadas,
            compras.entradas_vendidas,
            compras.recaudacion,
        ));
        texto
    }
}
