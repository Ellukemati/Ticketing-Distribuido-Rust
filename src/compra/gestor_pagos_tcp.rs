//! Gestor de pagos que habla por TCP con el procesador de pagos.

use crate::compra::conexion_lineas::{abrir, enviar_json, leer_json};
use crate::compra::gestor_pagos::GestorPagos;
use crate::compra::resultado_cobro::ResultadoCobro;
use crate::protocolo::estado_pago::EstadoPago;
use crate::protocolo::respuesta_pago_json::RespuestaPagoJson;
use crate::protocolo::solicitud_pago_json::SolicitudPagoJson;
use std::time::Duration;

/// Nombre con el que los mensajes de error nombran al procesador de pagos.
const SERVICIO: &str = "procesador de pagos";

/// Cobra conectándose al procesador de pagos (en desarrollo, `mock_pagos`).
///
/// Cada cobro abre su propia conexión, manda la solicitud como una línea JSON y espera
/// una línea JSON de respuesta. No guarda estado entre cobros, así que muchos hilos
/// pueden usar el mismo gestor a la vez sin ningún lock.
///
/// El `timeout` se aplica a cada espera por separado (conectar, enviar, recibir): un
/// cobro puede tardar hasta unas tres veces ese tiempo antes de darse por incierto.
pub struct GestorPagosTcp {
    direccion: String,
    timeout: Duration,
}

impl GestorPagosTcp {
    /// Crea un gestor que cobra en `direccion` (`host:puerto`) y espera como máximo
    /// `timeout` en cada paso.
    pub fn nuevo(direccion: impl Into<String>, timeout: Duration) -> Self {
        Self {
            direccion: direccion.into(),
            timeout,
        }
    }

    /// Hace el cobro de punta a punta. Cualquier fallo se devuelve como texto.
    fn intentar_cobro(&self, solicitud: &SolicitudPagoJson) -> Result<ResultadoCobro, String> {
        let mut conexion = abrir(&self.direccion, self.timeout, SERVICIO)?;
        enviar_json(&mut conexion, solicitud, SERVICIO)?;
        let respuesta: RespuestaPagoJson = leer_json(&conexion, SERVICIO)?;

        if respuesta.transaccion_id != solicitud.transaccion_id {
            return Err(format!(
                "El procesador respondió por la transacción {} y se pidió {}",
                respuesta.transaccion_id, solicitud.transaccion_id
            ));
        }

        Ok(match respuesta.estado {
            EstadoPago::Aprobado => ResultadoCobro::Aprobado,
            EstadoPago::Rechazado => ResultadoCobro::Rechazado {
                motivo: respuesta.mensaje,
            },
            EstadoPago::ErrorServicio => ResultadoCobro::Incierto {
                motivo: respuesta.mensaje,
            },
        })
    }
}

impl GestorPagos for GestorPagosTcp {
    fn cobrar(&self, solicitud: &SolicitudPagoJson) -> ResultadoCobro {
        self.intentar_cobro(solicitud)
            .unwrap_or_else(|motivo| ResultadoCobro::Incierto { motivo })
    }
}
