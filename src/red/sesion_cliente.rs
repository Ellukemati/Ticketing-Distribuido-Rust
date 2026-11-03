//! Despacho de solicitudes NDJSON recibidas en una conexión de cliente.

use crate::cluster::estado_cluster::EstadoCluster;
use crate::dominio::motor_reserva::MotorReserva;
use crate::protocolo::{
    IngresoResponseJson, ReservarResponseJson, RespuestaServidor, SolicitudCliente,
    SugerirResponseJson,
};
use std::sync::{Arc, RwLock};

/// Adaptador entre el protocolo de red y un motor de reservas compartido.
pub struct SesionCliente {
    motor: Arc<dyn MotorReserva>,
    estado_cluster: Option<Arc<RwLock<EstadoCluster>>>,
}

impl SesionCliente {
    /// Crea una sesión que delega las operaciones de negocio en el motor indicado.
    pub fn nuevo(motor: Arc<dyn MotorReserva>) -> Self {
        Self {
            motor,
            estado_cluster: None,
        }
    }

    /// Crea una sesión que acepta solicitudes solo cuando el estado de cluster local es líder.
    pub fn con_cluster(
        motor: Arc<dyn MotorReserva>,
        estado_cluster: Arc<RwLock<EstadoCluster>>,
    ) -> Self {
        Self {
            motor,
            estado_cluster: Some(estado_cluster),
        }
    }

    /// Procesa una línea NDJSON y devuelve una respuesta NDJSON sin salto de línea.
    ///
    /// Los errores de deserialización, de negocio y de serialización se transforman
    /// en una respuesta `Error`, por lo que el servidor puede conservar abierta la
    /// conexión para recibir la siguiente petición.
    pub fn procesar_linea(&self, linea: &str) -> String {
        let respuesta = match serde_json::from_str::<SolicitudCliente>(linea) {
            Ok(solicitud) => self.procesar_solicitud(solicitud),
            Err(error) => RespuestaServidor::error(format!("Solicitud inválida: {error}")),
        };

        match serde_json::to_string(&respuesta) {
            Ok(linea_respuesta) => linea_respuesta,
            Err(error) => {
                format!(
                    r#"{{"tipo":"Error","mensaje":"No se pudo serializar la respuesta: {error}"}}"#
                )
            }
        }
    }

    /// Ejecuta una solicitud ya deserializada contra el motor de reservas.
    pub fn procesar_solicitud(&self, solicitud: SolicitudCliente) -> RespuestaServidor {
        // Modularizar el codigo para manejar el estado del cluster en otra funcion aparte.
        if let Some(estado_compartido) = &self.estado_cluster {
            let redireccion = {
                let estado = match estado_compartido.read() {
                    Ok(estado) => estado,
                    Err(_) => {
                        return RespuestaServidor::error(
                            "El estado compartido del cluster se encuentra envenenado",
                        );
                    }
                };
                if estado.es_lider() {
                    None
                } else {
                    Some((estado.lider.id, estado.lider.direccion_clientes()))
                }
            };
            if let Some((lider_id, direccion)) = redireccion {
                return RespuestaServidor::no_soy_lider(lider_id, direccion);
            }
        }

        match solicitud {
            SolicitudCliente::SugerirAsientos(solicitud) => self
                .motor
                .sugerir_asientos(solicitud.evento_id, solicitud.cantidad as usize)
                .map(|asientos| {
                    RespuestaServidor::AsientosSugeridos(SugerirResponseJson::nuevo(
                        solicitud.evento_id,
                        asientos,
                    ))
                })
                .unwrap_or_else(RespuestaServidor::error),
            SolicitudCliente::ReservarAsientos(solicitud) => self
                .motor
                .reservar_asientos(
                    solicitud.evento_id,
                    &solicitud.asientos,
                    solicitud.cliente_id,
                )
                .map(|resultado| {
                    if resultado.exito {
                        let tickets_ids = resultado
                            .tickets
                            .into_iter()
                            .map(|ticket| ticket.ticket_id)
                            .collect();
                        RespuestaServidor::ResultadoReserva(ReservarResponseJson::exitosa(
                            resultado.transaccion_id,
                            tickets_ids,
                        ))
                    } else {
                        RespuestaServidor::ResultadoReserva(ReservarResponseJson::fallida(
                            resultado.mensaje_error,
                        ))
                    }
                })
                .unwrap_or_else(RespuestaServidor::error),
            SolicitudCliente::ValidarIngreso(solicitud) => self
                .motor
                .validar_ingreso(
                    solicitud.evento_id,
                    &solicitud.ticket_id,
                    solicitud.molinete_id,
                )
                .map(|permitido| {
                    if permitido {
                        RespuestaServidor::ResultadoIngreso(IngresoResponseJson::concedido())
                    } else {
                        RespuestaServidor::ResultadoIngreso(IngresoResponseJson::denegado(
                            "Ticket inválido, de otro evento o ya utilizado",
                        ))
                    }
                })
                .unwrap_or_else(RespuestaServidor::error),
        }
    }
}
