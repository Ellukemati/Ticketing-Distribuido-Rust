//! Despacho de solicitudes NDJSON recibidas en una conexión de cliente.

use crate::cluster::estado_cluster::EstadoCluster;
use crate::compra::{
    GestorPagos, GestorPagosSinCobro, OrquestadorCompra, ResultadoCompra, SolicitudCompra,
};
use crate::constantes::PRECIO_ASIENTO_DEFAULT;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::PedidoId;
use crate::protocolo::{
    IngresoResponseJson, ReservarRequestJson, ReservarResponseJson, RespuestaServidor,
    SolicitudCliente, SugerirResponseJson,
};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Instant;

/// Adaptador entre el protocolo de red y un motor de reservas compartido.
///
/// Sugerir asientos y validar ingresos van directo al motor. Una compra pasa por el
/// [`OrquestadorCompra`], que reserva, cobra y confirma o libera. El pedido que exige
/// el motor lo numera la sesión y el tiempo (`ahora`) se mide en milisegundos desde
/// que se creó.
///
/// Vinculada a un cluster (ver [`con_cluster`](Self::con_cluster)), la sesión solo
/// procesa peticiones mientras el nodo local es líder; si no, responde
/// [`RespuestaServidor::NoSoyLider`] con la dirección del líder conocido.
pub struct SesionCliente {
    motor: Arc<dyn MotorReserva>,
    orquestador: OrquestadorCompra,
    estado_cluster: Option<Arc<RwLock<EstadoCluster>>>,
    inicio: Instant,
    ultimo_pedido: Mutex<PedidoId>,
}

impl SesionCliente {
    /// Crea una sesión que delega las operaciones de negocio en el motor indicado.
    ///
    /// Sin un gestor de pagos real (ver [`con_pagos`](Self::con_pagos)) las compras no
    /// se cobran: se confirman en el acto.
    pub fn nuevo(motor: Arc<dyn MotorReserva>) -> Self {
        Self {
            orquestador: OrquestadorCompra::nuevo(
                Arc::clone(&motor),
                Arc::new(GestorPagosSinCobro),
            ),
            motor,
            estado_cluster: None,
            inicio: Instant::now(),
            ultimo_pedido: Mutex::new(0),
        }
    }

    /// Hace que las compras de la sesión se cobren con el gestor de pagos indicado.
    pub fn con_pagos(mut self, pagos: Arc<dyn GestorPagos>) -> Self {
        self.orquestador = OrquestadorCompra::nuevo(Arc::clone(&self.motor), pagos);
        self
    }

    /// Vincula la sesión a la copia del estado del cluster que publica
    /// [`NodoControl`](crate::cluster::NodoControl), para que solo el líder procese
    /// peticiones.
    pub fn con_cluster(mut self, estado: Arc<RwLock<EstadoCluster>>) -> Self {
        self.estado_cluster = Some(estado);
        self
    }

    /// Devuelve la redirección al líder si la sesión está en un cluster y el nodo
    /// local no es líder.
    ///
    /// El lock de lectura se suelta antes de devolver: si el rol cambia mientras se
    /// ejecuta la petición, esta termina sobre el motor local.
    fn redireccion(&self) -> Option<RespuestaServidor> {
        let estado = self
            .estado_cluster
            .as_ref()?
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if estado.es_lider() {
            return None;
        }
        Some(RespuestaServidor::no_soy_lider(
            estado.lider,
            estado.direccion_clientes_lider(),
        ))
    }

    /// Milisegundos transcurridos desde la creación de la sesión (el `ahora` del motor).
    fn ahora_ms(&self) -> u64 {
        u64::try_from(self.inicio.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Asigna el siguiente identificador de pedido, único dentro de la sesión.
    fn nuevo_pedido(&self) -> Result<PedidoId, ErrorReserva> {
        let mut ultimo = self.ultimo_pedido.lock()?;
        *ultimo += 1;
        Ok(*ultimo)
    }

    /// Compra los asientos: reserva, cobra y confirma (o libera) con el orquestador.
    ///
    /// El monto es provisorio: el precio por asiento por la cantidad de asientos.
    fn reservar(&self, solicitud: &ReservarRequestJson) -> RespuestaServidor {
        let compra = self.nuevo_pedido().and_then(|pedido| {
            let compra = SolicitudCompra::nuevo(
                pedido,
                solicitud.evento_id,
                solicitud.asientos.clone(),
                solicitud.cliente_id,
                monto_total(solicitud.asientos.len()),
            );
            let resultado = self.orquestador.comprar(&compra, self.ahora_ms())?;
            Ok((compra.transaccion_id(), resultado))
        });

        match compra {
            Ok((transaccion_id, resultado)) => respuesta_de_compra(transaccion_id, resultado),
            Err(error) if es_rechazo_de_negocio(&error) => RespuestaServidor::ResultadoReserva(
                ReservarResponseJson::fallida(error.to_string()),
            ),
            Err(error) => RespuestaServidor::error(error.to_string()),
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

    /// Ejecuta una solicitud ya deserializada contra el motor de reservas, o responde
    /// la redirección al líder si el nodo pertenece a un cluster y no es líder.
    pub fn procesar_solicitud(&self, solicitud: SolicitudCliente) -> RespuestaServidor {
        if let Some(redireccion) = self.redireccion() {
            return redireccion;
        }

        match solicitud {
            SolicitudCliente::SugerirAsientos(solicitud) => self
                .motor
                .sugerir_asientos(
                    solicitud.evento_id,
                    solicitud.cantidad as usize,
                    self.ahora_ms(),
                )
                .map(|sugerencia| {
                    RespuestaServidor::AsientosSugeridos(SugerirResponseJson::nuevo(
                        solicitud.evento_id,
                        sugerencia.asientos,
                    ))
                })
                .unwrap_or_else(|error| RespuestaServidor::error(error.to_string())),
            SolicitudCliente::ReservarAsientos(solicitud) => self.reservar(&solicitud),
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
                .unwrap_or_else(|error| RespuestaServidor::error(error.to_string())),
        }
    }
}

/// Monto provisorio de una compra: el precio por asiento por la cantidad de asientos.
fn monto_total(cantidad_asientos: usize) -> u64 {
    let cantidad = u64::try_from(cantidad_asientos).unwrap_or(u64::MAX);
    PRECIO_ASIENTO_DEFAULT.saturating_mul(cantidad)
}

/// Traduce el resultado de una compra a la respuesta que recibe el cliente.
///
/// El protocolo solo distingue éxito de falla: los casos de falla se diferencian
/// por el mensaje.
fn respuesta_de_compra(transaccion_id: String, resultado: ResultadoCompra) -> RespuestaServidor {
    let respuesta = match resultado {
        ResultadoCompra::Confirmada { tickets, .. } => ReservarResponseJson::exitosa(
            transaccion_id,
            tickets.into_iter().map(|ticket| ticket.ticket_id).collect(),
        ),
        ResultadoCompra::Rechazada { motivo } => {
            ReservarResponseJson::fallida(format!("Pago rechazado: {motivo}"))
        }
        ResultadoCompra::PagoIncierto { pedido, motivo } => ReservarResponseJson::fallida(format!(
            "No se pudo confirmar el cobro del pedido {pedido}; la compra quedó pendiente: {motivo}"
        )),
        ResultadoCompra::ConfirmacionFallida { pedido, motivo } => ReservarResponseJson::fallida(
            format!("Se cobró el pedido {pedido} pero no se pudo confirmar la compra: {motivo}"),
        ),
    };
    RespuestaServidor::ResultadoReserva(respuesta)
}

/// Indica si el error es un rechazo esperable de la compra (asientos inválidos o ya
/// tomados) y no una falla del sistema.
fn es_rechazo_de_negocio(error: &ErrorReserva) -> bool {
    matches!(
        error,
        ErrorReserva::SolicitudVacia
            | ErrorReserva::AsientoInexistente(_)
            | ErrorReserva::AsientosDuplicados(_)
            | ErrorReserva::AsientoNoDisponible(_)
    )
}
