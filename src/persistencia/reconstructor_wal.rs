//! Reconstructor de estado en memoria (Crash Recovery) y filtro de operaciones huérfanas.

use crate::concurrencia::EstadoEvento;
use crate::dominio::{Evento, PedidoId};
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::estado_recuperado::EstadoRecuperado;
use crate::persistencia::gestor_wal::GestorWal;
use crate::persistencia::operacion_huerfana::OperacionHuerfana;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use crate::persistencia::wal_evento::WalEvento;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

/// Reconstruye un [`EstadoEvento`] desde un archivo o secuencia de registros WAL.
///
/// No modifica `src/dominio` ni `src/concurrencia`: reproduce cada [`RegistroWalEvento`]
/// utilizando la API pública de [`EstadoEvento`], manteniendo intactas todas las invariantes
/// del dominio (asientos libres/reservados/vendidos, tickets emitidos y consumo en molinetes).
pub struct ReconstructorWal;

impl ReconstructorWal {
    /// Reconstruye el estado de `evento_base` leyendo su archivo WAL mediante `gestor`.
    pub fn reconstruir_evento(
        gestor: &GestorWal,
        evento_base: Evento,
    ) -> Result<EstadoRecuperado, ErrorPersistencia> {
        let registros = gestor.leer_evento(evento_base.id())?;
        Self::reconstruir_desde_registros(evento_base, &registros)
    }

    /// Reconstruye el estado de `evento_base` leyendo directamente el archivo WAL en `ruta`.
    pub fn reconstruir_desde_archivo(
        evento_base: Evento,
        ruta: impl AsRef<Path>,
    ) -> Result<EstadoRecuperado, ErrorPersistencia> {
        let registros = WalEvento::leer_registros_desde_ruta(ruta)?;
        Self::reconstruir_desde_registros(evento_base, &registros)
    }

    /// Reproduce en orden una lista de registros WAL sobre `evento_base`.
    ///
    /// Además de restaurar asientos, tickets y validaciones de molinete en [`EstadoEvento`],
    /// identifica las reservas temporales que siguen activas en memoria sin confirmación ni
    /// cancelación (descartando las ya desalojadas por vencimiento).
    pub fn reconstruir_desde_registros(
        evento_base: Evento,
        registros: &[RegistroWalEvento],
    ) -> Result<EstadoRecuperado, ErrorPersistencia> {
        let evento_id_esperado = evento_base.id();
        let mut estado = EstadoEvento::nuevo(evento_base);
        let mut mapa_pedidos: HashMap<String, PedidoId> = HashMap::new();
        let mut en_vuelo: BTreeMap<u64, OperacionHuerfana> = BTreeMap::new();
        let mut seq_por_tx: HashMap<String, u64> = HashMap::new();
        let mut ultimo_seq: u64 = 0;
        let mut ultimo_pedido_id: PedidoId = 0;

        for registro in registros {
            if registro.evento_id != evento_id_esperado {
                return Err(ErrorPersistencia::EventoIncompatible {
                    esperado: evento_id_esperado,
                    recibido: registro.evento_id,
                });
            }
            let seq_esperada = ultimo_seq.saturating_add(1);
            if registro.seq != seq_esperada {
                return Err(ErrorPersistencia::SecuenciaInvalida {
                    esperada: seq_esperada,
                    recibida: registro.seq,
                });
            }
            ultimo_seq = registro.seq;

            match &registro.tipo {
                TipoOperacionWal::ReservaTemporal {
                    cliente_id,
                    monto,
                    asientos,
                    expira_ts,
                } => {
                    let pedido_id = resolver_pedido_id(
                        &registro.transaccion_id,
                        &mut mapa_pedidos,
                        &mut ultimo_pedido_id,
                    );
                    let ttl_ms = expira_ts.saturating_sub(registro.timestamp);
                    estado
                        .reservar_con_datos(
                            pedido_id,
                            asientos,
                            *cliente_id,
                            *monto,
                            registro.timestamp,
                            ttl_ms,
                        )
                        .map_err(|err| {
                            ErrorPersistencia::Recuperacion(format!(
                                "seq {} (ReservaTemporal {}): {err}",
                                registro.seq, registro.transaccion_id
                            ))
                        })?;

                    purgar_huerfanas_desalojadas(
                        &mut en_vuelo,
                        &mut seq_por_tx,
                        &registro.transaccion_id,
                        asientos,
                    );
                    registrar_huerfana(&mut en_vuelo, &mut seq_por_tx, registro, pedido_id);
                }
                TipoOperacionWal::VentaConfirmada { .. } => {
                    let pedido_id = resolver_pedido_id(
                        &registro.transaccion_id,
                        &mut mapa_pedidos,
                        &mut ultimo_pedido_id,
                    );
                    estado.confirmar(pedido_id).map_err(|err| {
                        ErrorPersistencia::Recuperacion(format!(
                            "seq {} (VentaConfirmada {}): {err}",
                            registro.seq, registro.transaccion_id
                        ))
                    })?;
                    if let Some(seq_reserva) = seq_por_tx.remove(&registro.transaccion_id) {
                        en_vuelo.remove(&seq_reserva);
                    }
                }
                TipoOperacionWal::ReservaCancelada { .. } => {
                    let pedido_id = resolver_pedido_id(
                        &registro.transaccion_id,
                        &mut mapa_pedidos,
                        &mut ultimo_pedido_id,
                    );
                    estado.liberar(pedido_id).map_err(|err| {
                        ErrorPersistencia::Recuperacion(format!(
                            "seq {} (ReservaCancelada {}): {err}",
                            registro.seq, registro.transaccion_id
                        ))
                    })?;
                    if let Some(seq_reserva) = seq_por_tx.remove(&registro.transaccion_id) {
                        en_vuelo.remove(&seq_reserva);
                    }
                }
                TipoOperacionWal::MolineteIngreso { ticket_id, .. } => {
                    estado.validar_ingreso(ticket_id);
                }
            }
        }

        Ok(EstadoRecuperado {
            estado,
            ultimo_seq,
            ultimo_pedido_id,
            registros_aplicados: registros.len(),
            operaciones_huerfanas: en_vuelo.into_values().collect(),
        })
    }

    /// Filtra las reservas temporales que quedaron sin confirmar, cancelar ni ser desalojadas.
    ///
    /// Devuelve las operaciones huérfanas ordenadas por su `seq` ascendente.
    pub fn detectar_operaciones_huerfanas(
        registros: &[RegistroWalEvento],
    ) -> Vec<OperacionHuerfana> {
        let mut mapa_pedidos: HashMap<String, PedidoId> = HashMap::new();
        let mut ultimo_pedido_id: PedidoId = 0;
        let mut en_vuelo: BTreeMap<u64, OperacionHuerfana> = BTreeMap::new();
        let mut seq_por_tx: HashMap<String, u64> = HashMap::new();

        for registro in registros {
            match &registro.tipo {
                TipoOperacionWal::ReservaTemporal { asientos, .. } => {
                    let pedido_id = resolver_pedido_id(
                        &registro.transaccion_id,
                        &mut mapa_pedidos,
                        &mut ultimo_pedido_id,
                    );
                    purgar_huerfanas_desalojadas(
                        &mut en_vuelo,
                        &mut seq_por_tx,
                        &registro.transaccion_id,
                        asientos,
                    );
                    registrar_huerfana(&mut en_vuelo, &mut seq_por_tx, registro, pedido_id);
                }
                TipoOperacionWal::VentaConfirmada { .. }
                | TipoOperacionWal::ReservaCancelada { .. } => {
                    if let Some(seq_reserva) = seq_por_tx.remove(&registro.transaccion_id) {
                        en_vuelo.remove(&seq_reserva);
                    }
                }
                TipoOperacionWal::MolineteIngreso { .. } => {}
            }
        }

        en_vuelo.into_values().collect()
    }
}

/// Registra o reemplaza la operación huérfana que describe un registro `ReservaTemporal`.
///
/// Los datos de la reserva (cliente, monto, asientos y vencimiento) se leen del propio
/// `registro`; si no es una reserva temporal, no hay nada que registrar.
fn registrar_huerfana(
    en_vuelo: &mut BTreeMap<u64, OperacionHuerfana>,
    seq_por_tx: &mut HashMap<String, u64>,
    registro: &RegistroWalEvento,
    pedido_id: PedidoId,
) {
    let TipoOperacionWal::ReservaTemporal {
        cliente_id,
        monto,
        asientos,
        expira_ts,
    } = &registro.tipo
    else {
        return;
    };
    if let Some(seq_previa) = seq_por_tx.insert(registro.transaccion_id.clone(), registro.seq) {
        en_vuelo.remove(&seq_previa);
    }
    en_vuelo.insert(
        registro.seq,
        OperacionHuerfana {
            evento_id: registro.evento_id,
            seq: registro.seq,
            timestamp: registro.timestamp,
            transaccion_id: registro.transaccion_id.clone(),
            pedido_id,
            cliente_id: *cliente_id,
            monto: *monto,
            asientos: asientos.clone(),
            expira_ts: *expira_ts,
        },
    );
}

/// Elimina de `en_vuelo` las reservas vencidas que fueron desalojadas al tomarse alguno de sus asientos.
fn purgar_huerfanas_desalojadas(
    en_vuelo: &mut BTreeMap<u64, OperacionHuerfana>,
    seq_por_tx: &mut HashMap<String, u64>,
    tx_nueva: &str,
    asientos_nuevos: &[u32],
) {
    let desalojadas: Vec<(u64, String)> = en_vuelo
        .iter()
        .filter(|(_, h)| {
            h.transaccion_id != tx_nueva && h.asientos.iter().any(|a| asientos_nuevos.contains(a))
        })
        .map(|(&seq, h)| (seq, h.transaccion_id.clone()))
        .collect();

    for (seq, tx) in desalojadas {
        en_vuelo.remove(&seq);
        seq_por_tx.remove(&tx);
    }
}

/// Obtiene o asigna un [`PedidoId`] consistente para un `transaccion_id`.
///
/// Si `transaccion_id` cumple el formato `TX-{evento}-P{pedido}`, preserva exactamente ese número
/// para que los tickets re-emitidos coincidan 1:1 con [`Ticket::emitir`](crate::dominio::Ticket::emitir).
fn resolver_pedido_id(
    transaccion_id: &str,
    mapa: &mut HashMap<String, PedidoId>,
    ultimo_pedido_id: &mut PedidoId,
) -> PedidoId {
    if let Some(&existente) = mapa.get(transaccion_id) {
        return existente;
    }

    let asignado = RegistroWalEvento::extraer_pedido_id(transaccion_id)
        .unwrap_or_else(|| ultimo_pedido_id.saturating_add(1));

    if asignado > *ultimo_pedido_id {
        *ultimo_pedido_id = asignado;
    }
    mapa.insert(transaccion_id.to_owned(), asignado);
    asignado
}
