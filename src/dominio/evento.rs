//! Entidad de dominio que representa un evento y su distribución de asientos.
//!
//! `Evento` no tiene locks: todas las operaciones que mutan reciben `&mut self`,
//! y la exclusión mutua la aporta quien lo envuelva (`Mutex`, hilo dueño, etc.).
//! Cada operación valida todo antes de modificar nada, de modo que un fallo
//! nunca deja el evento a medio cambiar.

use crate::constantes::PRECIO_ASIENTO_DEFAULT;
use crate::dominio::asiento::Asiento;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::estado_asiento::EstadoAsiento;
use crate::dominio::reserva_activa::ReservaActiva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::tipo_sugerencia::TipoSugerencia;
use crate::dominio::PedidoId;
use std::collections::HashMap;

/// Espectáculo deportivo o musical con su grilla de butacas en tribunas.
///
/// Las reservas vencen de forma perezosa: un asiento `Reservado` vencido cuenta
/// como libre, pero conserva su estado hasta que otro pedido lo toma o se invoca
/// [`Evento::liberar_vencidos`]. Mientras eso no ocurra, el pedido original aún
/// puede confirmar.
///
/// Además soporta transiciones en dos fases (*preparar → completar/descartar*) con estados
/// tentativos (`PendienteReserva`, `Confirmando`, `Liberando`) para desacoplar locks de dominio
/// del I/O de WAL y replicación.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evento {
    id: u32,
    nombre: String,
    precio_asiento: u64,
    asientos: Vec<Asiento>,
    /// Reservas temporales en vuelo (comprometidas o pendientes) con sus datos del comprador.
    reservas_activas: HashMap<PedidoId, ReservaActiva>,
    /// Cantidad de asientos vendidos, mantenida en $O(1)$ para acelerar `contar_por_estado`.
    vendidos: usize,
    /// Último `PedidoId` observado en este evento.
    ultimo_pedido: PedidoId,
}

impl Evento {
    /// Inicializa un nuevo evento generando la cuadrícula completa de asientos libres.
    ///
    /// Falla con [`ErrorReserva::DimensionInvalida`] si alguna dimensión es cero
    /// o si `filas * asientos_por_fila` no entra en `u32`.
    pub fn nuevo(
        id: u32,
        nombre: impl Into<String>,
        filas: u32,
        asientos_por_fila: u32,
    ) -> Result<Self, ErrorReserva> {
        if filas == 0 || asientos_por_fila == 0 {
            return Err(ErrorReserva::DimensionInvalida);
        }
        let total = filas
            .checked_mul(asientos_por_fila)
            .ok_or(ErrorReserva::DimensionInvalida)?;

        let mut asientos = Vec::with_capacity(total as usize);
        for fila in 1..=filas {
            for columna in 1..=asientos_por_fila {
                let id_asiento = (fila - 1) * asientos_por_fila + columna;
                asientos.push(Asiento::nuevo(id_asiento, fila, columna));
            }
        }

        Ok(Self {
            id,
            nombre: nombre.into(),
            precio_asiento: PRECIO_ASIENTO_DEFAULT,
            asientos,
            reservas_activas: HashMap::new(),
            vendidos: 0,
            ultimo_pedido: 0,
        })
    }

    /// Configura el precio por asiento del evento.
    pub fn con_precio(mut self, precio_asiento: u64) -> Self {
        self.precio_asiento = precio_asiento;
        self
    }

    /// Identificador numérico del evento.
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Nombre descriptivo del evento.
    pub fn nombre(&self) -> &str {
        &self.nombre
    }

    /// Precio unitario de cada asiento del evento.
    pub fn precio_asiento(&self) -> u64 {
        self.precio_asiento
    }

    /// Cantidad total de asientos del evento.
    pub fn cantidad_asientos(&self) -> usize {
        self.asientos.len()
    }

    /// Cantidad de reservas temporales actualmente registradas (vigentes o vencidas sin desalojar).
    ///
    /// No incluye ventas confirmadas ni reservas ya liberadas.
    pub fn cantidad_reservas_activas(&self) -> usize {
        self.reservas_activas.len()
    }

    /// Último `PedidoId` registrado en este evento.
    pub fn ultimo_pedido(&self) -> PedidoId {
        self.ultimo_pedido
    }

    /// Genera y registra el siguiente `PedidoId` monotónico propio de este evento.
    pub fn siguiente_pedido(&mut self) -> PedidoId {
        self.ultimo_pedido = self.ultimo_pedido.saturating_add(1);
        self.ultimo_pedido
    }

    /// Avanza `ultimo_pedido` si `pedido` es mayor al valor actual.
    pub fn actualizar_ultimo_pedido(&mut self, pedido: PedidoId) {
        if pedido > self.ultimo_pedido {
            self.ultimo_pedido = pedido;
        }
    }

    /// Devuelve una instantánea de todas las reservas comprometidas actualmente en vuelo.
    pub fn reservas_activas_snapshot(&self) -> Vec<(PedidoId, ReservaActiva)> {
        self.reservas_activas
            .iter()
            .filter_map(|(&pedido, activa)| {
                let primero = activa.asientos.first()?;
                let asiento = self.asiento(*primero)?;
                matches!(asiento.estado(), EstadoAsiento::Reservado { .. })
                    .then(|| (pedido, activa.clone()))
            })
            .collect()
    }

    /// Devuelve el asiento con ese id, o `None` si no existe en el evento.
    pub fn asiento(&self, id: u32) -> Option<&Asiento> {
        self.posicion(id).and_then(|pos| self.asientos.get(pos))
    }

    /// Cuenta los asientos como `(libres, reservados, vendidos)` en el instante `ahora`.
    ///
    /// Una reserva vencida se cuenta como libre. Los asientos en estado tentativo
    /// (`PendienteReserva`, `Confirmando`, `Liberando`) se contabilizan como reservados para
    /// preservar `libres + reservados + vendidos == total`.
    /// Complejidad $O(|\text{reservas\_activas}|)$.
    pub fn contar_por_estado(&self, ahora: u64) -> (usize, usize, usize) {
        let mut reservados = 0usize;
        for activa in self.reservas_activas.values() {
            if let Some(&primero) = activa.asientos.first() {
                if let Some(asiento) = self.asiento(primero) {
                    match asiento.estado() {
                        EstadoAsiento::Reservado { vence, .. } if *vence > ahora => {
                            reservados += activa.asientos.len();
                        }
                        EstadoAsiento::PendienteReserva { .. }
                        | EstadoAsiento::Confirmando { .. }
                        | EstadoAsiento::Liberando { .. } => {
                            reservados += activa.asientos.len();
                        }
                        _ => {}
                    }
                }
            }
        }
        let vendidos = self.vendidos;
        let libres = self.asientos.len().saturating_sub(vendidos + reservados);
        (libres, reservados, vendidos)
    }

    /// Resume la disponibilidad del evento en el instante `ahora`.
    ///
    /// Calcula los contadores en $O(|\text{reservas\_activas}|)$ (ver [`Evento::contar_por_estado`]),
    /// así que el resumen es una foto consistente: `libres + reservados + vendidos == total`.
    pub fn resumen(&self, ahora: u64, ingresados: usize) -> ResumenEvento {
        let (libres, reservados, vendidos) = self.contar_por_estado(ahora);
        ResumenEvento {
            evento_id: self.id,
            nombre: self.nombre.clone(),
            total: self.asientos.len(),
            libres,
            reservados,
            vendidos,
            ingresados,
            precio_asiento: self.precio_asiento,
        }
    }

    /// Sugiere `n` asientos para una compra en el instante `ahora`, sin reservar nada.
    pub fn sugerir_asientos(&self, n: usize, ahora: u64) -> Result<Sugerencia, ErrorReserva> {
        if n == 0 {
            return Err(ErrorReserva::CantidadInvalida);
        }
        if n > self.asientos.len() {
            return Err(ErrorReserva::SinDisponibilidad(n));
        }

        let mut fallback = Vec::with_capacity(n);
        let mut fila_actual = 0u32;
        let mut inicio_racha = 0usize;
        let mut largo_racha = 0usize;

        for (indice, asiento) in self.asientos.iter().enumerate() {
            if asiento.fila != fila_actual {
                fila_actual = asiento.fila;
                largo_racha = 0;
            }
            if asiento.esta_libre(ahora) {
                if largo_racha == 0 {
                    inicio_racha = indice;
                }
                largo_racha += 1;
                if largo_racha == n {
                    let asientos = self.asientos[inicio_racha..inicio_racha + n]
                        .iter()
                        .map(|a| a.id)
                        .collect();
                    return Ok(Sugerencia {
                        asientos,
                        tipo: TipoSugerencia::Contigua,
                    });
                }
                if fallback.len() < n {
                    fallback.push(asiento.id);
                }
            } else {
                largo_racha = 0;
            }
        }

        if fallback.len() == n {
            Ok(Sugerencia {
                asientos: fallback,
                tipo: TipoSugerencia::NoContigua,
            })
        } else {
            Err(ErrorReserva::SinDisponibilidad(n))
        }
    }

    /// Reserva los asientos para `pedido` hasta `ahora + ttl_ms` y devuelve el instante de vencimiento.
    pub fn reservar(
        &mut self,
        pedido: PedidoId,
        asientos_ids: &[u32],
        ahora: u64,
        ttl_ms: u64,
    ) -> Result<u64, ErrorReserva> {
        self.reservar_con_datos(pedido, asientos_ids, 0, 0, ahora, ttl_ms)
    }

    /// Igual que [`reservar`](Self::reservar), guardando además `cliente_id` y `monto`.
    pub fn reservar_con_datos(
        &mut self,
        pedido: PedidoId,
        asientos_ids: &[u32],
        cliente_id: u32,
        monto: u64,
        ahora: u64,
        ttl_ms: u64,
    ) -> Result<u64, ErrorReserva> {
        let ordenados = Self::ordenar_solicitud(asientos_ids)?;
        if let Some(vence) = self.validar_reserva(pedido, &ordenados, ahora)? {
            self.actualizar_ultimo_pedido(pedido);
            return Ok(vence);
        }

        self.liberar_pedido(pedido)?;
        self.desalojar_vencidos_en(&ordenados)?;

        let vence = ahora.saturating_add(ttl_ms);
        for &id in &ordenados {
            self.transicionar(id, EstadoAsiento::Reservado { pedido, vence })?;
        }
        self.reservas_activas.insert(
            pedido,
            ReservaActiva {
                asientos: ordenados,
                vence,
                cliente_id,
                monto,
            },
        );
        self.actualizar_ultimo_pedido(pedido);
        Ok(vence)
    }

    /// Fase 1: valida una reserva y marca los asientos como `PendienteReserva`.
    ///
    /// Devuelve `(asientos_ordenados, vence, ya_comprometida)`: si `ya_comprometida` es `true`,
    /// el pedido ya tenía vigente exactamente esa reserva y no necesita volver a escribirse al WAL.
    pub fn preparar_reserva(
        &mut self,
        pedido: PedidoId,
        asientos_ids: &[u32],
        cliente_id: u32,
        monto: u64,
        ahora: u64,
        ttl_ms: u64,
    ) -> Result<(Vec<u32>, u64, bool), ErrorReserva> {
        let ordenados = Self::ordenar_solicitud(asientos_ids)?;
        if let Some(vence) = self.validar_reserva(pedido, &ordenados, ahora)? {
            self.actualizar_ultimo_pedido(pedido);
            return Ok((ordenados, vence, true));
        }

        self.liberar_pedido(pedido)?;
        self.desalojar_vencidos_en(&ordenados)?;

        let vence = ahora.saturating_add(ttl_ms);
        for &id in &ordenados {
            self.transicionar(id, EstadoAsiento::PendienteReserva { pedido, vence })?;
        }
        self.reservas_activas.insert(
            pedido,
            ReservaActiva {
                asientos: ordenados.clone(),
                vence,
                cliente_id,
                monto,
            },
        );
        self.actualizar_ultimo_pedido(pedido);
        Ok((ordenados, vence, false))
    }

    /// Fase 2 (infalible): promueve `PendienteReserva` a `Reservado` tras el commit.
    pub fn completar_reserva(
        &mut self,
        pedido: PedidoId,
        asientos: &[u32],
        vence: u64,
        cliente_id: u32,
        monto: u64,
    ) {
        for &id in asientos {
            let _ = self.transicionar(id, EstadoAsiento::Reservado { pedido, vence });
        }
        self.reservas_activas.insert(
            pedido,
            ReservaActiva {
                asientos: asientos.to_vec(),
                vence,
                cliente_id,
                monto,
            },
        );
        self.actualizar_ultimo_pedido(pedido);
    }

    /// Reversión de una reserva tentativa (`PendienteReserva` → `Libre`) si nunca llegó a enviarse.
    pub fn descartar_reserva(&mut self, pedido: PedidoId, asientos: &[u32]) {
        for &id in asientos {
            if let Some(asiento) = self.asiento(id) {
                if matches!(
                    asiento.estado(),
                    EstadoAsiento::PendienteReserva { pedido: p, .. } if *p == pedido
                ) {
                    let _ = self.transicionar(id, EstadoAsiento::Libre);
                }
            }
        }
        self.reservas_activas.remove(&pedido);
    }

    /// Confirma la compra de `pedido`, pasando sus asientos a `Vendido`, lo quita de las reservas
    /// activas y devuelve sus asientos.
    pub fn confirmar(&mut self, pedido: PedidoId) -> Result<Vec<u32>, ErrorReserva> {
        let Some(estado) = self.estado_pedido(pedido)? else {
            return Err(ErrorReserva::ReservaNoVigente(pedido));
        };
        if !matches!(estado, EstadoAsiento::Reservado { .. }) {
            return Err(ErrorReserva::OperacionPendiente(pedido));
        }

        let ids = self
            .reservas_activas
            .get(&pedido)
            .map(|r| r.asientos.clone())
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))?;
        for &id in &ids {
            self.transicionar(id, EstadoAsiento::Vendido { pedido })?;
        }
        self.vendidos += ids.len();
        self.reservas_activas.remove(&pedido);
        self.actualizar_ultimo_pedido(pedido);
        Ok(ids)
    }

    /// Fase 1: marca la reserva activa como `Confirmando` para impedir desalojos/liberaciones.
    ///
    /// Devuelve `(asientos, vence_previo)`.
    pub fn preparar_confirmacion(
        &mut self,
        pedido: PedidoId,
    ) -> Result<(Vec<u32>, u64), ErrorReserva> {
        let Some(estado) = self.estado_pedido(pedido)? else {
            return Err(ErrorReserva::ReservaNoVigente(pedido));
        };
        let EstadoAsiento::Reservado { vence, .. } = *estado else {
            return Err(ErrorReserva::OperacionPendiente(pedido));
        };
        let ids = self
            .reservas_activas
            .get(&pedido)
            .map(|r| r.asientos.clone())
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))?;
        for &id in &ids {
            self.transicionar(id, EstadoAsiento::Confirmando { pedido })?;
        }
        Ok((ids, vence))
    }

    /// Fase 2 (infalible): aplica `Confirmando` → `Vendido` tras el commit del WAL/quórum.
    pub fn completar_confirmacion(&mut self, pedido: PedidoId, asientos: &[u32]) {
        for &id in asientos {
            let _ = self.transicionar(id, EstadoAsiento::Vendido { pedido });
        }
        if self.reservas_activas.remove(&pedido).is_some() {
            self.vendidos += asientos.len();
        }
        self.actualizar_ultimo_pedido(pedido);
    }

    /// Reversión de una confirmación tentativa (`Confirmando` → `Reservado`).
    pub fn descartar_confirmacion(
        &mut self,
        pedido: PedidoId,
        asientos: &[u32],
        vence_previo: u64,
    ) {
        for &id in asientos {
            if let Some(asiento) = self.asiento(id) {
                if matches!(
                    asiento.estado(),
                    EstadoAsiento::Confirmando { pedido: p } if *p == pedido
                ) {
                    let _ = self.transicionar(
                        id,
                        EstadoAsiento::Reservado {
                            pedido,
                            vence: vence_previo,
                        },
                    );
                }
            }
        }
    }

    /// Libera la reserva activa de `pedido`, devolviendo sus asientos a `Libre`.
    pub fn liberar(&mut self, pedido: PedidoId) -> Result<(), ErrorReserva> {
        let Some(estado) = self.estado_pedido(pedido)? else {
            return Ok(());
        };
        if !matches!(estado, EstadoAsiento::Reservado { .. }) {
            return Err(ErrorReserva::OperacionPendiente(pedido));
        }
        self.liberar_pedido(pedido)?;
        Ok(())
    }

    /// Fase 1: marca la reserva activa como `Liberando`.
    ///
    /// Devuelve `Ok(None)` si el pedido no tiene reserva activa (no-op idempotente), o
    /// `Ok(Some((asientos, vence_previo)))` si pasó a `Liberando`.
    pub fn preparar_liberacion(
        &mut self,
        pedido: PedidoId,
    ) -> Result<Option<(Vec<u32>, u64)>, ErrorReserva> {
        let Some(estado) = self.estado_pedido(pedido)? else {
            return Ok(None);
        };
        let EstadoAsiento::Reservado { vence, .. } = *estado else {
            return Err(ErrorReserva::OperacionPendiente(pedido));
        };
        let ids = self
            .reservas_activas
            .get(&pedido)
            .map(|r| r.asientos.clone())
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))?;
        for &id in &ids {
            self.transicionar(id, EstadoAsiento::Liberando { pedido })?;
        }
        Ok(Some((ids, vence)))
    }

    /// Fase 2 (infalible): aplica `Liberando` → `Libre` tras el commit del WAL/quórum.
    pub fn completar_liberacion(&mut self, pedido: PedidoId, asientos: &[u32]) {
        for &id in asientos {
            let _ = self.transicionar(id, EstadoAsiento::Libre);
        }
        self.reservas_activas.remove(&pedido);
    }

    /// Reversión de una liberación tentativa (`Liberando` → `Reservado`).
    pub fn descartar_liberacion(&mut self, pedido: PedidoId, asientos: &[u32], vence_previo: u64) {
        for &id in asientos {
            if let Some(asiento) = self.asiento(id) {
                if matches!(
                    asiento.estado(),
                    EstadoAsiento::Liberando { pedido: p } if *p == pedido
                ) {
                    let _ = self.transicionar(
                        id,
                        EstadoAsiento::Reservado {
                            pedido,
                            vence: vence_previo,
                        },
                    );
                }
            }
        }
    }

    /// Libera todas las reservas vencidas en `ahora` y devuelve cuántos asientos se liberaron.
    pub fn liberar_vencidos(&mut self, ahora: u64) -> Result<usize, ErrorReserva> {
        let mut vencidos = Vec::new();
        for &pedido in self.reservas_activas.keys() {
            if let Some(EstadoAsiento::Reservado { vence, .. }) = self.estado_pedido(pedido)? {
                if *vence <= ahora {
                    vencidos.push(pedido);
                }
            }
        }

        let mut liberados = 0;
        for pedido in vencidos {
            liberados += self.liberar_pedido(pedido)?;
        }
        Ok(liberados)
    }

    /// Desaloja cualquier reserva vencida que ocupe alguno de los asientos en `ordenados`.
    fn desalojar_vencidos_en(&mut self, ordenados: &[u32]) -> Result<(), ErrorReserva> {
        let mut desalojados = Vec::new();
        for &id in ordenados {
            if let EstadoAsiento::Reservado { pedido: otro, .. } =
                self.asiento_indexado(id)?.estado()
            {
                desalojados.push(*otro);
            }
        }
        desalojados.sort_unstable();
        desalojados.dedup();
        for otro in desalojados {
            self.liberar_pedido(otro)?;
        }
        Ok(())
    }

    /// Ordena los ids de una solicitud y rechaza las vacías o con asientos repetidos.
    fn ordenar_solicitud(asientos_ids: &[u32]) -> Result<Vec<u32>, ErrorReserva> {
        if asientos_ids.is_empty() {
            return Err(ErrorReserva::SolicitudVacia);
        }
        let mut ordenados = asientos_ids.to_vec();
        ordenados.sort_unstable();
        if let Some(par) = ordenados.windows(2).find(|par| par[0] == par[1]) {
            return Err(ErrorReserva::AsientosDuplicados(par[0]));
        }
        Ok(ordenados)
    }

    /// Valida una reserva sin modificar nada (por eso recibe `&self`).
    fn validar_reserva(
        &self,
        pedido: PedidoId,
        ordenados: &[u32],
        ahora: u64,
    ) -> Result<Option<u64>, ErrorReserva> {
        for &id in ordenados {
            if self.asiento(id).is_none() {
                return Err(ErrorReserva::AsientoInexistente(id));
            }
        }

        if let Some(estado) = self.estado_pedido(pedido)? {
            match estado {
                EstadoAsiento::Reservado { vence, .. } => {
                    if *vence > ahora {
                        let mismo_conjunto = self
                            .reservas_activas
                            .get(&pedido)
                            .is_some_and(|r| r.asientos.as_slice() == ordenados);
                        return if mismo_conjunto {
                            Ok(Some(*vence))
                        } else {
                            Err(ErrorReserva::PedidoConOtroConjunto(pedido))
                        };
                    }
                }
                EstadoAsiento::PendienteReserva { .. }
                | EstadoAsiento::Confirmando { .. }
                | EstadoAsiento::Liberando { .. } => {
                    return Err(ErrorReserva::OperacionPendiente(pedido));
                }
                _ => {}
            }
        }

        for &id in ordenados {
            if let Some(asiento) = self.asiento(id) {
                if !asiento.esta_libre(ahora) {
                    return Err(ErrorReserva::AsientoNoDisponible(asiento.id));
                }
            }
        }
        Ok(None)
    }

    /// Posición en el vector de un asiento a partir de su id (1..N), si existe.
    fn posicion(&self, id: u32) -> Option<usize> {
        (id as usize)
            .checked_sub(1)
            .filter(|&pos| pos < self.asientos.len())
    }

    /// Asiento referenciado por el índice de reservas activas; si no existe, el índice está roto.
    fn asiento_indexado(&self, id: u32) -> Result<&Asiento, ErrorReserva> {
        self.asiento(id)
            .ok_or(ErrorReserva::AsientoInconsistente(id))
    }

    /// Estado compartido por los asientos de una reserva activa (se toma el del primero).
    fn estado_pedido(&self, pedido: PedidoId) -> Result<Option<&EstadoAsiento>, ErrorReserva> {
        let Some(activa) = self.reservas_activas.get(&pedido) else {
            return Ok(None);
        };
        let primero = activa
            .asientos
            .first()
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))?;
        match self.asiento_indexado(*primero)?.estado() {
            estado @ (EstadoAsiento::Reservado { .. }
            | EstadoAsiento::PendienteReserva { .. }
            | EstadoAsiento::Confirmando { .. }
            | EstadoAsiento::Liberando { .. }) => Ok(Some(estado)),
            _ => Err(ErrorReserva::PedidoInconsistente(pedido)),
        }
    }

    /// Devuelve a `Libre` todos los asientos de una reserva activa y la olvida. Retorna cuántos liberó.
    fn liberar_pedido(&mut self, pedido: PedidoId) -> Result<usize, ErrorReserva> {
        let Some(ids) = self
            .reservas_activas
            .get(&pedido)
            .map(|r| r.asientos.clone())
        else {
            return Ok(0);
        };
        for &id in &ids {
            self.transicionar(id, EstadoAsiento::Libre)?;
        }
        self.reservas_activas.remove(&pedido);
        Ok(ids.len())
    }

    /// Único punto por el que cambia el estado de un asiento.
    fn transicionar(&mut self, id: u32, nuevo: EstadoAsiento) -> Result<(), ErrorReserva> {
        let asiento = self
            .posicion(id)
            .and_then(|pos| self.asientos.get_mut(pos))
            .ok_or(ErrorReserva::AsientoInconsistente(id))?;
        asiento.estado = nuevo;
        Ok(())
    }
}
