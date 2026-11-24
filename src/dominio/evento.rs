//! Entidad de dominio que representa un evento y su distribución de asientos.
//!
//! `Evento` no tiene locks: todas las operaciones que mutan reciben `&mut self`,
//! y la exclusión mutua la aporta quien lo envuelva (`Mutex`, hilo dueño, etc.).
//! Cada operación valida todo antes de modificar nada, de modo que un fallo
//! nunca deja el evento a medio cambiar.

use crate::dominio::asiento::Asiento;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::estado_asiento::EstadoAsiento;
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evento {
    id: u32,
    nombre: String,
    asientos: Vec<Asiento>,
    /// Asientos (ordenados por id) de cada pedido que tiene reserva o compra en curso.
    pedidos: HashMap<PedidoId, Vec<u32>>,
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
            asientos,
            pedidos: HashMap::new(),
        })
    }

    /// Identificador numérico del evento.
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Nombre descriptivo del evento.
    pub fn nombre(&self) -> &str {
        &self.nombre
    }

    /// Devuelve el asiento con ese id, o `None` si no existe en el evento.
    pub fn asiento(&self, id: u32) -> Option<&Asiento> {
        self.posicion(id).and_then(|pos| self.asientos.get(pos))
    }

    /// Cuenta los asientos como `(libres, reservados, vendidos)` en el instante `ahora`.
    ///
    /// Una reserva vencida se cuenta como libre. La suma siempre da el total de asientos.
    pub fn contar_por_estado(&self, ahora: u64) -> (usize, usize, usize) {
        let mut libres = 0;
        let mut reservados = 0;
        let mut vendidos = 0;
        for asiento in &self.asientos {
            match asiento.estado() {
                EstadoAsiento::Vendido { .. } => vendidos += 1,
                _ if asiento.esta_libre(ahora) => libres += 1,
                _ => reservados += 1,
            }
        }
        (libres, reservados, vendidos)
    }

    /// Resume la disponibilidad del evento en el instante `ahora`.
    ///
    /// Recorre los asientos una sola vez (ver [`Evento::contar_por_estado`]), así que el
    /// resumen es una foto consistente: `libres + reservados + vendidos == total`.
    ///
    /// `ingresados` es la cantidad de entradas ya usadas en un molinete. El evento no la
    /// conoce (los tickets no viven acá), así que la aporta quien los administra.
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
        }
    }

    /// Sugiere `n` asientos para una compra en el instante `ahora`, sin reservar nada.
    ///
    /// Un asiento está libre si es `Libre` o tiene una reserva vencida
    /// (`vence <= ahora`). Reglas, en orden:
    ///
    /// 1. **Contiguos:** `n` asientos libres en columnas consecutivas de la misma
    ///    fila. Si hay varias opciones se elige la de menor fila y, dentro de ella,
    ///    la de menor columna (el último asiento de una fila y el primero de la
    ///    siguiente no son contiguos). Se devuelve como [`TipoSugerencia::Contigua`].
    /// 2. **Fallback:** si no existe tal racha, los primeros `n` asientos libres
    ///    del recinto en orden de id, como [`TipoSugerencia::NoContigua`].
    ///
    /// Falla con [`ErrorReserva::CantidadInvalida`] si `n` es 0, y con
    /// [`ErrorReserva::SinDisponibilidad`] si hay menos de `n` asientos libres.
    pub fn sugerir_asientos(&self, n: usize, ahora: u64) -> Result<Sugerencia, ErrorReserva> {
        if n == 0 {
            return Err(ErrorReserva::CantidadInvalida);
        }

        if let Some(asientos) = self.buscar_racha(n, ahora) {
            return Ok(Sugerencia {
                asientos,
                tipo: TipoSugerencia::Contigua,
            });
        }

        let asientos: Vec<u32> = self
            .asientos
            .iter()
            .filter(|a| a.esta_libre(ahora))
            .map(|a| a.id)
            .take(n)
            .collect();
        if asientos.len() == n {
            Ok(Sugerencia {
                asientos,
                tipo: TipoSugerencia::NoContigua,
            })
        } else {
            Err(ErrorReserva::SinDisponibilidad(n))
        }
    }

    /// Reserva los asientos para `pedido` hasta `ahora + ttl_ms` y devuelve el instante de vencimiento.
    ///
    /// Es todo o nada: primero se valida todo sin modificar nada
    /// (`validar_reserva`, que recibe `&self`) y recién después se aplica. Un asiento con
    /// reserva vencida se puede tomar; en ese caso se desaloja el pedido anterior completo.
    ///
    /// Es idempotente por `pedido`: repetir la misma solicitud mientras la reserva
    /// está vigente devuelve el mismo vencimiento, sin extenderlo.
    ///
    /// Una vez validada, solo puede fallar con un error `*Inconsistente`, que
    /// indica una invariante rota del índice interno y no un rechazo de negocio.
    pub fn reservar(
        &mut self,
        pedido: PedidoId,
        asientos_ids: &[u32],
        ahora: u64,
        ttl_ms: u64,
    ) -> Result<u64, ErrorReserva> {
        let ordenados = Self::ordenar_solicitud(asientos_ids)?;
        if let Some(vence) = self.validar_reserva(pedido, &ordenados, ahora)? {
            return Ok(vence);
        }

        // Validado: desde acá se aplica.
        // Descarta la reserva vencida del propio pedido, si la tenía.
        self.liberar_pedido(pedido)?;

        let mut desalojados = Vec::new();
        for &id in &ordenados {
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

        let vence = ahora.saturating_add(ttl_ms);
        for &id in &ordenados {
            self.transicionar(id, EstadoAsiento::Reservado { pedido, vence })?;
        }
        self.pedidos.insert(pedido, ordenados);
        Ok(vence)
    }

    /// Confirma la compra de `pedido`, pasando sus asientos a `Vendido`, y los devuelve.
    ///
    /// Vencimiento perezoso: se acepta aunque `vence` ya haya pasado, siempre que
    /// los asientos sigan a nombre del pedido. Es idempotente: confirmar un pedido
    /// ya confirmado devuelve sus asientos sin cambiar nada.
    pub fn confirmar(&mut self, pedido: PedidoId) -> Result<Vec<u32>, ErrorReserva> {
        let ya_vendido = match self.estado_pedido(pedido)? {
            Some(EstadoAsiento::Vendido { .. }) => true,
            Some(_) => false,
            None => return Err(ErrorReserva::ReservaNoVigente(pedido)),
        };

        let ids = self
            .pedidos
            .get(&pedido)
            .cloned()
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))?;
        if !ya_vendido {
            for &id in &ids {
                self.transicionar(id, EstadoAsiento::Vendido { pedido })?;
            }
        }
        Ok(ids)
    }

    /// Libera la reserva de `pedido`, devolviendo sus asientos a `Libre`.
    ///
    /// Es idempotente: liberar un pedido sin reserva no hace nada. Un pedido ya
    /// confirmado no se puede liberar.
    pub fn liberar(&mut self, pedido: PedidoId) -> Result<(), ErrorReserva> {
        if matches!(
            self.estado_pedido(pedido)?,
            Some(EstadoAsiento::Vendido { .. })
        ) {
            return Err(ErrorReserva::PedidoYaConfirmado(pedido));
        }
        self.liberar_pedido(pedido)?;
        Ok(())
    }

    /// Libera todas las reservas vencidas en `ahora` y devuelve cuántos asientos se liberaron.
    pub fn liberar_vencidos(&mut self, ahora: u64) -> Result<usize, ErrorReserva> {
        let mut vencidos = Vec::new();
        for &pedido in self.pedidos.keys() {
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

    /// Primera racha de `n` asientos libres consecutivos de una misma fila, si existe.
    ///
    /// Recorre los asientos una sola vez (están ordenados por fila y columna) y
    /// reinicia la racha al cambiar de fila o al encontrar un asiento ocupado.
    fn buscar_racha(&self, n: usize, ahora: u64) -> Option<Vec<u32>> {
        // Una racha nunca supera el total de asientos: evita reservar memoria de más con `n` enorme.
        let mut racha = Vec::with_capacity(n.min(self.asientos.len()));
        let mut fila_actual = 0;
        for asiento in &self.asientos {
            if asiento.fila != fila_actual {
                racha.clear();
                fila_actual = asiento.fila;
            }
            if asiento.esta_libre(ahora) {
                racha.push(asiento.id);
                if racha.len() == n {
                    return Some(racha);
                }
            } else {
                racha.clear();
            }
        }
        None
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
    ///
    /// Devuelve `Ok(Some(vence))` si `pedido` ya tiene vigente exactamente esa
    /// reserva (caso idempotente, nada que aplicar) y `Ok(None)` si la reserva
    /// puede aplicarse. Los asientos con reserva vencida, incluidos los del propio
    /// pedido, cuentan como disponibles.
    fn validar_reserva(
        &self,
        pedido: PedidoId,
        ordenados: &[u32],
        ahora: u64,
    ) -> Result<Option<u64>, ErrorReserva> {
        let asientos = ordenados
            .iter()
            .map(|&id| self.asiento(id).ok_or(ErrorReserva::AsientoInexistente(id)))
            .collect::<Result<Vec<_>, _>>()?;

        match self.estado_pedido(pedido)? {
            Some(EstadoAsiento::Vendido { .. }) => {
                return Err(ErrorReserva::PedidoYaConfirmado(pedido));
            }
            Some(EstadoAsiento::Reservado { vence, .. }) if *vence > ahora => {
                let mismo_conjunto = self
                    .pedidos
                    .get(&pedido)
                    .is_some_and(|ids| ids.as_slice() == ordenados);
                return if mismo_conjunto {
                    Ok(Some(*vence))
                } else {
                    Err(ErrorReserva::PedidoConOtroConjunto(pedido))
                };
            }
            _ => {}
        }

        if let Some(ocupado) = asientos.iter().find(|a| !a.esta_libre(ahora)) {
            return Err(ErrorReserva::AsientoNoDisponible(ocupado.id));
        }
        Ok(None)
    }

    /// Posición en el vector de un asiento a partir de su id (1..N), si existe.
    fn posicion(&self, id: u32) -> Option<usize> {
        (id as usize)
            .checked_sub(1)
            .filter(|&pos| pos < self.asientos.len())
    }

    /// Asiento referenciado por el índice de pedidos; si no existe, el índice está roto.
    fn asiento_indexado(&self, id: u32) -> Result<&Asiento, ErrorReserva> {
        self.asiento(id)
            .ok_or(ErrorReserva::AsientoInconsistente(id))
    }

    /// Estado compartido por los asientos de un pedido (se toma el del primero).
    ///
    /// Devuelve `Ok(None)` si el pedido no figura en el índice. Falla si el índice
    /// no concuerda con los asientos: lista vacía, asiento inexistente o `Libre`.
    fn estado_pedido(&self, pedido: PedidoId) -> Result<Option<&EstadoAsiento>, ErrorReserva> {
        let Some(ids) = self.pedidos.get(&pedido) else {
            return Ok(None);
        };
        let primero = ids
            .first()
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))?;
        match self.asiento_indexado(*primero)?.estado() {
            EstadoAsiento::Libre => Err(ErrorReserva::PedidoInconsistente(pedido)),
            estado => Ok(Some(estado)),
        }
    }

    /// Devuelve a `Libre` todos los asientos de un pedido y lo olvida. Retorna cuántos liberó.
    ///
    /// El pedido se quita del índice recién cuando todos sus asientos se liberaron.
    fn liberar_pedido(&mut self, pedido: PedidoId) -> Result<usize, ErrorReserva> {
        let Some(ids) = self.pedidos.get(&pedido).cloned() else {
            return Ok(0);
        };
        for &id in &ids {
            self.transicionar(id, EstadoAsiento::Libre)?;
        }
        self.pedidos.remove(&pedido);
        Ok(ids.len())
    }

    /// Único punto por el que cambia el estado de un asiento.
    ///
    /// Acá se enchufarán después el registro en el WAL y la réplica. Falla si el
    /// asiento no existe: quien llama lo obtuvo del índice, así que sería una invariante rota.
    fn transicionar(&mut self, id: u32, nuevo: EstadoAsiento) -> Result<(), ErrorReserva> {
        let asiento = self
            .posicion(id)
            .and_then(|pos| self.asientos.get_mut(pos))
            .ok_or(ErrorReserva::AsientoInconsistente(id))?;
        asiento.estado = nuevo;
        Ok(())
    }
}
