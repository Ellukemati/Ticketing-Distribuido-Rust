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
    precio_asiento: u64,
    asientos: Vec<Asiento>,
    /// Asientos (ordenados por id) de cada reserva temporal en vuelo (aún sin confirmar ni liberar).
    reservas_activas: HashMap<PedidoId, Vec<u32>>,
    /// Cantidad de asientos vendidos, mantenida en $O(1)$ para acelerar `contar_por_estado`.
    vendidos: usize,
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

    /// Devuelve el asiento con ese id, o `None` si no existe en el evento.
    pub fn asiento(&self, id: u32) -> Option<&Asiento> {
        self.posicion(id).and_then(|pos| self.asientos.get(pos))
    }

    /// Cuenta los asientos como `(libres, reservados, vendidos)` en el instante `ahora`.
    ///
    /// Una reserva vencida se cuenta como libre. La suma siempre da el total de asientos.
    /// Complejidad $O(|\text{reservas\_activas}|)$: solo recorre las reservas temporales en vuelo,
    /// independiente de la cantidad de asientos del estadio o de las ventas ya confirmadas.
    pub fn contar_por_estado(&self, ahora: u64) -> (usize, usize, usize) {
        let mut reservados = 0usize;
        for ids in self.reservas_activas.values() {
            if let Some(&primero) = ids.first() {
                if let Some(asiento) = self.asiento(primero) {
                    if let EstadoAsiento::Reservado { vence, .. } = asiento.estado() {
                        if *vence > ahora {
                            reservados += ids.len();
                        }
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
            precio_asiento: self.precio_asiento,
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
        if n > self.asientos.len() {
            return Err(ErrorReserva::SinDisponibilidad(n));
        }

        // Una sola pasada $O(N)$: detecta la primera racha contigua de largo `n` sin alocar
        // hasta confirmarla, y a la vez junta hasta `n` libres para el fallback no contiguo.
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
    ///
    /// Es todo o nada: primero se valida todo sin modificar nada
    /// (`validar_reserva`, que recibe `&self`) y recién después se aplica. Un asiento con
    /// reserva vencida se puede tomar; en ese caso se desaloja el pedido anterior completo.
    ///
    /// Mientras la reserva del `pedido` está vigente, repetir la misma solicitud devuelve el
    /// mismo vencimiento sin extenderlo. Los pedidos ya confirmados no se conservan en el
    /// índice: intentar reservar de nuevo sus asientos falla con [`ErrorReserva::AsientoNoDisponible`].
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
        self.reservas_activas.insert(pedido, ordenados);
        Ok(vence)
    }

    /// Confirma la compra de `pedido`, pasando sus asientos a `Vendido`, lo quita de las reservas
    /// activas y devuelve sus asientos.
    ///
    /// Vencimiento perezoso: se acepta aunque `vence` ya haya pasado, siempre que
    /// los asientos sigan a nombre del pedido. Una vez confirmada, la reserva se cierra y se
    /// elimina del índice (no se conserva el historial de pedidos vendidos); intentar confirmar
    /// de nuevo falla con [`ErrorReserva::ReservaNoVigente`].
    pub fn confirmar(&mut self, pedido: PedidoId) -> Result<Vec<u32>, ErrorReserva> {
        if self.estado_pedido(pedido)?.is_none() {
            return Err(ErrorReserva::ReservaNoVigente(pedido));
        }

        let ids = self
            .reservas_activas
            .get(&pedido)
            .cloned()
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))?;
        for &id in &ids {
            self.transicionar(id, EstadoAsiento::Vendido { pedido })?;
        }
        self.vendidos += ids.len();
        self.reservas_activas.remove(&pedido);
        Ok(ids)
    }

    /// Libera la reserva activa de `pedido`, devolviendo sus asientos a `Libre`.
    ///
    /// Si el pedido no tiene una reserva activa (nunca existió, ya fue liberado o ya se
    /// confirmó), no hace nada y devuelve `Ok(())` sin alterar asientos vendidos.
    pub fn liberar(&mut self, pedido: PedidoId) -> Result<(), ErrorReserva> {
        if self.estado_pedido(pedido)?.is_none() {
            return Ok(());
        }
        self.liberar_pedido(pedido)?;
        Ok(())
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
    /// reserva (nada que aplicar) y `Ok(None)` si la reserva puede aplicarse.
    /// Los asientos con reserva vencida, incluidos los del propio pedido, cuentan
    /// como disponibles.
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

        if let Some(EstadoAsiento::Reservado { vence, .. }) = self.estado_pedido(pedido)? {
            if *vence > ahora {
                let mismo_conjunto = self
                    .reservas_activas
                    .get(&pedido)
                    .is_some_and(|ids| ids.as_slice() == ordenados);
                return if mismo_conjunto {
                    Ok(Some(*vence))
                } else {
                    Err(ErrorReserva::PedidoConOtroConjunto(pedido))
                };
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
    ///
    /// Devuelve `Ok(None)` si el pedido no figura en `reservas_activas`. Falla si el índice
    /// no concuerda con los asientos: lista vacía, asiento inexistente o estado distinto de
    /// `Reservado`.
    fn estado_pedido(&self, pedido: PedidoId) -> Result<Option<&EstadoAsiento>, ErrorReserva> {
        let Some(ids) = self.reservas_activas.get(&pedido) else {
            return Ok(None);
        };
        let primero = ids
            .first()
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))?;
        match self.asiento_indexado(*primero)?.estado() {
            estado @ EstadoAsiento::Reservado { .. } => Ok(Some(estado)),
            _ => Err(ErrorReserva::PedidoInconsistente(pedido)),
        }
    }

    /// Devuelve a `Libre` todos los asientos de una reserva activa y la olvida. Retorna cuántos liberó.
    ///
    /// El pedido se quita del índice recién cuando todos sus asientos se liberaron.
    fn liberar_pedido(&mut self, pedido: PedidoId) -> Result<usize, ErrorReserva> {
        let Some(ids) = self.reservas_activas.get(&pedido).cloned() else {
            return Ok(0);
        };
        for &id in &ids {
            self.transicionar(id, EstadoAsiento::Libre)?;
        }
        self.reservas_activas.remove(&pedido);
        Ok(ids.len())
    }

    /// Único punto por el que cambia el estado de un asiento.
    ///
    /// Falla si el asiento no existe: quien llama lo obtuvo del índice, así que sería una
    /// invariante rota.
    fn transicionar(&mut self, id: u32, nuevo: EstadoAsiento) -> Result<(), ErrorReserva> {
        let asiento = self
            .posicion(id)
            .and_then(|pos| self.asientos.get_mut(pos))
            .ok_or(ErrorReserva::AsientoInconsistente(id))?;
        asiento.estado = nuevo;
        Ok(())
    }
}
