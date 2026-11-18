//! Generador pseudoaleatorio y determinista de secuencias de operaciones.

use super::operacion::Operacion;
use tp_besteffort::dominio::{PedidoId, Ticket};

/// Id de un evento que ningún motor tiene, para provocar `EventoInexistente`.
pub const EVENTO_INEXISTENTE: u32 = 99;

/// Eventos que existen en los motores y en la referencia.
pub const EVENTOS: [u32; 2] = [1, 2];

/// Cantidad de asientos de la grilla de prueba (3 filas de 5).
pub const ASIENTOS: u32 = 15;

/// Cantidad de pedidos distintos: pocos, para que se repitan y haya idempotencia y conflictos.
const PEDIDOS: u64 = 12;

/// Generador lineal congruencial (constantes de Knuth, MMIX), sin crates externos.
///
/// La misma semilla produce siempre la misma secuencia, así que cualquier diferencia entre la
/// referencia y un motor se puede reproducir con la semilla que imprime el test.
pub struct Generador {
    estado: u64,
}

impl Generador {
    /// Crea un generador a partir de `semilla`.
    pub fn nuevo(semilla: u64) -> Self {
        Self { estado: semilla }
    }

    /// Número pseudoaleatorio en `0..tope`. `tope` debe ser mayor que cero.
    fn menor_que(&mut self, tope: u64) -> u64 {
        self.estado = self
            .estado
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        // Los bits altos son los de mejor calidad en un LCG.
        (self.estado >> 33) % tope
    }

    /// Evento elegido: la mayoría de las veces uno que existe, a veces uno inexistente.
    fn evento(&mut self) -> u32 {
        match self.menor_que(20) {
            0..=8 => EVENTOS[0],
            9..=17 => EVENTOS[1],
            _ => EVENTO_INEXISTENTE,
        }
    }

    /// Pedido elegido de un conjunto chico.
    fn pedido(&mut self) -> PedidoId {
        1 + self.menor_que(PEDIDOS)
    }

    /// Conjunto de asientos de 0 a 4 elementos, con ids de 0 a `ASIENTOS + 2`.
    ///
    /// Incluye a propósito pedidos vacíos, asientos inexistentes (0 y los que pasan de la
    /// grilla) y repetidos.
    fn asientos(&mut self) -> Vec<u32> {
        let largo = self.menor_que(5);
        (0..largo)
            .map(|_| self.menor_que(u64::from(ASIENTOS) + 3) as u32)
            .collect()
    }

    /// Cuánto avanza el reloj: casi siempre poco, de vez en cuando más que el TTL.
    fn avance(&mut self) -> u64 {
        if self.menor_que(20) == 0 {
            100_000 + self.menor_que(60_000)
        } else {
            self.menor_que(500)
        }
    }

    /// Ticket para validar: casi siempre uno de una reserva ya pedida (así a veces es válido),
    /// y a veces un texto que no es ningún ticket.
    fn ticket(&mut self, reservas: &[(u32, Vec<u32>, PedidoId)]) -> String {
        let indice = self.menor_que(reservas.len().max(1) as u64) as usize;
        let eleccion = self.menor_que(8) as usize;
        reservas
            .get(indice)
            .filter(|_| self.menor_que(10) != 0)
            .and_then(|(evento, asientos, pedido)| {
                asientos
                    .get(eleccion % asientos.len().max(1))
                    .map(|&asiento| Ticket::emitir(*evento, asiento, *pedido).ticket_id)
            })
            .unwrap_or_else(|| "no-es-un-ticket".to_owned())
    }

    /// Secuencia de `largo` operaciones con el reloj siempre en avance.
    pub fn secuencia(&mut self, largo: usize) -> Vec<Operacion> {
        let mut operaciones = Vec::with_capacity(largo);
        let mut reservas: Vec<(u32, Vec<u32>, PedidoId)> = Vec::new();
        let mut ahora = 0;
        for _ in 0..largo {
            ahora += self.avance();
            let evento = self.evento();
            let operacion = match self.menor_que(100) {
                0..=24 => Operacion::Sugerir {
                    evento,
                    cantidad: self.menor_que(8) as usize,
                    ahora,
                },
                25..=59 => {
                    let asientos = self.asientos();
                    let pedido = self.pedido();
                    reservas.push((evento, asientos.clone(), pedido));
                    Operacion::Reservar {
                        evento,
                        asientos,
                        pedido,
                        ahora,
                    }
                }
                60..=79 => Operacion::Confirmar {
                    evento,
                    pedido: self.pedido(),
                },
                80..=89 => Operacion::Liberar {
                    evento,
                    pedido: self.pedido(),
                },
                _ => Operacion::Validar {
                    evento,
                    ticket_id: self.ticket(&reservas),
                },
            };
            operaciones.push(operacion);
        }
        operaciones
    }
}
