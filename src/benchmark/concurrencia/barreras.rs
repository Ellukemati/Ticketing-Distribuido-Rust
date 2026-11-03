//! Barreras que acotan la ventana medida de una corrida.

use std::sync::Barrier;

/// Las tres barreras que comparten el hilo principal y los hilos de carga.
///
/// 1. `inicio`: nadie empieza hasta que todos estén listos y se haya tomado la primera muestra
///    de recursos.
/// 2. `fin`: cada hilo llega cuando terminó su carga; al cruzarla, la ventana terminó.
/// 3. `salida`: los hilos esperan acá, vivos, mientras el principal toma la segunda muestra.
///    Si salieran antes, `/proc` ya no los listaría y se perdería su consumo.
#[derive(Debug)]
pub struct Barreras {
    /// Se cruza para empezar la carga.
    pub inicio: Barrier,
    /// Se cruza al terminar la carga; marca el fin de la ventana.
    pub fin: Barrier,
    /// Se cruza para salir, después de tomar la muestra final.
    pub salida: Barrier,
}

impl Barreras {
    /// Crea las barreras para `participantes` (los hilos de carga más el principal).
    pub fn nuevo(participantes: usize) -> Self {
        Self {
            inicio: Barrier::new(participantes),
            fin: Barrier::new(participantes),
            salida: Barrier::new(participantes),
        }
    }
}
