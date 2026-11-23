//! Escenarios que reproduce el cliente de carga.

/// Qué hacen a la vez todos los clientes de una prueba de carga.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EscenarioCarga {
    /// Todos intentan comprar los mismos asientos. Solo un cliente puede lograrlo.
    MismaEntrada,
    /// Todos presentan el mismo ticket en un molinete. Solo uno puede entrar.
    TicketRepetido,
    /// Cada cliente compra un asiento distinto: la carga normal de un evento muy pedido.
    ComprasDistintas,
}

impl EscenarioCarga {
    /// Interpreta el texto de la línea de comandos.
    pub fn desde_texto(texto: &str) -> Result<Self, String> {
        match texto {
            "misma-entrada" => Ok(Self::MismaEntrada),
            "ticket-repetido" => Ok(Self::TicketRepetido),
            "compras-distintas" => Ok(Self::ComprasDistintas),
            otro => Err(format!(
                "escenario desconocido: {otro} (se esperaba misma-entrada, ticket-repetido o \
                 compras-distintas)"
            )),
        }
    }

    /// Nombre con el que se indica en la línea de comandos.
    pub fn nombre(&self) -> &'static str {
        match self {
            Self::MismaEntrada => "misma-entrada",
            Self::TicketRepetido => "ticket-repetido",
            Self::ComprasDistintas => "compras-distintas",
        }
    }

    /// Descripción para mostrar al correrlo.
    pub fn descripcion(&self) -> &'static str {
        match self {
            Self::MismaEntrada => "todos los clientes compran los MISMOS asientos",
            Self::TicketRepetido => "todos los molinetes presentan el MISMO ticket",
            Self::ComprasDistintas => "cada cliente compra un asiento DISTINTO",
        }
    }

    /// La garantía que se verifica cuando los clientes compiten por un mismo recurso.
    pub fn garantia(&self) -> &'static str {
        match self {
            Self::MismaEntrada => "sin sobreventa",
            Self::TicketRepetido => "sin reingresos",
            Self::ComprasDistintas => "sin errores",
        }
    }

    /// Cuántos clientes pueden salir bien como máximo, o `None` si no hay tope.
    ///
    /// Cuando comparten un recurso (los asientos, el ticket), si más de uno lo logra el sistema
    /// vendió dos veces la misma entrada o dejó entrar dos veces con el mismo ticket.
    pub fn maximo_de_exitos(&self) -> Option<usize> {
        match self {
            Self::MismaEntrada | Self::TicketRepetido => Some(1),
            Self::ComprasDistintas => None,
        }
    }
}
