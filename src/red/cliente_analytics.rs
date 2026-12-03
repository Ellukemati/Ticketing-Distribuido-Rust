//! Cliente de consola de la API de analytics del nodo backend.

use crate::protocolo::{AnalyticsResponseJson, RespuestaServidor, SolicitudCliente};
use crate::red::pedido_al_lider::pedir_al_lider;
use std::time::Duration;

/// Consulta las métricas en vivo de ventas e ingresos que expone un nodo backend.
///
/// Cada consulta abre su propia conexión: es una operación por línea de comandos que se repite
/// cada tanto, y así un nodo que se reinicia entre dos consultas no deja una conexión rota.
/// Si el nodo consultado es una réplica, la consulta sigue la redirección al líder y se queda
/// con su dirección para las consultas siguientes.
///
/// Si el nodo que tenía memorizado deja de responder (por ejemplo, porque era el líder y cayó),
/// prueba con los demás nodos que conoce (ver [`con_alternativas`](Self::con_alternativas)) y
/// vuelve a seguir al líder desde ahí. Si todavía no hay líder elegido, falla y la terminal
/// reintenta en la próxima consulta.
pub struct ClienteAnalytics {
    direccion: String,
    alternativas: Vec<String>,
    timeout: Duration,
}

impl ClienteAnalytics {
    /// Crea un cliente que consulta al nodo en `direccion` (`host:puerto`).
    ///
    /// El `timeout` se aplica a cada paso: conectar, enviar y esperar la respuesta.
    pub fn nuevo(direccion: impl Into<String>, timeout: Duration) -> Self {
        Self {
            direccion: direccion.into(),
            alternativas: Vec::new(),
            timeout,
        }
    }

    /// Agrega los otros nodos del cluster, a los que se recurre si el nodo actual no responde.
    ///
    /// Sin ellos, un cliente que memorizó al líder y lo ve caer insistiría con esa dirección para
    /// siempre, aunque el cluster ya hubiera elegido a otro.
    pub fn con_alternativas(mut self, alternativas: Vec<String>) -> Self {
        self.alternativas = alternativas;
        self
    }

    /// Dirección del nodo al que se consulta ahora (cambia si hubo una redirección).
    pub fn direccion(&self) -> &str {
        &self.direccion
    }

    /// Pide las métricas actuales.
    ///
    /// Empieza por el nodo que tiene memorizado y, si no responde, sigue con los demás. Falla, con
    /// un mensaje, si ninguno responde. Si un nodo contesta `NoSoyLider` con la dirección del
    /// líder, consulta al líder.
    pub fn consultar(&mut self) -> Result<AnalyticsResponseJson, String> {
        let mut candidatos = vec![self.direccion.clone()];
        for alternativa in &self.alternativas {
            if !candidatos.contains(alternativa) {
                candidatos.push(alternativa.clone());
            }
        }

        let mut errores = Vec::new();
        for candidato in candidatos {
            match self.consultar_desde(&candidato) {
                Ok(analytics) => return Ok(analytics),
                Err(error) => errores.push(error),
            }
        }
        Err(error_mas_informativo(errores))
    }

    /// Consulta empezando por el nodo `desde`; si lo logra, se queda con el nodo que respondió.
    fn consultar_desde(&mut self, desde: &str) -> Result<AnalyticsResponseJson, String> {
        let (respuesta, destino) =
            pedir_al_lider(desde, self.timeout, &SolicitudCliente::ConsultarAnalytics)?;
        self.direccion = destino;
        match respuesta {
            RespuestaServidor::Analytics(analytics) => Ok(analytics),
            RespuestaServidor::Error { mensaje } => {
                Err(format!("El nodo respondió un error: {mensaje}"))
            }
            otra => Err(format!("Respuesta inesperada del nodo: {otra:?}")),
        }
    }

    /// Arma el texto para mostrar en consola las métricas recibidas.
    pub fn formatear(analytics: &AnalyticsResponseJson) -> String {
        let mut texto = String::new();
        for evento in &analytics.eventos {
            texto.push_str(&format!(
                "Evento #{} - {}\n\
                 \x20 Asientos:    {} en total | {} libres | {} reservados | {} vendidos\n\
                 \x20 Ingreso:     {} ingresados | {} pendientes de ingreso\n\
                 \x20 Recaudación: ${}\n",
                evento.evento_id,
                evento.nombre,
                evento.asientos_totales,
                evento.asientos_libres,
                evento.asientos_reservados,
                evento.entradas_vendidas,
                evento.ingresados,
                evento.pendientes_de_ingreso,
                evento.recaudacion,
            ));
        }
        let compras = &analytics.compras;
        texto.push_str(&format!(
            "Compras de este nodo (desde que arrancó):\n\
             \x20 Cobros: {} aprobados | {} rechazados | {} inciertos\n\
             \x20 Ventas: {} confirmadas | {} entradas | ${}\n",
            compras.cobros_aprobados,
            compras.cobros_rechazados,
            compras.cobros_inciertos,
            compras.ventas_confirmadas,
            compras.entradas_vendidas,
            compras.recaudacion,
        ));
        if let Some(edad_ms) = analytics.edad_ms {
            texto.push_str(&format!("Foto del inventario: hace {edad_ms} ms\n"));
        }
        texto
    }
}

/// De los errores de todos los nodos probados, el que más ayuda a entender qué pasa.
///
/// Si algún nodo está vivo pero todavía no conoce al líder, hay una elección en curso, y eso
/// explica mejor la situación que "no se pudo conectar" con un nodo caído.
fn error_mas_informativo(errores: Vec<String>) -> String {
    errores
        .iter()
        .find(|error| error.contains("elección en curso"))
        .or_else(|| errores.first())
        .cloned()
        .unwrap_or_else(|| String::from("No hay ningún nodo al que consultar"))
}
