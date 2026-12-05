//! Configuración del listener TCP del nodo backend.

use crate::cluster::nodo_par::NodoPar;
use crate::constantes::{
    CACHE_ANALYTICS_MS_DEFAULT, DIR_DATOS_DEFAULT, EVENTO_DEFAULT_ASIENTOS_POR_FILA,
    EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID, EVENTO_DEFAULT_NOMBRE, FACTOR_REPLICACION_DEFAULT,
    HOST_LOCAL_LOOPBACK, PUERTO_MOCK_MAIL_DEFAULT, PUERTO_MOCK_PAGOS_DEFAULT,
    PUERTO_NODO_BACKEND_DEFAULT, RUTA_CONFIGURACION_DEFAULT, TIMEOUT_COBRO_MS_DEFAULT,
    TIMEOUT_MAIL_MS_DEFAULT, TTL_RESERVA_SEGUNDOS_DEFAULT,
};
use crate::dominio::Evento;
use ini::Ini;
use std::path::Path;

/// Parámetros de red con los que inicia el nodo backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigRed {
    /// Identificador único del nodo backend local dentro del cluster.
    pub id_nodo: u32,
    /// Puerto TCP de escucha para ventas, molinetes y demás clientes externos.
    pub puerto_clientes: u16,
    /// Duración de una reserva temporal antes de liberarse automáticamente.
    pub ttl_reserva_segundos: u64,
    /// Tiempo de vida en milisegundos de la foto cacheada de analytics y cartelera (`0` la desactiva).
    pub cache_analytics_ms: u64,
    /// Nodos configurados para formar parte del cluster, incluido el nodo local.
    pub nodos_cluster: Vec<NodoPar>,
    /// Factor de replicación por evento en modo sharding (`R`, efectivo = `min(R, N)`).
    pub factor_replicacion: usize,
    /// Eventos de la cartelera que el nodo ofrece al arrancar.
    pub eventos: Vec<Evento>,
    /// Si es `false`, las compras no se cobran: se confirman en el acto.
    pub cobrar: bool,
    /// Dirección `host:puerto` del procesador de pagos.
    pub direccion_pagos: String,
    /// Tiempo máximo, en milisegundos, que se espera cada paso de un cobro.
    pub timeout_cobro_ms: u64,
    /// Si es `false`, las compras confirmadas no mandan mail al comprador.
    pub enviar_mails: bool,
    /// Dirección `host:puerto` del servicio de mail.
    pub direccion_mail: String,
    /// Tiempo máximo, en milisegundos, que se espera cada paso de un envío de mail.
    pub timeout_mail_ms: u64,
    /// Si es `false`, el estado vive solo en memoria: no se escribe ni se recupera el WAL.
    pub usar_wal: bool,
    /// Directorio base de los datos; el WAL de cada nodo queda en `{dir_datos}/nodo_{id}/`.
    pub dir_datos: String,
    /// Si es `false`, las compras no se anotan en los logs de los reportes impositivos.
    pub registrar_batch: bool,
    /// Si es `true`, el nodo muestra por consola las peticiones que atiende.
    pub trazar_peticiones: bool,
    /// Si es `true`, la traza muestra una línea por cada petición, sin plegar las ráfagas.
    pub trazar_todo: bool,
}

impl Default for ConfigRed {
    fn default() -> Self {
        Self {
            id_nodo: 1,
            puerto_clientes: PUERTO_NODO_BACKEND_DEFAULT,
            ttl_reserva_segundos: TTL_RESERVA_SEGUNDOS_DEFAULT,
            cache_analytics_ms: CACHE_ANALYTICS_MS_DEFAULT,
            nodos_cluster: Vec::new(),
            factor_replicacion: FACTOR_REPLICACION_DEFAULT,
            eventos: vec![Self::evento_default()],
            cobrar: true,
            direccion_pagos: format!("{HOST_LOCAL_LOOPBACK}:{PUERTO_MOCK_PAGOS_DEFAULT}"),
            timeout_cobro_ms: TIMEOUT_COBRO_MS_DEFAULT,
            enviar_mails: true,
            direccion_mail: format!("{HOST_LOCAL_LOOPBACK}:{PUERTO_MOCK_MAIL_DEFAULT}"),
            timeout_mail_ms: TIMEOUT_MAIL_MS_DEFAULT,
            usar_wal: true,
            dir_datos: String::from(DIR_DATOS_DEFAULT),
            registrar_batch: true,
            trazar_peticiones: false,
            trazar_todo: false,
        }
    }
}

impl ConfigRed {
    /// Lee el archivo INI para el nodo indicado y carga sus pares de cluster.
    pub fn desde_archivo_para_nodo(ruta: impl AsRef<Path>, id_nodo: u32) -> Result<Self, String> {
        let ruta = ruta.as_ref();
        let ini = Ini::load_from_file(ruta)
            .map_err(|error| format!("No se pudo leer '{}': {error}", ruta.display()))?;
        let seccion = ini
            .section(Some("nodo_backend"))
            .ok_or_else(|| format!("Falta la sección [nodo_backend] en '{}'", ruta.display()))?;
        let mut config = Self {
            id_nodo,
            ..Self::default()
        };

        if let Some(valor) = seccion.get("puerto_clientes") {
            config.puerto_clientes = valor.parse().map_err(|error| {
                format!("puerto_clientes inválido en '{}': {error}", ruta.display())
            })?;
        }
        if let Some(valor) = seccion.get("ttl_reserva_segundos") {
            config.ttl_reserva_segundos = valor.parse().map_err(|error| {
                format!(
                    "ttl_reserva_segundos inválido en '{}': {error}",
                    ruta.display()
                )
            })?;
        }
        if let Some(valor) = seccion.get("cache_analytics_ms") {
            config.cache_analytics_ms = valor.parse().map_err(|error| {
                format!(
                    "cache_analytics_ms inválido en '{}': {error}",
                    ruta.display()
                )
            })?;
        }
        if let Some(valor) = seccion.get("timeout_cobro_ms") {
            config.timeout_cobro_ms = valor.parse().map_err(|error| {
                format!("timeout_cobro_ms inválido en '{}': {error}", ruta.display())
            })?;
        }
        if let Some(valor) = seccion.get("dir_datos") {
            config.dir_datos = valor.to_owned();
        }
        if let Some(valor) = seccion.get("timeout_mail_ms") {
            config.timeout_mail_ms = valor.parse().map_err(|error| {
                format!("timeout_mail_ms inválido en '{}': {error}", ruta.display())
            })?;
        }
        if let Some(mail) = ini.section(Some("servidor_mail")) {
            let host = mail.get("host").unwrap_or(HOST_LOCAL_LOOPBACK);
            let puerto: u16 = match mail.get("puerto") {
                Some(valor) => valor.parse().map_err(|error| {
                    format!(
                        "puerto inválido en [servidor_mail] de '{}': {error}",
                        ruta.display()
                    )
                })?,
                None => PUERTO_MOCK_MAIL_DEFAULT,
            };
            config.direccion_mail = format!("{host}:{puerto}");
        }
        if let Some(pagos) = ini.section(Some("servidor_pagos")) {
            let host = pagos.get("host").unwrap_or(HOST_LOCAL_LOOPBACK);
            let puerto: u16 = match pagos.get("puerto") {
                Some(valor) => valor.parse().map_err(|error| {
                    format!(
                        "puerto inválido en [servidor_pagos] de '{}': {error}",
                        ruta.display()
                    )
                })?,
                None => PUERTO_MOCK_PAGOS_DEFAULT,
            };
            config.direccion_pagos = format!("{host}:{puerto}");
        }

        config.nodos_cluster = Self::leer_nodos_cluster(&ini, ruta)?;
        if let Some(cluster) = ini.section(Some("cluster")) {
            if let Some(valor) = cluster.get("factor_replicacion") {
                config.factor_replicacion = valor.parse().map_err(|error| {
                    format!(
                        "factor_replicacion inválido en [cluster] de '{}': {error}",
                        ruta.display()
                    )
                })?;
                if config.factor_replicacion == 0 {
                    return Err(format!(
                        "factor_replicacion debe ser al menos 1 en '{}'",
                        ruta.display()
                    ));
                }
            }
        }
        if !config.nodos_cluster.is_empty() {
            let nodo_local = config
                .nodos_cluster
                .iter()
                .find(|nodo| nodo.id == id_nodo)
                .ok_or_else(|| format!("El nodo #{id_nodo} no figura en la sección [cluster]"))?;
            config.puerto_clientes = nodo_local.puerto_clientes;
        }
        config.eventos = Self::leer_eventos_cartelera(&ini, ruta)?;

        Ok(config)
    }

    /// Evento precargado cuando el INI no define `[cartelera]`.
    fn evento_default() -> Evento {
        Evento::nuevo(
            EVENTO_DEFAULT_ID,
            EVENTO_DEFAULT_NOMBRE,
            EVENTO_DEFAULT_FILAS,
            EVENTO_DEFAULT_ASIENTOS_POR_FILA,
        )
        .expect("El evento default de las constantes es válido")
    }

    /// Lee solo los nodos de la sección `[cluster]` de un archivo INI sin asumir un ID de nodo fijo.
    pub fn nodos_cluster_desde_archivo(ruta: impl AsRef<Path>) -> Result<Vec<NodoPar>, String> {
        let ruta = ruta.as_ref();
        let ini = Ini::load_from_file(ruta)
            .map_err(|error| format!("No se pudo leer '{}': {error}", ruta.display()))?;
        Self::leer_nodos_cluster(&ini, ruta)
    }

    /// Lee `config.ini` o la ruta indicada por `--config`, y luego aplica los argumentos CLI.
    ///
    /// Los argumentos `--id`, `--puerto`, `--ttl-reserva-segundos`, `--cache-analytics-ms`,
    /// `--pagos`, `--timeout-cobro-ms`, `--sin-pagos`, `--mail`, `--timeout-mail-ms`, `--sin-mail`,
    /// `--dir-datos`, `--sin-wal`, `--sin-batch`, `--trazar` y `--trazar-todo` tienen prioridad sobre el archivo INI.
    pub fn desde_argumentos(args: &[String]) -> Result<Self, String> {
        let ruta = Self::ruta_configuracion(args)?;
        let id_nodo = Self::id_nodo_argumentos(args)?;
        let mut config = Self::desde_archivo_para_nodo(ruta, id_nodo)?;
        config.aplicar_argumentos(args)?;
        Ok(config)
    }

    fn ruta_configuracion(args: &[String]) -> Result<&str, String> {
        let mut indice = 1;
        let mut ruta = RUTA_CONFIGURACION_DEFAULT;

        while indice < args.len() {
            if args[indice] == "--config" {
                ruta = args
                    .get(indice + 1)
                    .ok_or_else(|| String::from("Falta la ruta luego de --config"))?;
                indice += 2;
            } else {
                indice += 1;
            }
        }

        Ok(ruta)
    }

    fn id_nodo_argumentos(args: &[String]) -> Result<u32, String> {
        let mut indice = 1;
        let mut id_nodo = Self::default().id_nodo;

        while indice < args.len() {
            if args[indice] == "--id" {
                id_nodo = Self::valor_argumento(args, indice, "--id")?
                    .parse()
                    .map_err(|error| format!("Valor inválido para --id: {error}"))?;
                indice += 2;
            } else {
                indice += 1;
            }
        }

        Ok(id_nodo)
    }

    fn leer_nodos_cluster(ini: &Ini, ruta: &Path) -> Result<Vec<NodoPar>, String> {
        let Some(cluster) = ini.section(Some("cluster")) else {
            return Ok(Vec::new());
        };
        let nodos = cluster
            .get("nodos")
            .ok_or_else(|| format!("Falta la clave nodos en [cluster] de '{}'", ruta.display()))?;
        let mut resultado = Vec::new();

        for id_texto in nodos.split(',').map(str::trim).filter(|id| !id.is_empty()) {
            let id: u32 = id_texto.parse().map_err(|error| {
                format!(
                    "Identificador de nodo inválido '{id_texto}' en '{}': {error}",
                    ruta.display()
                )
            })?;
            let nombre_seccion = format!("nodo_{id}");
            let nodo = ini.section(Some(&nombre_seccion)).ok_or_else(|| {
                format!(
                    "Falta la sección [{nombre_seccion}] en '{}'",
                    ruta.display()
                )
            })?;
            let host = nodo.get("host").ok_or_else(|| {
                format!("Falta host en [{nombre_seccion}] de '{}'", ruta.display())
            })?;
            let puerto_clientes = nodo
                .get("puerto_clientes")
                .ok_or_else(|| {
                    format!(
                        "Falta puerto_clientes en [{nombre_seccion}] de '{}'",
                        ruta.display()
                    )
                })?
                .parse()
                .map_err(|error| {
                    format!(
                        "puerto_clientes inválido en [{nombre_seccion}] de '{}': {error}",
                        ruta.display()
                    )
                })?;
            let puerto_cluster = nodo
                .get("puerto_cluster")
                .ok_or_else(|| {
                    format!(
                        "Falta puerto_cluster en [{nombre_seccion}] de '{}'",
                        ruta.display()
                    )
                })?
                .parse()
                .map_err(|error| {
                    format!(
                        "puerto_cluster inválido en [{nombre_seccion}] de '{}': {error}",
                        ruta.display()
                    )
                })?;
            resultado.push(NodoPar::nuevo(id, host, puerto_clientes, puerto_cluster));
        }

        if resultado.is_empty() {
            return Err(format!(
                "La clave nodos en [cluster] de '{}' no contiene nodos válidos",
                ruta.display()
            ));
        }

        Ok(resultado)
    }

    /// Lee la cartelera desde `[cartelera]` / `[evento_N]`. Sin sección, usa el evento default.
    fn leer_eventos_cartelera(ini: &Ini, ruta: &Path) -> Result<Vec<Evento>, String> {
        let Some(cartelera) = ini.section(Some("cartelera")) else {
            return Ok(vec![Self::evento_default()]);
        };
        let eventos = cartelera.get("eventos").ok_or_else(|| {
            format!(
                "Falta la clave eventos en [cartelera] de '{}'",
                ruta.display()
            )
        })?;
        let mut resultado = Vec::new();

        for id_texto in eventos
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            let id: u32 = id_texto.parse().map_err(|error| {
                format!(
                    "Identificador de evento inválido '{id_texto}' en '{}': {error}",
                    ruta.display()
                )
            })?;
            let nombre_seccion = format!("evento_{id}");
            let seccion = ini.section(Some(&nombre_seccion)).ok_or_else(|| {
                format!(
                    "Falta la sección [{nombre_seccion}] en '{}'",
                    ruta.display()
                )
            })?;
            let nombre = seccion.get("nombre").ok_or_else(|| {
                format!("Falta nombre en [{nombre_seccion}] de '{}'", ruta.display())
            })?;
            let filas: u32 = seccion
                .get("filas")
                .ok_or_else(|| {
                    format!("Falta filas en [{nombre_seccion}] de '{}'", ruta.display())
                })?
                .parse()
                .map_err(|error| {
                    format!(
                        "filas inválido en [{nombre_seccion}] de '{}': {error}",
                        ruta.display()
                    )
                })?;
            let asientos_por_fila: u32 = seccion
                .get("asientos_por_fila")
                .ok_or_else(|| {
                    format!(
                        "Falta asientos_por_fila en [{nombre_seccion}] de '{}'",
                        ruta.display()
                    )
                })?
                .parse()
                .map_err(|error| {
                    format!(
                        "asientos_por_fila inválido en [{nombre_seccion}] de '{}': {error}",
                        ruta.display()
                    )
                })?;
            let mut evento =
                Evento::nuevo(id, nombre, filas, asientos_por_fila).map_err(|error| {
                    format!(
                        "Evento inválido en [{nombre_seccion}] de '{}': {error}",
                        ruta.display()
                    )
                })?;
            if let Some(precio_texto) = seccion.get("precio") {
                let precio: u64 = precio_texto.parse().map_err(|error| {
                    format!(
                        "precio inválido en [{nombre_seccion}] de '{}': {error}",
                        ruta.display()
                    )
                })?;
                evento = evento.con_precio(precio);
            }
            resultado.push(evento);
        }

        if resultado.is_empty() {
            return Err(format!(
                "La clave eventos en [cartelera] de '{}' no contiene eventos válidos",
                ruta.display()
            ));
        }

        Ok(resultado)
    }

    fn aplicar_argumentos(&mut self, args: &[String]) -> Result<(), String> {
        let mut indice = 1;

        while indice < args.len() {
            match args[indice].as_str() {
                "--config" => {
                    Self::valor_argumento(args, indice, "--config")?;
                    indice += 2;
                }
                "--id" => {
                    let id_nodo: u32 = Self::valor_argumento(args, indice, "--id")?
                        .parse()
                        .map_err(|error| format!("Valor inválido para --id: {error}"))?;
                    if id_nodo != self.id_nodo {
                        return Err(String::from(
                            "El argumento --id debe aparecer una única vez",
                        ));
                    }
                    indice += 2;
                }
                "--puerto" => {
                    self.puerto_clientes = Self::valor_argumento(args, indice, "--puerto")?
                        .parse()
                        .map_err(|error| format!("Valor inválido para --puerto: {error}"))?;
                    if let Some(nodo_local) = self
                        .nodos_cluster
                        .iter_mut()
                        .find(|nodo| nodo.id == self.id_nodo)
                    {
                        nodo_local.puerto_clientes = self.puerto_clientes;
                    }
                    indice += 2;
                }
                "--ttl-reserva-segundos" => {
                    self.ttl_reserva_segundos =
                        Self::valor_argumento(args, indice, "--ttl-reserva-segundos")?
                            .parse()
                            .map_err(|error| {
                                format!("Valor inválido para --ttl-reserva-segundos: {error}")
                            })?;
                    indice += 2;
                }
                "--cache-analytics-ms" => {
                    self.cache_analytics_ms =
                        Self::valor_argumento(args, indice, "--cache-analytics-ms")?
                            .parse()
                            .map_err(|error| {
                                format!("Valor inválido para --cache-analytics-ms: {error}")
                            })?;
                    indice += 2;
                }
                "--pagos" => {
                    self.direccion_pagos =
                        Self::valor_argumento(args, indice, "--pagos")?.to_owned();
                    indice += 2;
                }
                "--timeout-cobro-ms" => {
                    self.timeout_cobro_ms =
                        Self::valor_argumento(args, indice, "--timeout-cobro-ms")?
                            .parse()
                            .map_err(|error| {
                                format!("Valor inválido para --timeout-cobro-ms: {error}")
                            })?;
                    indice += 2;
                }
                "--sin-pagos" => {
                    self.cobrar = false;
                    indice += 1;
                }
                "--mail" => {
                    self.direccion_mail = Self::valor_argumento(args, indice, "--mail")?.to_owned();
                    indice += 2;
                }
                "--timeout-mail-ms" => {
                    self.timeout_mail_ms =
                        Self::valor_argumento(args, indice, "--timeout-mail-ms")?
                            .parse()
                            .map_err(|error| {
                                format!("Valor inválido para --timeout-mail-ms: {error}")
                            })?;
                    indice += 2;
                }
                "--sin-mail" => {
                    self.enviar_mails = false;
                    indice += 1;
                }
                "--dir-datos" => {
                    self.dir_datos = Self::valor_argumento(args, indice, "--dir-datos")?.to_owned();
                    indice += 2;
                }
                "--sin-wal" => {
                    self.usar_wal = false;
                    indice += 1;
                }
                "--sin-batch" => {
                    self.registrar_batch = false;
                    indice += 1;
                }
                "--trazar" => {
                    self.trazar_peticiones = true;
                    indice += 1;
                }
                "--trazar-todo" => {
                    self.trazar_peticiones = true;
                    self.trazar_todo = true;
                    indice += 1;
                }
                "--factor-replicacion" => {
                    let r: usize = Self::valor_argumento(args, indice, "--factor-replicacion")?
                        .parse()
                        .map_err(|error| {
                            format!("Valor inválido para --factor-replicacion: {error}")
                        })?;
                    if r == 0 {
                        return Err(String::from("--factor-replicacion debe ser al menos 1"));
                    }
                    self.factor_replicacion = r;
                    indice += 2;
                }
                argumento if argumento.starts_with("--") => {
                    return Err(format!("Argumento desconocido: {argumento}"));
                }
                argumento => return Err(format!("Argumento posicional no soportado: {argumento}")),
            }
        }

        Ok(())
    }

    fn valor_argumento<'a>(
        args: &'a [String],
        indice: usize,
        nombre: &str,
    ) -> Result<&'a str, String> {
        args.get(indice + 1)
            .map(String::as_str)
            .ok_or_else(|| format!("Falta el valor luego de {nombre}"))
    }
}
