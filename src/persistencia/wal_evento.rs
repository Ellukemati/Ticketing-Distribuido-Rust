//! Gestor append-only del archivo WAL dedicado a un único evento.

use crate::constantes::PREFIJO_WAL_EVENTO;
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

/// Archivo Write-Ahead Log (WAL) append-only en formato NDJSON para un evento específico.
///
/// No contiene locks internos: recibe `&mut self` al escribir, de modo que la sincronización
/// por evento la provee [`GestorWal`](crate::persistencia::GestorWal) con un `Mutex` por evento.
pub struct WalEvento {
    evento_id: u32,
    ruta: PathBuf,
    archivo: File,
    ultimo_seq: u64,
    sincronizar_disco: bool,
}

impl WalEvento {
    /// Abre (o crea) el archivo `wal_evento_{evento_id}.jsonl` dentro de `directorio`.
    ///
    /// Si el archivo ya existe, lee sus registros para retomar la numeración monótona de `seq`.
    /// Si una caída previa dejó la última línea truncada, la descarta de forma segura.
    pub fn abrir(directorio: impl AsRef<Path>, evento_id: u32) -> Result<Self, ErrorPersistencia> {
        Self::abrir_con_opciones(directorio, evento_id, true)
    }

    /// Abre (o crea) el archivo WAL permitiendo configurar si cada escritura ejecuta `sync_data`.
    pub fn abrir_con_opciones(
        directorio: impl AsRef<Path>,
        evento_id: u32,
        sincronizar_disco: bool,
    ) -> Result<Self, ErrorPersistencia> {
        let dir = directorio.as_ref();
        fs::create_dir_all(dir)?;
        let ruta = Self::ruta_para_evento(dir, evento_id);

        let ultimo_seq = if ruta.exists() {
            let registros = Self::leer_registros_desde_ruta(&ruta)?;
            registros.last().map_or(0, |r| r.seq)
        } else {
            0
        };

        let archivo = OpenOptions::new().create(true).append(true).open(&ruta)?;

        Ok(Self {
            evento_id,
            ruta,
            archivo,
            ultimo_seq,
            sincronizar_disco,
        })
    }

    /// Construye la ruta estándar `{directorio}/wal_evento_{evento_id}.jsonl`.
    pub fn ruta_para_evento(directorio: impl AsRef<Path>, evento_id: u32) -> PathBuf {
        directorio
            .as_ref()
            .join(format!("{PREFIJO_WAL_EVENTO}{evento_id}.jsonl"))
    }

    /// Identificador del evento asociado a este WAL.
    pub fn evento_id(&self) -> u32 {
        self.evento_id
    }

    /// Ruta completa en disco del archivo WAL.
    pub fn ruta(&self) -> &Path {
        &self.ruta
    }

    /// Último número de secuencia persistido en este archivo (`0` si está vacío).
    pub fn ultimo_seq(&self) -> u64 {
        self.ultimo_seq
    }

    /// Asigna el siguiente `seq`, persiste el registro en disco y lo devuelve listo para replicar.
    ///
    /// Sigue orden estricto Write-Ahead: primero escribe los bytes y sincroniza a disco, y recién
    /// después actualiza `ultimo_seq` y retorna `Ok(registro)`.
    pub fn registrar(
        &mut self,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Result<RegistroWalEvento, ErrorPersistencia> {
        let siguiente_seq = self.ultimo_seq.saturating_add(1);
        let registro = RegistroWalEvento::nuevo(
            self.evento_id,
            siguiente_seq,
            timestamp,
            transaccion_id,
            tipo,
        );
        self.escribir_registro(&registro)?;
        self.ultimo_seq = siguiente_seq;
        Ok(registro)
    }

    /// Persiste un registro recibido por replicación desde el Líder en un nodo Follower.
    ///
    /// Es idempotente por `seq`: si `registro.seq <= self.ultimo_seq`, retorna `Ok(false)` sin
    /// duplicar la línea en disco. Si `registro.seq > self.ultimo_seq`, lo escribe, hace `sync`
    /// y retorna `Ok(true)`.
    pub fn aplicar_replicado(
        &mut self,
        registro: &RegistroWalEvento,
    ) -> Result<bool, ErrorPersistencia> {
        if registro.evento_id != self.evento_id {
            return Err(ErrorPersistencia::EventoIncompatible {
                esperado: self.evento_id,
                recibido: registro.evento_id,
            });
        }
        if registro.seq == 0 {
            return Err(ErrorPersistencia::SecuenciaInvalida {
                esperada: self.ultimo_seq,
                recibida: registro.seq,
            });
        }
        if registro.seq <= self.ultimo_seq {
            return Ok(false);
        }

        self.escribir_registro(registro)?;
        self.ultimo_seq = registro.seq;
        Ok(true)
    }

    /// Lee todos los registros válidos actualmente persistidos en este archivo WAL.
    pub fn leer_todos(&self) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        Self::leer_registros_desde_ruta(&self.ruta)
    }

    /// Lee todos los registros válidos de un archivo WAL NDJSON en `ruta`.
    ///
    /// Tolerancia a caídas (*crash recovery*): si la **última** línea del archivo está truncada o
    /// corrupta (típico de un `kill -9` a mitad de escritura), se ignora para recuperar todo el
    /// prefijo consistente. Una línea corrupta en el medio del archivo sí devuelve error.
    pub fn leer_registros_desde_ruta(
        ruta: impl AsRef<Path>,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let ruta = ruta.as_ref();
        if !ruta.exists() {
            return Ok(Vec::new());
        }

        let archivo = File::open(ruta)?;
        let lector = BufReader::new(archivo);
        let lineas: Vec<String> = lector.lines().collect::<Result<Vec<_>, _>>()?;
        let total = lineas.len();
        let mut registros = Vec::with_capacity(total);

        for (indice, linea) in lineas.into_iter().enumerate() {
            let texto = linea.trim();
            if texto.is_empty() {
                continue;
            }
            match serde_json::from_str::<RegistroWalEvento>(texto) {
                Ok(registro) => registros.push(registro),
                Err(error) => {
                    let es_ultima = indice + 1 == total;
                    if es_ultima {
                        // Cola truncada por caída abrupta del proceso: se descarta.
                        break;
                    }
                    return Err(ErrorPersistencia::Deserializacion {
                        linea: indice + 1,
                        detalle: error.to_string(),
                    });
                }
            }
        }

        Ok(registros)
    }

    /// Serializa un registro en NDJSON, lo escribe al final del archivo y fuerza el volcado a disco.
    fn escribir_registro(&mut self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia> {
        let mut linea = serde_json::to_string(registro)?;
        linea.push('\n');
        self.archivo.write_all(linea.as_bytes())?;
        self.archivo.flush()?;
        if self.sincronizar_disco {
            self.archivo.sync_data()?;
        }
        Ok(())
    }
}
