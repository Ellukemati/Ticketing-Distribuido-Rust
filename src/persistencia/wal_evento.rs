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
    /// Si el archivo ya existe, escanea sus registros en streaming para retomar `seq`. Si una
    /// caída previa (`kill -9`) dejó la última línea truncada, **trunca físicamente esa cola
    /// corrupta** (`set_len`) antes de abrir en modo `append`, evitando corromper futuras líneas.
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
            let (registros, offset_valido, tuvo_cola_corrupta) = Self::escanear_streaming(&ruta)?;
            if tuvo_cola_corrupta {
                let archivo_trunc = OpenOptions::new().write(true).open(&ruta)?;
                archivo_trunc.set_len(offset_valido)?;
                if sincronizar_disco {
                    archivo_trunc.sync_data()?;
                }
            }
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
    /// Es idempotente por `seq` y exige continuidad estricta (`registro.seq == ultimo_seq + 1`):
    /// - Si `registro.seq <= self.ultimo_seq`: retorna `Ok(false)` sin duplicar la línea.
    /// - Si `registro.seq > self.ultimo_seq + 1`: rechaza con [`ErrorPersistencia::SecuenciaInvalida`]
    ///   para impedir gaps en el WAL (el Follower debe ponerse al día primero vía `PedirSync`).
    /// - Si `registro.seq == self.ultimo_seq + 1`: lo escribe, hace `sync` y retorna `Ok(true)`.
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
                esperada: self.ultimo_seq.saturating_add(1),
                recibida: registro.seq,
            });
        }
        if registro.seq <= self.ultimo_seq {
            return Ok(false);
        }
        let esperada = self.ultimo_seq.saturating_add(1);
        if registro.seq > esperada {
            return Err(ErrorPersistencia::SecuenciaInvalida {
                esperada,
                recibida: registro.seq,
            });
        }

        self.escribir_registro(registro)?;
        self.ultimo_seq = registro.seq;
        Ok(true)
    }

    /// Lee todos los registros válidos actualmente persistidos en este archivo WAL.
    pub fn leer_todos(&self) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        Self::leer_registros_desde_ruta(&self.ruta)
    }

    /// Lee en streaming todos los registros válidos de un archivo WAL NDJSON en `ruta`.
    ///
    /// Usa un único buffer reutilizable (`read_line`) en lugar de cargar el archivo completo en
    /// memoria. Si la **última** línea del archivo está truncada o corrupta (típico de un `kill -9`
    /// a mitad de escritura), se ignora para recuperar todo el prefijo consistente; una línea
    /// corrupta seguida de más líneas devuelve [`ErrorPersistencia::Deserializacion`].
    pub fn leer_registros_desde_ruta(
        ruta: impl AsRef<Path>,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let ruta = ruta.as_ref();
        if !ruta.exists() {
            return Ok(Vec::new());
        }
        let (registros, _, _) = Self::escanear_streaming(ruta)?;
        Ok(registros)
    }

    /// Escanea el archivo línea por línea devolviendo `(registros, offset_valido, tuvo_cola_corrupta)`.
    fn escanear_streaming(
        ruta: &Path,
    ) -> Result<(Vec<RegistroWalEvento>, u64, bool), ErrorPersistencia> {
        let archivo = File::open(ruta)?;
        let mut lector = BufReader::new(archivo);
        let mut registros = Vec::new();
        let mut linea = String::new();
        let mut numero_linea: usize = 0;
        let mut offset_actual: u64 = 0;
        let mut offset_valido: u64 = 0;
        let mut error_pendiente: Option<(usize, String)> = None;

        loop {
            linea.clear();
            let bytes_leidos = lector.read_line(&mut linea)?;
            if bytes_leidos == 0 {
                break;
            }
            numero_linea += 1;
            let siguiente_offset = offset_actual.saturating_add(bytes_leidos as u64);

            // Si la línea anterior estaba corrupta y todavía hay contenido detrás, era corrupción
            // intermedia (no una cola truncada al final del archivo).
            if let Some((linea_err, detalle)) = error_pendiente.take() {
                return Err(ErrorPersistencia::Deserializacion {
                    linea: linea_err,
                    detalle,
                });
            }

            let texto = linea.trim();
            if texto.is_empty() {
                offset_actual = siguiente_offset;
                offset_valido = siguiente_offset;
                continue;
            }

            match serde_json::from_str::<RegistroWalEvento>(texto) {
                Ok(registro) => {
                    registros.push(registro);
                    offset_valido = siguiente_offset;
                }
                Err(error) => {
                    error_pendiente = Some((numero_linea, error.to_string()));
                }
            }
            offset_actual = siguiente_offset;
        }

        let tuvo_cola_corrupta = error_pendiente.is_some();
        Ok((registros, offset_valido, tuvo_cola_corrupta))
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
