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
            let (ultimo, offset_valido, tuvo_cola_corrupta) = Self::escanear_ultimo_seq(&ruta)?;
            if tuvo_cola_corrupta {
                let archivo_trunc = OpenOptions::new().write(true).open(&ruta)?;
                archivo_trunc.set_len(offset_valido)?;
                if sincronizar_disco {
                    archivo_trunc.sync_data()?;
                }
            }
            ultimo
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
        self.registrar_con_offset(timestamp, transaccion_id, tipo)
            .map(|(registro, _)| registro)
    }

    /// Igual que [`registrar`](Self::registrar), devolviendo también el tamaño en bytes del
    /// archivo antes del append para poder revertirlo con [`truncar_hasta`](Self::truncar_hasta)
    /// si falla el quórum de replicación.
    pub fn registrar_con_offset(
        &mut self,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Result<(RegistroWalEvento, u64), ErrorPersistencia> {
        let offset_previo = self.archivo.metadata()?.len();
        let siguiente_seq = self.ultimo_seq.saturating_add(1);
        let registro = RegistroWalEvento::nuevo(
            self.evento_id,
            siguiente_seq,
            timestamp,
            transaccion_id,
            tipo,
        );
        if let Err(error) = self.escribir_registro(&registro) {
            let _ = self.archivo.set_len(offset_previo);
            return Err(error);
        }
        self.ultimo_seq = siguiente_seq;
        Ok((registro, offset_previo))
    }

    /// Trunca el archivo WAL hasta `offset_previo` y restaura `ultimo_seq` a `seq_previo`.
    ///
    /// Pensado para deshacer una entrada local cuyo quórum de replicación fracasó, manteniendo
    /// coherentes RAM, WAL local y Followers sin reescribir el archivo completo.
    pub fn truncar_hasta(
        &mut self,
        offset_previo: u64,
        seq_previo: u64,
    ) -> Result<(), ErrorPersistencia> {
        self.archivo.set_len(offset_previo)?;
        if self.sincronizar_disco {
            self.archivo.sync_data()?;
        }
        self.ultimo_seq = seq_previo;
        Ok(())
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
        self.aplicar_replicado_con_offset(registro)
            .map(|offset| offset.is_some())
    }

    /// Igual que [`aplicar_replicado`](Self::aplicar_replicado), devolviendo `Ok(Some(offset_previo))`
    /// si el registro era nuevo (para permitir revertirlo con [`truncar_hasta`](Self::truncar_hasta)
    /// si falla la aplicación en RAM) o `Ok(None)` si ya existía.
    pub fn aplicar_replicado_con_offset(
        &mut self,
        registro: &RegistroWalEvento,
    ) -> Result<Option<u64>, ErrorPersistencia> {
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
            return Ok(None);
        }
        let esperada = self.ultimo_seq.saturating_add(1);
        if registro.seq > esperada {
            return Err(ErrorPersistencia::SecuenciaInvalida {
                esperada,
                recibida: registro.seq,
            });
        }

        let offset_previo = self.archivo.metadata()?.len();
        if let Err(error) = self.escribir_registro(registro) {
            let _ = self.archivo.set_len(offset_previo);
            return Err(error);
        }
        self.ultimo_seq = registro.seq;
        Ok(Some(offset_previo))
    }

    /// Lee todos los registros válidos actualmente persistidos en este archivo WAL.
    pub fn leer_todos(&self) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        Self::leer_registros_desde_ruta(&self.ruta)
    }

    /// Lee en streaming solo los registros con `seq > desde_seq`, sin retener los anteriores en RAM.
    pub fn leer_desde_seq(
        &self,
        desde_seq: u64,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let mut filtrados = Vec::new();
        Self::recorrer_streaming(&self.ruta, |registro| {
            if registro.seq > desde_seq {
                filtrados.push(registro);
            }
        })?;
        Ok(filtrados)
    }

    /// Lee en streaming todos los registros válidos de un archivo WAL NDJSON en `ruta`.
    ///
    /// Usa un único buffer reutilizable (`read_until`) en lugar de cargar el archivo completo en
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
        let mut registros = Vec::new();
        Self::recorrer_streaming(ruta, |registro| registros.push(registro))?;
        Ok(registros)
    }

    /// Escanea el archivo en $O(1)$ de memoria devolviendo `(ultimo_seq, offset_valido, tuvo_cola_corrupta)`.
    fn escanear_ultimo_seq(ruta: &Path) -> Result<(u64, u64, bool), ErrorPersistencia> {
        let mut ultimo_seq = 0u64;
        let (offset_valido, tuvo_cola_corrupta) = Self::recorrer_streaming(ruta, |registro| {
            ultimo_seq = registro.seq;
        })?;
        Ok((ultimo_seq, offset_valido, tuvo_cola_corrupta))
    }

    /// Escanea el archivo línea por línea en bytes (`read_until(b'\n')`), invocando `al_leer`
    /// por cada registro válido y devolviendo `(offset_valido, tuvo_cola_corrupta)`.
    ///
    /// Tolera UTF-8 truncado, espacios finales o líneas sin `\n` (típicos de un `kill -9` a mitad
    /// de `write_all`), marcándolos como cola corrupta para que `abrir_con_opciones` los trunque.
    fn recorrer_streaming(
        ruta: &Path,
        mut al_leer: impl FnMut(RegistroWalEvento),
    ) -> Result<(u64, bool), ErrorPersistencia> {
        let archivo = File::open(ruta)?;
        let mut lector = BufReader::new(archivo);
        let mut linea_bytes = Vec::new();
        let mut numero_linea: usize = 0;
        let mut offset_actual: u64 = 0;
        let mut offset_valido: u64 = 0;
        let mut error_pendiente: Option<(usize, String)> = None;

        loop {
            linea_bytes.clear();
            let bytes_leidos = lector.read_until(b'\n', &mut linea_bytes)?;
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

            let termina_en_salto = linea_bytes.ends_with(b"\n");
            let texto = match std::str::from_utf8(&linea_bytes) {
                Ok(s) => s.trim(),
                Err(error) => {
                    error_pendiente = Some((numero_linea, format!("UTF-8 inválido: {error}")));
                    offset_actual = siguiente_offset;
                    continue;
                }
            };

            if texto.is_empty() {
                offset_actual = siguiente_offset;
                if termina_en_salto {
                    offset_valido = siguiente_offset;
                } else {
                    error_pendiente = Some((
                        numero_linea,
                        String::from("Cola en blanco sin salto de línea"),
                    ));
                }
                continue;
            }

            if !termina_en_salto {
                // Aunque el JSON estuviera completo, sin `\n` final la próxima escritura en modo
                // append se concatenaría a esta línea y la corrompería: se trata como cola truncada.
                error_pendiente =
                    Some((numero_linea, String::from("Línea final sin salto de línea")));
                offset_actual = siguiente_offset;
                continue;
            }

            match serde_json::from_str::<RegistroWalEvento>(texto) {
                Ok(registro) => {
                    al_leer(registro);
                    offset_valido = siguiente_offset;
                }
                Err(error) => {
                    error_pendiente = Some((numero_linea, error.to_string()));
                }
            }
            offset_actual = siguiente_offset;
        }

        let tuvo_cola_corrupta = error_pendiente.is_some();
        Ok((offset_valido, tuvo_cola_corrupta))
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
