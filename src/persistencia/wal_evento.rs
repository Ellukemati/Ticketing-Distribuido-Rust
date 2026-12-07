//! Gestor append-only del archivo WAL dedicado a un único evento.

use crate::constantes::PREFIJO_WAL_EVENTO;
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

/// Archivo Write-Ahead Log (WAL) append-only en formato NDJSON para un evento específico.
///
/// No contiene locks internos: es propiedad exclusiva del actor
/// [`EscritorWal`](crate::persistencia::EscritorWal) (o de un llamador exclusivo en tests).
/// Soporta *group commit* (`escribir_lote`), *fencing* por época, idempotencia por
/// `(seq, epoca)` con truncado de sufijo no comprometido y separación entre persistido
/// (`ultimo_seq`) y comprometido (`commit_seq`).
pub struct WalEvento {
    evento_id: u32,
    ruta: PathBuf,
    ruta_epoca: PathBuf,
    archivo: File,
    ultimo_seq: u64,
    ultima_epoca: u64,
    commit_seq: u64,
    epoca_maxima: u64,
    /// Mapa `{ seq -> (epoca, offset_en_bytes, registro) }` para registros no comprometidos (`seq > commit_seq`).
    no_comprometidos: BTreeMap<u64, (u64, u64, RegistroWalEvento)>,
    sincronizar_disco: bool,
    demora_fsync: Duration,
}

impl WalEvento {
    /// Abre (o crea) el archivo `wal_evento_{evento_id}.jsonl` dentro de `directorio`.
    ///
    /// Si una caída previa (`kill -9`) dejó la última línea truncada, **trunca físicamente esa
    /// cola corrupta** (`set_len`) antes de abrir en modo `append`.
    pub fn abrir(directorio: impl AsRef<Path>, evento_id: u32) -> Result<Self, ErrorPersistencia> {
        Self::abrir_con_opciones(directorio, evento_id, true)
    }

    /// Abre (o crea) el archivo WAL permitiendo configurar si cada escritura ejecuta `sync_data`.
    pub fn abrir_con_opciones(
        directorio: impl AsRef<Path>,
        evento_id: u32,
        sincronizar_disco: bool,
    ) -> Result<Self, ErrorPersistencia> {
        Self::abrir_completo(directorio, evento_id, sincronizar_disco, Duration::ZERO)
    }

    /// Abre (o crea) el archivo WAL permitiendo inyectar una demora artificial en `sync_data`
    /// (útil para tests de disco lento que verifican cero bloqueos en RAM).
    pub fn abrir_completo(
        directorio: impl AsRef<Path>,
        evento_id: u32,
        sincronizar_disco: bool,
        demora_fsync: Duration,
    ) -> Result<Self, ErrorPersistencia> {
        let dir = directorio.as_ref();
        fs::create_dir_all(dir)?;
        let ruta = Self::ruta_para_evento(dir, evento_id);
        let ruta_epoca = Self::ruta_epoca_para_evento(dir, evento_id);

        let (ultimo_seq, ultima_epoca, epoca_archivo) = if ruta.exists() {
            let (ultimo, epoca_ult, epoca_max_reg, offset_valido, tuvo_cola_corrupta) =
                Self::escanear_metadatos(&ruta)?;
            if tuvo_cola_corrupta {
                let archivo_trunc = OpenOptions::new().write(true).open(&ruta)?;
                archivo_trunc.set_len(offset_valido)?;
                if sincronizar_disco {
                    archivo_trunc.sync_data()?;
                }
            }
            (ultimo, epoca_ult, epoca_max_reg)
        } else {
            (0, 0, 0)
        };

        let epoca_meta = Self::leer_epoca_meta(&ruta_epoca).unwrap_or(0);
        let epoca_maxima = epoca_meta.max(epoca_archivo);
        let archivo = OpenOptions::new().create(true).append(true).open(&ruta)?;

        Ok(Self {
            evento_id,
            ruta,
            ruta_epoca,
            archivo,
            ultimo_seq,
            ultima_epoca,
            // Al abrir tras crash recovery, el prefijo existente se considera la base actual
            // (los followers que se reincorporan reciben `Divergencia` si difieren del líder).
            commit_seq: ultimo_seq,
            epoca_maxima,
            no_comprometidos: BTreeMap::new(),
            sincronizar_disco,
            demora_fsync,
        })
    }

    /// Construye la ruta estándar `{directorio}/wal_evento_{evento_id}.jsonl`.
    pub fn ruta_para_evento(directorio: impl AsRef<Path>, evento_id: u32) -> PathBuf {
        directorio
            .as_ref()
            .join(format!("{PREFIJO_WAL_EVENTO}{evento_id}.jsonl"))
    }

    /// Ruta del archivo de metadato de época máxima vista.
    pub fn ruta_epoca_para_evento(directorio: impl AsRef<Path>, evento_id: u32) -> PathBuf {
        directorio
            .as_ref()
            .join(format!("epoca_evento_{evento_id}.meta"))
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

    /// Época del último registro persistido (`0` si está vacío).
    pub fn ultima_epoca(&self) -> u64 {
        self.ultima_epoca
    }

    /// Último número de secuencia comprometido y aplicado en RAM.
    pub fn commit_seq(&self) -> u64 {
        self.commit_seq
    }

    /// Época máxima vista y persistida en este evento.
    pub fn epoca_maxima(&self) -> u64 {
        self.epoca_maxima
    }

    /// Actualiza y persiste de forma atómica la época máxima vista si `epoca` es mayor a la actual.
    pub fn registrar_epoca(&mut self, epoca: u64) -> Result<(), ErrorPersistencia> {
        if epoca > self.epoca_maxima {
            self.epoca_maxima = epoca;
            let ruta_tmp = self.ruta_epoca.with_extension("meta.tmp");
            let mut archivo = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&ruta_tmp)?;
            archivo.write_all(epoca.to_string().as_bytes())?;
            archivo.flush()?;
            if self.sincronizar_disco {
                archivo.sync_data()?;
            }
            drop(archivo);
            fs::rename(&ruta_tmp, &self.ruta_epoca)?;
        }
        Ok(())
    }

    /// Asigna el siguiente `seq`, persiste el registro en disco y lo devuelve listo para replicar.
    pub fn registrar(
        &mut self,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Result<RegistroWalEvento, ErrorPersistencia> {
        self.registrar_con_offset(timestamp, transaccion_id, tipo)
            .map(|(registro, _)| registro)
    }

    /// Igual que [`registrar`](Self::registrar), devolviendo también el offset previo en bytes.
    pub fn registrar_con_offset(
        &mut self,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Result<(RegistroWalEvento, u64), ErrorPersistencia> {
        let offset_previo = self.archivo.metadata()?.len();
        let siguiente_seq = self.ultimo_seq.saturating_add(1);
        let registro = RegistroWalEvento::nuevo_con_epoca(
            self.evento_id,
            siguiente_seq,
            self.epoca_maxima,
            timestamp,
            transaccion_id,
            tipo,
        );
        if let Err(error) = self.escribir_registro(&registro) {
            let _ = self.archivo.set_len(offset_previo);
            return Err(error);
        }
        self.ultimo_seq = siguiente_seq;
        self.ultima_epoca = registro.epoca;
        self.no_comprometidos.insert(
            siguiente_seq,
            (registro.epoca, offset_previo, registro.clone()),
        );
        Ok((registro, offset_previo))
    }

    /// Persiste un lote de registros locales en una única operación de escritura + `sync_data`
    /// (*group commit*), asignando `seq` consecutivos y `epoca` a cada ítem del lote.
    pub fn registrar_lote(
        &mut self,
        epoca: u64,
        items: &[(u64, String, TipoOperacionWal)],
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        self.registrar_epoca(epoca)?;
        let offset_inicial = self.archivo.metadata()?.len();
        let mut buffer = Vec::with_capacity(items.len() * 192);
        let mut registros = Vec::with_capacity(items.len());
        let mut offsets = Vec::with_capacity(items.len());

        let mut seq_actual = self.ultimo_seq;
        let mut offset_cursor = offset_inicial;
        for (timestamp, tx_id, tipo) in items {
            seq_actual = seq_actual.saturating_add(1);
            let registro = RegistroWalEvento::nuevo_con_epoca(
                self.evento_id,
                seq_actual,
                epoca,
                *timestamp,
                tx_id.clone(),
                tipo.clone(),
            );
            let linea = serde_json::to_string(&registro)?;
            offsets.push((seq_actual, registro.epoca, offset_cursor));
            buffer.extend_from_slice(linea.as_bytes());
            buffer.push(b'\n');
            offset_cursor = offset_cursor.saturating_add((linea.len() + 1) as u64);
            registros.push(registro);
        }

        if let Err(error) = self.volcar_bytes(&buffer) {
            let _ = self.archivo.set_len(offset_inicial);
            return Err(error);
        }

        self.ultimo_seq = seq_actual;
        self.ultima_epoca = epoca;
        for ((seq, ep, off), reg) in offsets.into_iter().zip(registros.iter()) {
            self.no_comprometidos.insert(seq, (ep, off, reg.clone()));
        }
        Ok(registros)
    }

    /// Trunca el archivo WAL hasta `offset_previo` y restaura `ultimo_seq` a `seq_previo`.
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
        self.commit_seq = self.commit_seq.min(seq_previo);
        self.no_comprometidos.retain(|&seq, _| seq <= seq_previo);
        Ok(())
    }

    /// Trunca el archivo WAL conservando exactamente los registros con `seq <= hasta_seq`.
    pub fn truncar_a_seq(&mut self, hasta_seq: u64) -> Result<(), ErrorPersistencia> {
        let mut offset_objetivo = 0u64;
        let mut nueva_ultima_epoca = 0u64;
        if hasta_seq > 0 && self.ruta.exists() {
            let archivo = File::open(&self.ruta)?;
            let mut lector = BufReader::new(archivo);
            let mut linea_bytes = Vec::new();
            let mut cursor = 0u64;
            loop {
                linea_bytes.clear();
                let n = lector.read_until(b'\n', &mut linea_bytes)?;
                if n == 0 {
                    break;
                }
                cursor = cursor.saturating_add(n as u64);
                if let Ok(texto) = std::str::from_utf8(&linea_bytes) {
                    if let Ok(reg) = serde_json::from_str::<RegistroWalEvento>(texto.trim()) {
                        if reg.seq <= hasta_seq {
                            offset_objetivo = cursor;
                            nueva_ultima_epoca = reg.epoca;
                        } else {
                            break;
                        }
                    }
                }
            }
        }
        self.archivo.set_len(offset_objetivo)?;
        if self.sincronizar_disco {
            self.archivo.sync_data()?;
        }
        self.ultimo_seq = hasta_seq;
        self.ultima_epoca = nueva_ultima_epoca;
        self.commit_seq = self.commit_seq.min(hasta_seq);
        self.no_comprometidos.retain(|&seq, _| seq <= hasta_seq);
        Ok(())
    }

    /// Persiste un registro replicado (*push* `SyncWal`) con fencing estricto por época,
    /// idempotencia por `(seq, epoca)` con truncado de sufijo no comprometido y separación
    /// persistir vs aplicar.
    ///
    /// Devuelve los registros recién comprometidos (`commit_seq_anterior < seq <= commit_seq_nuevo`)
    /// que el follower debe aplicar ahora en RAM.
    pub fn aplicar_replicado_con_epoca(
        &mut self,
        registro: &RegistroWalEvento,
        commit_seq_lider: u64,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        self.aplicar_registro_con_modo(registro, commit_seq_lider, true)
    }

    /// Persiste un registro histórico recibido por *catch-up* (`PedirSync`): acepta registros con
    /// `registro.epoca <= self.epoca_maxima` manteniendo validación de secuencia contigua y la
    /// regla `(seq, epoca)` sobre sufijos no comprometidos.
    pub fn aplicar_catchup_con_epoca(
        &mut self,
        registro: &RegistroWalEvento,
        commit_seq_lider: u64,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        self.aplicar_registro_con_modo(registro, commit_seq_lider, false)
    }

    /// Persiste un lote contiguo de registros replicados (`SyncWalLote`) con un único `write_all`
    /// y `sync_data` para los registros nuevos del lote, aplicando fencing estricto por época.
    pub fn aplicar_lote_replicado(
        &mut self,
        registros: &[RegistroWalEvento],
        commit_seq_lider: u64,
    ) -> Result<(bool, Vec<RegistroWalEvento>), ErrorPersistencia> {
        if registros.is_empty() {
            let comp = self.avanzar_commit(commit_seq_lider)?;
            return Ok((false, comp));
        }

        let mut pendientes_escribir: Vec<&RegistroWalEvento> = Vec::with_capacity(registros.len());
        let mut seq_esperada = self.ultimo_seq.saturating_add(1);

        for registro in registros {
            if registro.evento_id != self.evento_id {
                return Err(ErrorPersistencia::EventoIncompatible {
                    esperado: self.evento_id,
                    recibido: registro.evento_id,
                });
            }
            if registro.seq == 0 {
                return Err(ErrorPersistencia::SecuenciaInvalida {
                    esperada: seq_esperada,
                    recibida: registro.seq,
                });
            }
            if registro.epoca < self.epoca_maxima {
                return Err(ErrorPersistencia::EpocaObsoleta {
                    actual: self.epoca_maxima,
                    recibida: registro.epoca,
                });
            }
            if registro.epoca > self.epoca_maxima {
                self.registrar_epoca(registro.epoca)?;
            }

            if registro.seq <= self.ultimo_seq && pendientes_escribir.is_empty() {
                if registro.seq <= self.commit_seq {
                    continue;
                }
                let existente = self
                    .no_comprometidos
                    .get(&registro.seq)
                    .map(|(ep, off, _)| (*ep, *off));
                let epoca_existente = match existente {
                    Some((ep, _)) => ep,
                    None => Self::leer_epoca_de_seq(&self.ruta, registro.seq)?.unwrap_or(0),
                };
                if registro.epoca == epoca_existente {
                    continue;
                }
                if registro.epoca < epoca_existente {
                    return Err(ErrorPersistencia::EpocaObsoleta {
                        actual: epoca_existente,
                        recibida: registro.epoca,
                    });
                }
                if let Some((_, offset)) = existente {
                    self.truncar_hasta(offset, registro.seq.saturating_sub(1))?;
                } else {
                    self.truncar_a_seq(registro.seq.saturating_sub(1))?;
                }
                seq_esperada = self.ultimo_seq.saturating_add(1);
            }

            if registro.seq > seq_esperada {
                return Err(ErrorPersistencia::SecuenciaInvalida {
                    esperada: seq_esperada,
                    recibida: registro.seq,
                });
            }
            if registro.seq == seq_esperada {
                pendientes_escribir.push(registro);
                seq_esperada = seq_esperada.saturating_add(1);
            }
        }

        let mut hubo_escritura = false;
        if !pendientes_escribir.is_empty() {
            let offset_inicial = self.archivo.metadata()?.len();
            let mut buffer = Vec::with_capacity(pendientes_escribir.len() * 192);
            let mut offsets = Vec::with_capacity(pendientes_escribir.len());
            let mut cursor = offset_inicial;

            for registro in &pendientes_escribir {
                let linea = serde_json::to_string(registro)?;
                offsets.push((registro.seq, registro.epoca, cursor, (*registro).clone()));
                buffer.extend_from_slice(linea.as_bytes());
                buffer.push(b'\n');
                cursor = cursor.saturating_add((linea.len() + 1) as u64);
            }

            if let Err(error) = self.volcar_bytes(&buffer) {
                let _ = self.archivo.set_len(offset_inicial);
                return Err(error);
            }

            for (seq, ep, off, reg) in offsets {
                self.ultimo_seq = seq;
                self.ultima_epoca = ep;
                self.no_comprometidos.insert(seq, (ep, off, reg));
            }
            hubo_escritura = true;
        }

        let comprometidos = self.avanzar_commit(commit_seq_lider)?;
        Ok((hubo_escritura, comprometidos))
    }

    /// Implementación común de persistencia replicada con fencing opcional (estricto en *push*,
    /// permisivo con épocas históricas `<= epoca_maxima` en *pull* de catch-up).
    fn aplicar_registro_con_modo(
        &mut self,
        registro: &RegistroWalEvento,
        commit_seq_lider: u64,
        validar_fencing: bool,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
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
        if validar_fencing && registro.epoca < self.epoca_maxima {
            return Err(ErrorPersistencia::EpocaObsoleta {
                actual: self.epoca_maxima,
                recibida: registro.epoca,
            });
        }
        if registro.epoca > self.epoca_maxima {
            self.registrar_epoca(registro.epoca)?;
        }

        if registro.seq <= self.ultimo_seq {
            if registro.seq <= self.commit_seq {
                // Ya comprometido: idempotente.
                return self.avanzar_commit(commit_seq_lider);
            }
            // Registro en sufijo no comprometido: comparar por (seq, epoca).
            let existente = self
                .no_comprometidos
                .get(&registro.seq)
                .map(|(ep, off, _)| (*ep, *off));
            let epoca_existente = match existente {
                Some((ep, _)) => ep,
                None => Self::leer_epoca_de_seq(&self.ruta, registro.seq)?.unwrap_or(0),
            };
            if registro.epoca == epoca_existente {
                return self.avanzar_commit(commit_seq_lider);
            }
            if registro.epoca < epoca_existente {
                return Err(ErrorPersistencia::EpocaObsoleta {
                    actual: epoca_existente,
                    recibida: registro.epoca,
                });
            }
            // Época mayor: truncar sufijo no comprometido (que nunca tocó RAM) y anexar.
            if let Some((_, offset)) = existente {
                self.truncar_hasta(offset, registro.seq.saturating_sub(1))?;
            } else {
                self.truncar_a_seq(registro.seq.saturating_sub(1))?;
            }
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
        self.ultima_epoca = registro.epoca;
        self.no_comprometidos.insert(
            registro.seq,
            (registro.epoca, offset_previo, registro.clone()),
        );

        self.avanzar_commit(commit_seq_lider)
    }

    /// Avanza `commit_seq` hasta `min(nuevo_commit, ultimo_seq)` y devuelve los registros recién
    /// comprometidos en orden de `seq` para aplicarlos en RAM.
    ///
    /// Resuelve el avance en $O(\text{recién comprometidos})$ en memoria desde `no_comprometidos`,
    /// evitando releer el archivo completo en cada commit.
    pub fn avanzar_commit(
        &mut self,
        nuevo_commit: u64,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let objetivo = nuevo_commit.min(self.ultimo_seq);
        if objetivo <= self.commit_seq {
            return Ok(Vec::new());
        }
        let anterior = self.commit_seq;
        let esperados = (objetivo - anterior) as usize;
        let mut recien_comprometidos = Vec::with_capacity(esperados);

        let pendientes_restantes = self.no_comprometidos.split_off(&objetivo.saturating_add(1));
        let consumidos = std::mem::replace(&mut self.no_comprometidos, pendientes_restantes);
        for (seq, (_, _, reg)) in consumidos {
            if seq > anterior && seq <= objetivo {
                recien_comprometidos.push(reg);
            }
        }

        if recien_comprometidos.len() < esperados {
            recien_comprometidos.clear();
            Self::recorrer_streaming(&self.ruta, |reg| {
                if reg.seq > anterior && reg.seq <= objetivo {
                    recien_comprometidos.push(reg);
                }
            })?;
        }

        self.commit_seq = objetivo;
        Ok(recien_comprometidos)
    }

    /// Persiste un registro recibido por replicación (API heredada para tests unitarios).
    pub fn aplicar_replicado(
        &mut self,
        registro: &RegistroWalEvento,
    ) -> Result<bool, ErrorPersistencia> {
        self.aplicar_replicado_con_offset(registro)
            .map(|offset| offset.is_some())
    }

    /// Igual que [`aplicar_replicado`](Self::aplicar_replicado), devolviendo `Ok(Some(offset_previo))`
    /// si el registro era nuevo o `Ok(None)` si ya existía con igual época.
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
        if registro.epoca < self.epoca_maxima {
            return Err(ErrorPersistencia::EpocaObsoleta {
                actual: self.epoca_maxima,
                recibida: registro.epoca,
            });
        }
        if registro.epoca > self.epoca_maxima {
            self.registrar_epoca(registro.epoca)?;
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
        self.ultima_epoca = registro.epoca;
        self.commit_seq = self.commit_seq.max(registro.seq);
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
        Self::leer_desde_seq_en_ruta(&self.ruta, desde_seq)
    }

    /// Lee en streaming solo los registros con `seq > desde_seq` directamente desde `ruta` sin locks.
    pub fn leer_desde_seq_en_ruta(
        ruta: impl AsRef<Path>,
        desde_seq: u64,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let ruta = ruta.as_ref();
        if !ruta.exists() {
            return Ok(Vec::new());
        }
        let mut filtrados = Vec::new();
        Self::recorrer_streaming(ruta, |registro| {
            if registro.seq > desde_seq {
                filtrados.push(registro);
            }
        })?;
        Ok(filtrados)
    }

    /// Lee en streaming `(ultimo_seq, ultima_epoca)` directamente desde `ruta` sin locks.
    pub fn leer_seq_y_epoca_en_ruta(
        ruta: impl AsRef<Path>,
    ) -> Result<(u64, u64), ErrorPersistencia> {
        let ruta = ruta.as_ref();
        if !ruta.exists() {
            return Ok((0, 0));
        }
        let mut ultimo_seq = 0u64;
        let mut ultima_epoca = 0u64;
        Self::recorrer_streaming(ruta, |registro| {
            ultimo_seq = registro.seq;
            ultima_epoca = registro.epoca;
        })?;
        Ok((ultimo_seq, ultima_epoca))
    }

    /// Busca en streaming la `epoca` del registro con secuencia `seq` en `ruta`.
    pub fn leer_epoca_de_seq(
        ruta: impl AsRef<Path>,
        seq_buscado: u64,
    ) -> Result<Option<u64>, ErrorPersistencia> {
        let ruta = ruta.as_ref();
        if seq_buscado == 0 || !ruta.exists() {
            return Ok(None);
        }
        let mut encontrada = None;
        Self::recorrer_streaming(ruta, |registro| {
            if registro.seq == seq_buscado {
                encontrada = Some(registro.epoca);
            }
        })?;
        Ok(encontrada)
    }

    /// Lee en streaming todos los registros válidos de un archivo WAL NDJSON en `ruta`.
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

    /// Lee la época máxima persistida en el archivo de metadato de `evento_id` en `directorio`.
    pub fn leer_epoca_maxima_en_dir(directorio: impl AsRef<Path>, evento_id: u32) -> u64 {
        let ruta = Self::ruta_epoca_para_evento(directorio, evento_id);
        Self::leer_epoca_meta(&ruta).unwrap_or(0)
    }

    /// Lee el entero de época persistido en el archivo de metadato, si existe.
    fn leer_epoca_meta(ruta_epoca: &Path) -> Option<u64> {
        fs::read_to_string(ruta_epoca)
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
    }

    /// Escanea el archivo en $O(1)$ de memoria devolviendo
    /// `(ultimo_seq, ultima_epoca, epoca_maxima, offset_valido, tuvo_cola_corrupta)`.
    fn escanear_metadatos(ruta: &Path) -> Result<(u64, u64, u64, u64, bool), ErrorPersistencia> {
        let mut ultimo_seq = 0u64;
        let mut ultima_epoca = 0u64;
        let mut epoca_maxima = 0u64;
        let (offset_valido, tuvo_cola_corrupta) = Self::recorrer_streaming(ruta, |registro| {
            ultimo_seq = registro.seq;
            ultima_epoca = registro.epoca;
            if registro.epoca > epoca_maxima {
                epoca_maxima = registro.epoca;
            }
        })?;
        Ok((
            ultimo_seq,
            ultima_epoca,
            epoca_maxima,
            offset_valido,
            tuvo_cola_corrupta,
        ))
    }

    /// Escanea el archivo línea por línea en bytes (`read_until(b'\n')`), invocando `al_leer`
    /// por cada registro válido y devolviendo `(offset_valido, tuvo_cola_corrupta)`.
    pub(crate) fn recorrer_streaming(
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
        self.volcar_bytes(linea.as_bytes())
    }

    /// Escribe un buffer completo y ejecuta `sync_data` (y la demora simulada si corresponde).
    fn volcar_bytes(&mut self, bytes: &[u8]) -> Result<(), ErrorPersistencia> {
        self.archivo.write_all(bytes)?;
        self.archivo.flush()?;
        if !self.demora_fsync.is_zero() {
            thread::sleep(self.demora_fsync);
        }
        if self.sincronizar_disco {
            self.archivo.sync_data()?;
        }
        Ok(())
    }
}
