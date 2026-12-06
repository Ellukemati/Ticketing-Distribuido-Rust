//! Ubicación determinística de shards por evento sobre el anillo del cluster.

use crate::cluster::nodo_par::NodoPar;

/// Función determinística de asignación de réplicas y líder de shard por `evento_id`.
///
/// # Esquema de asignación (anillo determinístico con `R` configurable)
/// - Los nodos del cluster se ordenan por `id` ascendente formando el anillo `nodos_ordenados`.
/// - `r_efectivo = min(factor_replicacion, N)` (con mínimo 1).
/// - `replicas(evento_id)` son los `r_efectivo` nodos consecutivos del anillo comenzando en
///   `evento_id % N`.
/// - `lider(evento_id, vivos)` es la primera réplica de `replicas(evento_id)` que figura en
///   `vivos` (siempre que la vista tenga quórum mayoritario del cluster).
/// - El quórum de escritura dentro del grupo del shard es `r_efectivo / 2 + 1`
///   (`acks_requeridos_grupo = r_efectivo / 2` ACKs de réplicas remotas).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UbicacionShard {
    nodos_ordenados: Vec<u32>,
    factor_replicacion: usize,
}

impl UbicacionShard {
    /// Crea un ubicador a partir de los identificadores de nodos del cluster y el factor `R`.
    pub fn nuevo(mut nodos: Vec<u32>, factor_replicacion: usize) -> Self {
        nodos.sort_unstable();
        nodos.dedup();
        Self {
            nodos_ordenados: nodos,
            factor_replicacion: factor_replicacion.max(1),
        }
    }

    /// Crea un ubicador directamente desde la lista de [`NodoPar`] configurados en el cluster.
    pub fn desde_pares(pares: &[NodoPar], factor_replicacion: usize) -> Self {
        let ids: Vec<u32> = pares.iter().map(|p| p.id).collect();
        Self::nuevo(ids, factor_replicacion)
    }

    /// Factor de replicación configurado (`R`).
    pub fn factor_replicacion(&self) -> usize {
        self.factor_replicacion
    }

    /// Cantidad total de nodos en el anillo (`N`).
    pub fn total_nodos(&self) -> usize {
        self.nodos_ordenados.len()
    }

    /// Factor de replicación efectivo: `min(R, N)` (o 1 si el anillo está vacío).
    pub fn r_efectivo(&self) -> usize {
        if self.nodos_ordenados.is_empty() {
            return 1;
        }
        self.factor_replicacion.min(self.nodos_ordenados.len())
    }

    /// Quórum de nodos del grupo del shard (`r_efectivo / 2 + 1`).
    pub fn quorum_grupo(&self) -> usize {
        (self.r_efectivo() / 2) + 1
    }

    /// Cantidad de ACKs de réplicas remotas requeridos por el líder del shard (`r_efectivo / 2`).
    pub fn acks_requeridos_grupo(&self) -> usize {
        self.r_efectivo() / 2
    }

    /// Devuelve los `r_efectivo` nodos réplica responsables de `evento_id`, en orden de prioridad.
    pub fn replicas(&self, evento_id: u32) -> Vec<u32> {
        let n = self.nodos_ordenados.len();
        if n == 0 {
            return Vec::new();
        }
        let r = self.r_efectivo();
        let inicio = (evento_id as usize) % n;
        (0..r)
            .map(|offset| self.nodos_ordenados[(inicio + offset) % n])
            .collect()
    }

    /// Indica si `nodo_id` forma parte del grupo de réplicas de `evento_id`.
    pub fn es_replica(&self, evento_id: u32, nodo_id: u32) -> bool {
        self.replicas(evento_id).contains(&nodo_id)
    }

    /// Devuelve los pares remotos del grupo de `evento_id` excluyendo a `id_propio`.
    pub fn pares_replicacion(&self, evento_id: u32, id_propio: u32) -> Vec<u32> {
        self.replicas(evento_id)
            .into_iter()
            .filter(|&id| id != id_propio)
            .collect()
    }

    /// Verifica si el conjunto `vivos` conforma una vista válida (mayoría estricta del cluster).
    pub fn tiene_quorum_vista(&self, vivos: &[u32]) -> bool {
        let n = self.nodos_ordenados.len();
        if n == 0 {
            return false;
        }
        let vivos_validos = vivos
            .iter()
            .filter(|id| self.nodos_ordenados.contains(id))
            .count();
        vivos_validos > n / 2
    }

    /// Devuelve el líder actual del shard de `evento_id`: primera réplica del grupo presente en `vivos`.
    ///
    /// Devuelve `None` si ninguna réplica está viva (o si `vivos` está vacío).
    pub fn lider(&self, evento_id: u32, vivos: &[u32]) -> Option<u32> {
        self.replicas(evento_id)
            .into_iter()
            .find(|id| vivos.contains(id))
    }

    /// Devuelve el líder del shard de `evento_id` exigiendo además que `vivos` tenga quórum de vista.
    pub fn lider_con_quorum_vista(&self, evento_id: u32, vivos: &[u32]) -> Option<u32> {
        if !self.tiene_quorum_vista(vivos) {
            return None;
        }
        self.lider(evento_id, vivos)
    }

    /// Filtra de `eventos_catalogo` aquellos de los que `nodo_id` es réplica.
    pub fn eventos_del_nodo(&self, nodo_id: u32, eventos_catalogo: &[u32]) -> Vec<u32> {
        eventos_catalogo
            .iter()
            .copied()
            .filter(|&ev| self.es_replica(ev, nodo_id))
            .collect()
    }

    /// Filtra de `eventos_catalogo` aquellos de los que `nodo_id` es actualmente líder según `vivos`.
    pub fn eventos_lider_del_nodo(
        &self,
        nodo_id: u32,
        eventos_catalogo: &[u32],
        vivos: &[u32],
    ) -> Vec<u32> {
        eventos_catalogo
            .iter()
            .copied()
            .filter(|&ev| self.lider(ev, vivos) == Some(nodo_id))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distribucion_deterministica_en_5_nodos_con_r3() {
        let ub = UbicacionShard::nuevo(vec![1, 2, 3, 4, 5], 3);
        assert_eq!(ub.r_efectivo(), 3);
        assert_eq!(ub.quorum_grupo(), 2);
        assert_eq!(ub.acks_requeridos_grupo(), 1);
        assert_eq!(ub.replicas(1), vec![2, 3, 4]);
        assert_eq!(ub.replicas(2), vec![3, 4, 5]);
        assert_eq!(ub.replicas(3), vec![4, 5, 1]);
        assert_eq!(ub.replicas(4), vec![5, 1, 2]);
        assert_eq!(ub.replicas(5), vec![1, 2, 3]);

        let catalogo = [1, 2, 3, 4, 5];
        for nodo in 1..=5 {
            assert_eq!(ub.eventos_del_nodo(nodo, &catalogo).len(), 3);
        }
    }

    #[test]
    fn failover_de_lider_pasa_a_siguiente_replica_viva() {
        let ub = UbicacionShard::nuevo(vec![1, 2, 3, 4, 5], 3);
        // Evento 5 -> réplicas [1, 2, 3]
        assert_eq!(ub.lider(5, &[1, 2, 3, 4, 5]), Some(1));
        assert_eq!(ub.lider(5, &[2, 3, 4, 5]), Some(2));
        assert_eq!(ub.lider(5, &[3, 4, 5]), Some(3));
        assert_eq!(ub.lider(5, &[4, 5]), None);
    }

    #[test]
    fn particion_minoritaria_no_tiene_quorum_de_vista() {
        let ub = UbicacionShard::nuevo(vec![1, 2, 3, 4, 5], 3);
        assert!(!ub.tiene_quorum_vista(&[1, 2]));
        assert_eq!(ub.lider_con_quorum_vista(5, &[1, 2]), None);
        assert!(ub.tiene_quorum_vista(&[3, 4, 5]));
        assert_eq!(ub.lider_con_quorum_vista(5, &[3, 4, 5]), Some(3));
    }

    #[test]
    fn r_efectivo_se_acota_al_numero_de_nodos() {
        let ub = UbicacionShard::nuevo(vec![1, 2], 5);
        assert_eq!(ub.r_efectivo(), 2);
        assert_eq!(ub.replicas(1), vec![2, 1]);
    }
}
