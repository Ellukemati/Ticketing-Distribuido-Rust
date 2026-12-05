# Documentación del Proyecto

Índice de la documentación del TP.

## Informe Final

- [informe_final.md](informe_final.md): Informe final consolidado para la entrega (arquitectura, decisiones con métricas, tolerancia a fallos, demos y limitaciones).
- [informe_correcciones.md](informe_correcciones.md): Informe de correcciones post-defensa punto por punto para la reentrega.

## Diseño y Arquitectura (`docs/diseno/`)

- [01_arquitectura_y_decisiones_diseno.md](diseno/01_arquitectura_y_decisiones_diseno.md): Arquitectura general y decisiones de diseño.
- [02_especificacion_componentes_y_mocks.md](diseno/02_especificacion_componentes_y_mocks.md): Mapa de binarios, protocolo de sockets y mocks.
- [03_plan_trabajo_distribuido_en_pasos.md](diseno/03_plan_trabajo_distribuido_en_pasos.md): División modular (A/B/C), replicación semi-sincrónica y contrato WAL.
- [04_reglas_dominio.md](diseno/04_reglas_dominio.md): Reglas de reservas en 2 fases, TTL y "Sugerir N".
- [05_diseno_variantes_concurrencia.md](diseno/05_diseno_variantes_concurrencia.md): Diseño de `MotorMutex` vs `MotorMpsc` y benchmark de concurrencia.
- [06_guia_integracion_wal_backend.md](diseno/06_guia_integracion_wal_backend.md): Guía para integrar el WAL y failover en `nodo_backend` y `cluster`.
- [07_diseno_plano_control_cluster.md](diseno/07_diseno_plano_control_cluster.md): Diseño del plano de control del cluster, heartbeats y elección Chang-Roberts.
- [08_mejoras_y_limitaciones_conocidas.md](diseno/08_mejoras_y_limitaciones_conocidas.md): Cambios de diseño, mejoras aplicadas y limitaciones conocidas para el informe final.
- [09_reentrega_persistencia_quorum_sharding.md](diseno/09_reentrega_persistencia_quorum_sharding.md): Diseño implementado en la reentrega para persistencia sin locks en I/O, consistencia con 5 o más nodos sin Raft y sharding por evento.

## Guías de Desarrollo y Reuniones (`docs/desarrollo/`)

- [01_guia_rapida_reunion_1.md](desarrollo/01_guia_rapida_reunion_1.md): Guía rápida de la reunión inicial.
- [02_resumen_y_guia_reunion_1.md](desarrollo/02_resumen_y_guia_reunion_1.md): Resumen ejecutivo y planificación inicial.
- [03_metodologia_ia_y_experimentos.md](desarrollo/03_metodologia_ia_y_experimentos.md): Metodología de uso de IA y evaluación formal.
- [04_plan_implementacion_integrante_1.md](desarrollo/04_plan_implementacion_integrante_1.md): Plan inicial del Integrante 1.
- [05_protocolo_y_mocking_integrante1.md](desarrollo/05_protocolo_y_mocking_integrante1.md): Guía de protocolo y mocks.
- [06_guia_concurrencia_benchmarks_integrante2.md](desarrollo/06_guia_concurrencia_benchmarks_integrante2.md): Guía inicial de concurrencia y benchmarks.
- [07_guia_red_y_clientes_integrante3.md](desarrollo/07_guia_red_y_clientes_integrante3.md): Guía inicial de red y clientes.
- [08_guia_demo_presentacion.md](desarrollo/08_guia_demo_presentacion.md): Guía operativa para las demos en vivo y la presentación final.
- [09_mapa_tecnico_del_sistema.md](desarrollo/09_mapa_tecnico_del_sistema.md): Mapa técnico de todos los módulos, flujo de ejecución, primitivas de sincronización y prevención de deadlocks.
- [10_guia_integracion_reentrega_equipo.md](desarrollo/10_guia_integracion_reentrega_equipo.md): Guía de integración pendiente para el equipo (vista dinámica en plano de control, revisión de dominio y benchmark de WAL con replicación).
- [11_vista_dinamica_y_cache_lider.md](desarrollo/11_vista_dinamica_y_cache_lider.md): Vista `(ronda, vivos)` en la elección y caché de líder por evento en `cliente_carga`.

## Experimentos y Prompts

- [`docs/experimentos/`](experimentos/): Datos crudos y reportes de benchmarks de protocolos y concurrencia.
- [`docs/prompts/`](prompts/): Registro obligatorio de interacciones con IA y correcciones del equipo.
