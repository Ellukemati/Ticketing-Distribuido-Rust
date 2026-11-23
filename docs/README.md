# Documentación del Proyecto

Índice de la documentación del TP de Programación Concurrente (FIUBA 2026 2C) del equipo **BestEffort**.

## Diseño y Arquitectura (`docs/diseno/`)

- [01_arquitectura_y_decisiones_diseno.md](diseno/01_arquitectura_y_decisiones_diseno.md): Arquitectura general y decisiones de diseño.
- [02_especificacion_componentes_y_mocks.md](diseno/02_especificacion_componentes_y_mocks.md): Mapa de binarios, protocolo de sockets y mocks.
- [03_plan_trabajo_distribuido_en_pasos.md](diseno/03_plan_trabajo_distribuido_en_pasos.md): División modular (A/B/C), replicación semi-sincrónica y contrato WAL.
- [04_reglas_dominio.md](diseno/04_reglas_dominio.md): Reglas de reservas en 2 fases, TTL y "Sugerir N".
- [05_diseno_variantes_concurrencia.md](diseno/05_diseno_variantes_concurrencia.md): Diseño de `MotorMutex` vs `MotorMpsc` y benchmark de concurrencia.
- [06_guia_integracion_wal_backend.md](diseno/06_guia_integracion_wal_backend.md): Guía para integrar el WAL y failover en `nodo_backend` y `cluster`.

## Guías de Desarrollo y Reuniones (`docs/desarrollo/`)

- [01_guia_rapida_reunion_1.md](desarrollo/01_guia_rapida_reunion_1.md): Guía rápida de la reunión inicial.
- [02_resumen_y_guia_reunion_1.md](desarrollo/02_resumen_y_guia_reunion_1.md): Resumen ejecutivo y planificación inicial.
- [03_metodologia_ia_y_experimentos.md](desarrollo/03_metodologia_ia_y_experimentos.md): Metodología de uso de IA y evaluación formal.
- [04_plan_implementacion_integrante_1.md](desarrollo/04_plan_implementacion_integrante_1.md): Plan inicial del Integrante 1.
- [05_protocolo_y_mocking_integrante1.md](desarrollo/05_protocolo_y_mocking_integrante1.md): Guía de protocolo y mocks.
- [06_guia_concurrencia_benchmarks_integrante2.md](desarrollo/06_guia_concurrencia_benchmarks_integrante2.md): Guía inicial de concurrencia y benchmarks.
- [07_guia_red_y_clientes_integrante3.md](desarrollo/07_guia_red_y_clientes_integrante3.md): Guía inicial de red y clientes.

## Experimentos y Prompts

- [`docs/experimentos/`](experimentos/): Datos crudos y reportes de benchmarks de protocolos y concurrencia.
- [`docs/prompts/`](prompts/): Registro obligatorio de interacciones con IA y correcciones del equipo.
