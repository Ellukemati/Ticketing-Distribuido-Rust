# Registro de Interacción con IA #08 - Aviso por mail, preparación del WAL y reporte del benchmark

- **Fecha**: 2026-11-22 al 2026-11-23
- **Integrante(s)**: Geronimo Fanti (Integrante 2 / C)
- **Componente / Decisión**: Aviso por mail de la compra (mock con fallas, notificador con cola y reintentos), integración con el WAL de mi compañero (qué me toca a mí y qué le toca a él), y reporte del benchmark de concurrencia.
- **Modelo / Herramienta utilizada**: Claude Code (Claude Sonnet 5.5)

---

## 1. Contexto y Objetivo de la Consulta

Después del registro #06 me quedaban cosas de mi parte: el mail, listar eventos, analytics, un informe del benchmark y conectar el WAL, que mi compañero estaba terminando. La sesión no siguió el plan al pie de la letra:

1. **Mail.** Se construyó de punta a punta, en pasos chicos y con tests.
2. **WAL.** Cuando apareció en `main` se vio que no era un simple "enchufar". Terminé dejándole a mi compañero el cableado y haciendo solo lo que depende de mi código.
3. **Benchmark.** Antes de escribir el reporte se repasó qué mide cada columna, se repitió la corrida completa y se escribió el reporte.

---

## 2. Prompts Utilizados

Se transcriben los que definen decisiones, con `[...]` donde se recortó. El resto se resume al final.

### Prompt 1: Plan de la sesión

```text
Quiero que vuelvas a leer CONTEXTO_INTEGRANTE_2.md porque lo actualice. Ese y el enunciado son los que sirven ahora, el resto de archivos de contexto-local no los veas por ahora. En esta sesion quiero terminar con los que yo tengo asignado, y tambien tenia pensado hacer algunas cosas que no estan asignadas a nadie [...] Antes que nada verifica que estamos en la ultima version de la rama, y que esta actualizada con respecto a main. Luego quiero que armemos un plan para hacer lo que mencione
```

### Prompt 2: Mail sincrónico o con cola

```text
Como seria lo de si El mail va sincrónico o con una cola. No me queda claro como seria la opcion sincronica. Por cierto esto seria solo para reintentar en caso de que no este llegando correctamente el mail a la api de mail (o que no se esta recibiendo respuesta)? Lo de agregar alguna simulacion de falla a mock_mail lo podemos hacer acá tambien, despues le comento a mi compañero lo que hice.
```

Y después: *"Me parece bien tu plan para la notificacion del mail (sincronica y cola). La cola acotada me parece mejor"* y, más adelante, *"propongo 1500 mails como parametro inicial"*.

### Prompt 3: Qué pasa si el mail no llega

```text
ahora nos agarro la duda como grupo de que deberia pasar si no llega el mail, de si estaria bien que se cancele la operacion o de como manejarlo
```

```text
Si se quisiera hacer de que sin mail no hay compra, el mail no se podria agregar antes de la confirmacion de la compra como para que no haya que hacer lo del reembolso?
```

```text
pero que pasa si se esta reintentando mandar el mail y justo se cae ese nodo. No quedaria ningun registro en la WAL de que no se mando el nodo?
```

### Prompt 4: Cómo funciona el WAL y de dónde vienen los problemas

```text
para la WAL, a la hora de reservar se escribe primero o se modifica el estado del asiento y despues de escribe?
```

```text
lo de clientes_id es algo que le falto a mi compañero que hizo esto de la WAL o es que era un error de antes que se arrastro?
```

```text
y con lo del tiempo de unix tambien pasa que es un error que se arrastro?
```

### Prompt 5: Repartir el trabajo del WAL

```text
Espera. Con respecto a la WAL lo que creo que voy a hacer es dejarle todo listo a mi compañero para que lo haga él sin tener que depender de cosas que me quedan pendientes a mi. Yo quiero hacer solo las cosas que corresponden a mi parte, como modificar el trait de motor reserva y todo eso. Se me ocurre que src/arranque lo podria hacer él. Lo del cableado no me queda tan claro, porque depende que toque. Que opinas?
```

### Prompt 6: Repasar el benchmark antes del reporte

```text
no me queda claro si eso esta bien que este ahi o eso ahora con el informe o reporte pasarian a estar en ese nuevo documento. Tambien quiero que aprovechemos antes de nada a repasar los resultados del benchmark. Entender que se esta evaluando en cada columna (repasando que significa p99, p50, etc) y entendiendo las unidades
```

```text
Por ejemplo en E2: eventos repartidos, 100 llamadas el throughput de mutex para un hilo es mayor al de referencia. Esto esta bien?
```

```text
Lo de confirmar (10 %) y liberar (90 %) [...] esto no tiene nada que ver con la parte de orquestar la compra y pagar con la api de pagos
```

### Prompt 7: La máquina y la corrida nueva

```text
mi pc tiene 64 hilos, y por eso en el benchmark se mide hasta ahi?
```

```text
Cerre chrome y puse la pc en performance. Mientras se corra el test no toco nada
```

### Prompt 8: Qué entra en el reporte

```text
No se si sea necesario comparar las dos tablas, puedo hablar solo de la ultima y mencionar que se hizo otra pasada y que dio resultados parecidos, que opinas?. O para que seria el programa de comparar_corridas.py?
```

```text
Igualmente con lo de MotorConWal aunque cambie un poco los resultados, la diferencia entre mutex y mpsc no se mantendria practicamente igual, realmente vale la pena incluir esto aca?
```

### Otras consultas (resumidas)

- Si varios nodos escriben sobre el mismo evento, y si las réplicas son solo respaldo o redirigen al líder (en el código actual redirigen con `NoSoyLider`).
- Qué eran las "huérfanas" del WAL y por qué resolverlas es riesgoso.
- Qué cambio de trait hacía falta: el del cliente (cambia una firma) no es lo mismo que agregar métodos para listar eventos.
- Qué cambiaría si en el script final quiero levantar un nodo con `mpsc` en vez de `mutex`.
- Un mensaje para mi compañero con lo que ya está listo y lo que le toca, y una lista de qué queda pendiente.

---

## 3. Resumen de la Respuesta / Propuesta de la IA

- **Plan.** Cinco pasos (mail, listar eventos, analytics, benchmark, WAL), y después reordenado: primero el merge con `main`, porque los siguientes pasos tocan el trait que también implementa `MotorConWal`.
- **Mail.** Flags de falla en `mock_mail` (`--latencia-ms`, `--forzar-error`, `--fallar-primeros`), campo `email` opcional en el pedido, un trait `NotificadorMail`, un cliente TCP de un solo intento, una cola acotada con hilos propios y reintentos, el orquestador avisando después de confirmar, y el cableado en sesión, config y `nodo_backend`. Se sacó el código de conexión repetido a `conexion_lineas.rs`. La compra no se cancela si el mail falla.
- **Lectura del WAL.** La IA leyó `MotorConWal` y encontró cuatro cosas: aplica en memoria y recién después escribe (el log puede quedar en distinto orden y el replay se abortaría), guarda `cliente_id: 0` porque el trait ya no recibe al cliente, el reloj de la sesión era relativo al arranque y no Unix, y el `ResolutorHuerfanas` cobra de verdad si nunca se había cobrado.
- **Lo que me tocaba a mí.** Reloj Unix en la sesión, `desde_estados` en los dos motores y `con_ultimo_pedido`. Con eso queda todo listo para que mi compañero haga el resto.
- **Benchmark.** Repaso columna por columna, corrida completa nueva con el entorno documentado, y un reporte que contrasta las hipótesis H1 a H4 del diseño. Decisión: el servidor usa `MotorMutex`.
- **Verificación.** Antes de cada commit: auditoría de reglas, `fmt`, `clippy -D warnings`, la suite completa y `cargo doc`. Terminó en 49 suites y 315 tests. El benchmark: 270 corridas válidas en 83 segundos.

---

## 4. Análisis Crítico, Errores y Correcciones de los Alumnos

- **¿Qué problemas o limitaciones tenía la propuesta inicial de la IA?**
  - **Tests que pasaban de forma vacía.** Al romper a propósito `desde_estados`, la primera mutación solo hizo fallar 1 test, porque `Evento` guarda los asientos adentro y el `clone()` los conservaba. Con una mutación más fuerte se vio que tres tests (liberar, ticket usado, concurrencia) pasaban aunque no se hubiera recuperado nada. Se les agregaron precondiciones.
  - **Rutas rotas.** Los renombres de documentos del merge y mover la carpeta del experimento dejaron referencias viejas en el README, en comentarios y en el script. Con `todo` el benchmark habría escrito en la carpeta vieja.
  - **Datos de la corrida equivocada.** El reporte citaba el porcentaje de confirmación de la corrida de noviembre (9,93 %) y no el de la nueva (9,95 %). Se detectó al releer.
  - **Explicaciones imprecisas.** Dijo "12 núcleos" cuando son 12 hilos de hardware (6 núcleos con SMT), mezcló dos cambios de trait distintos, y afirmó que los mensajes de error no cambiarían al compartir `conexion_lineas` (sí cambiaron un poco). Dijo que `transicionar` era el lugar para enchufar el WAL, y después se corrigió: el registro tiene que ser uno por operación.
  - **Una conclusión demasiado fuerte.** El reporte decía que había que repetir el benchmark con `MotorConWal` antes de dar la decisión por definitiva. Lo cuestioné, se midió un `sync_data` (unos 0,5 ms), y se reescribió.
- **¿Qué modificaciones o mejoras aplicó el grupo?** 
  - Definí que el mail no cancela la compra (el pago ya está hecho), y elegí la cola acotada, de 1500 mails.
  - Pedí agregar las fallas al mock de mail en esta misma sesión, y avisarle después a mi compañero.
  - Frené el plan del WAL: le dejé a mi compañero el cableado y me quedé solo con los prerrequisitos de mi parte.
  - Cuestioné si el WAL cambiaba la conclusión del benchmark, y eso llevó a medir el costo del disco.
  - Pedí repasar las columnas y unidades antes del reporte, y mis repreguntas corrigieron explicaciones (el 10/90 no es un pago, mis 12 hilos contra los 64 del benchmark).
  - Decidí repetir la corrida con el entorno controlado (Chrome cerrado, gobernador en `performance`), y preferí un reporte más simple, sin script de comparación entre corridas.
  - Hice los commits de a uno, y corrí `fmt`, `clippy` y la suite en cada paso.

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada**: el mail es un efecto posterior a una compra ya confirmada, con entrega "al menos una vez" y reintentos en una cola acotada. El servidor usa `MotorMutex`, y `MotorMpsc` queda como prototipo evaluado. El cableado del WAL lo hace mi compañero a partir de lo que dejé listo.
- **Queda pendiente**:
  - Mi parte: listar eventos y disponibilidad, analytics del dominio, pasar `cliente_id`, `email` y `monto` al WAL, que el pedido lo mande el cliente, y que el orquestador anote las ventas para el batch.
  - De otros: el cableado y las correcciones del decorador (compañero del WAL), la replicación y el failover (Integrante A), y una consulta de pago que no cobre en `mock_pagos` (Integrante 1).
  - Avisar a los Integrantes 1 y 3 de los cambios en sus archivos.
- **Archivos creados/modificados** (solo los míos):
  - `src/compra/`: `resultado_notificacion.rs`, `notificador_mail.rs`, `notificador_mail_sin_envio.rs`, `notificador_mail_tcp.rs`, `notificador_mail_en_cola.rs`, `configuracion_cola_mail.rs`, `registro_mails_fallidos.rs`, `conexion_lineas.rs`, y cambios en `orquestador_compra.rs`, `solicitud_compra.rs`, `gestor_pagos_tcp.rs` y `mod.rs`.
  - `src/mocks/` (`configuracion_mock_mail.rs`, `servidor_mock_mail.rs`), `src/concurrencia/` (`motor_mutex.rs`, `motor_mpsc.rs`), `src/protocolo/reservar_request_json.rs`.
  - `src/red/` (`sesion_cliente.rs`, `config_red.rs`), `src/bin/nodo_backend.rs`, `src/constantes.rs`.
  - Tests nuevos: `test_mock_mail_fallas`, `test_pedido_con_email`, `test_notificador_mail`, `test_notificador_mail_tcp`, `test_notificador_mail_en_cola`, `test_conexion_lineas`, `test_compra_orquestador_mail`, `test_sesion_mail`, `test_sesion_reloj`, `test_sesion_pedidos`, `test_motor_desde_estados`, y los dobles en `tests/falsos/`.
  - `docs/experimentos/02_concurrencia/` (los datos de las dos corridas y `reporte.md`), `docs/09_reglas_dominio.md`, `README.md` y `scripts/correr_benchmark_concurrencia.sh`.
