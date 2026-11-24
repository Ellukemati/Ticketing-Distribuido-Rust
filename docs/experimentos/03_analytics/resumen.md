# Resumen del benchmark de analytics

Corridas totales: 100. Cada celda es la mediana de las repeticiones de una combinación. "Caída" compara el throughput de ventas contra la misma variante sin lectores. Con pausa 0 cada lector consulta sin parar (el peor caso); con pausa mayor consulta una vez por esa cantidad de microsegundos. "Núcleos medios" es la CPU de todos los hilos dividida por la duración de la ventana.

## Evento de 200 asientos

| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 0 | 0 | 3218770 | base | 9.89 | 0 | 0.00 | 0.00 | 3.6 |
| mutex | 1 | 0 | 2334541 | -27.5 % | 12.66 | 629922 | 0.35 | 12.86 | 4.3 |
| mutex | 4 | 0 | 1317234 | -59.1 % | 18.96 | 1643681 | 0.33 | 18.34 | 6.6 |
| mutex | 4 | 1000 | 2943163 | -8.6 % | 10.20 | 3777 | 0.83 | 15.94 | 3.6 |
| mutex | 8 | 0 | 806207 | -75.0 % | 27.28 | 2036397 | 0.81 | 26.33 | 9.4 |
| mpsc | 0 | 0 | 425201 | base | 15.64 | 0 | 0.00 | 0.00 | 3.0 |
| mpsc | 1 | 0 | 436006 | +2.5 % | 15.72 | 109106 | 8.76 | 15.50 | 3.7 |
| mpsc | 4 | 0 | 288068 | -32.3 % | 20.22 | 287733 | 13.76 | 20.23 | 3.8 |
| mpsc | 4 | 1000 | 447039 | +5.1 % | 15.55 | 3745 | 11.06 | 20.65 | 3.1 |
| mpsc | 8 | 0 | 188410 | -55.7 % | 28.61 | 376806 | 20.54 | 28.60 | 3.8 |

## Evento de 50000 asientos

| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 0 | 0 | 3288610 | base | 9.81 | 0 | 0.00 | 0.00 | 3.6 |
| mutex | 1 | 0 | 2369958 | -27.9 % | 12.41 | 651194 | 0.33 | 12.65 | 4.3 |
| mutex | 4 | 0 | 1274286 | -61.3 % | 19.50 | 1610343 | 0.36 | 18.33 | 6.6 |
| mutex | 4 | 1000 | 2962202 | -9.9 % | 10.15 | 3778 | 0.89 | 15.14 | 3.6 |
| mutex | 8 | 0 | 834272 | -74.6 % | 27.09 | 2104477 | 0.62 | 25.82 | 9.4 |
| mpsc | 0 | 0 | 447820 | base | 15.39 | 0 | 0.00 | 0.00 | 3.1 |
| mpsc | 1 | 0 | 450517 | +0.6 % | 15.76 | 111894 | 8.61 | 15.50 | 3.7 |
| mpsc | 4 | 0 | 290818 | -35.1 % | 20.05 | 290593 | 13.68 | 19.97 | 3.8 |
| mpsc | 4 | 1000 | 435923 | -2.7 % | 15.97 | 3746 | 11.13 | 23.05 | 3.1 |
| mpsc | 8 | 0 | 184905 | -58.7 % | 30.07 | 369877 | 20.81 | 30.08 | 3.8 |
