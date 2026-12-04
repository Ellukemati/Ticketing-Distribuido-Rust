# Resumen del benchmark de analytics

Corridas totales: 150. Cada celda es la mediana de las repeticiones de una combinación. "Caída" compara el throughput de ventas contra la misma variante sin lectores. Con pausa 0 cada lector consulta sin parar (el peor caso); con pausa mayor consulta una vez por esa cantidad de microsegundos. "Núcleos medios" es la CPU de todos los hilos dividida por la duración de la ventana.

## Evento de 200 asientos

| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 0 | 0 | 3549890 | base | 9.63 | 0 | 0.00 | 0.00 | 3.6 |
| mutex | 1 | 0 | 2572454 | -27.5 % | 11.04 | 685656 | 0.32 | 10.92 | 4.3 |
| mutex | 4 | 0 | 1381171 | -61.1 % | 18.37 | 1671755 | 0.36 | 17.89 | 6.6 |
| mutex | 4 | 1000 | 3441769 | -3.0 % | 9.74 | 3778 | 0.62 | 14.08 | 3.6 |
| mutex | 8 | 0 | 885026 | -75.1 % | 24.56 | 2192210 | 0.57 | 23.89 | 9.7 |
| mpsc | 0 | 0 | 465317 | base | 14.31 | 0 | 0.00 | 0.00 | 3.1 |
| mpsc | 1 | 0 | 465052 | -0.1 % | 15.22 | 116629 | 8.29 | 15.09 | 3.7 |
| mpsc | 4 | 0 | 318230 | -31.6 % | 17.49 | 317906 | 12.57 | 17.41 | 4.1 |
| mpsc | 4 | 1000 | 469296 | +0.9 % | 14.42 | 3749 | 9.91 | 18.88 | 3.1 |
| mpsc | 8 | 0 | 197713 | -57.5 % | 25.96 | 395352 | 19.75 | 25.84 | 3.8 |

## Evento de 50000 asientos

| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 0 | 0 | 3544510 | base | 9.59 | 0 | 0.00 | 0.00 | 3.6 |
| mutex | 1 | 0 | 2572161 | -27.4 % | 11.06 | 681822 | 0.34 | 10.99 | 4.3 |
| mutex | 4 | 0 | 1388217 | -60.8 % | 18.18 | 1656608 | 0.37 | 17.76 | 6.6 |
| mutex | 4 | 1000 | 3415726 | -3.6 % | 9.75 | 3777 | 0.68 | 14.11 | 3.6 |
| mutex | 8 | 0 | 881347 | -75.1 % | 24.61 | 2187045 | 0.61 | 23.87 | 9.6 |
| mpsc | 0 | 0 | 489357 | base | 13.82 | 0 | 0.00 | 0.00 | 3.1 |
| mpsc | 1 | 0 | 471915 | -3.6 % | 14.93 | 116808 | 8.31 | 14.93 | 3.7 |
| mpsc | 4 | 0 | 320678 | -34.5 % | 17.46 | 320578 | 12.27 | 17.38 | 4.1 |
| mpsc | 4 | 1000 | 484832 | -0.9 % | 14.13 | 3749 | 9.96 | 18.79 | 3.2 |
| mpsc | 8 | 0 | 197659 | -59.6 % | 26.16 | 395257 | 19.78 | 26.09 | 3.8 |

## Evento de 50000 asientos (40000 vendidas previas)

| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 0 | 0 | 3468471 | base | 9.70 | 0 | 0.00 | 0.00 | 3.6 |
| mutex | 1 | 0 | 76 | -100.0 % | 976666.96 | 5278 | 188.01 | 204.18 | 1.0 |
| mutex | 4 | 0 | 16 | -100.0 % | 1000618.41 | 5280 | 187.59 | 200.07 | 1.0 |
| mutex | 4 | 1000 | 1288820 | -62.8 % | 15.73 | 3193 | 192.55 | 238.71 | 2.0 |
| mutex | 8 | 0 | 28 | -100.0 % | 1001343.91 | 5250 | 187.78 | 206.64 | 1.0 |
| mpsc | 0 | 0 | 502049 | base | 13.38 | 0 | 0.00 | 0.00 | 3.2 |
| mpsc | 1 | 0 | 20478 | -95.9 % | 216.96 | 5016 | 199.47 | 217.87 | 1.1 |
| mpsc | 4 | 0 | 5198 | -99.0 % | 810.76 | 5177 | 770.62 | 808.32 | 1.1 |
| mpsc | 4 | 1000 | 170819 | -66.0 % | 201.35 | 3179 | 200.19 | 246.17 | 1.8 |
| mpsc | 8 | 0 | 2620 | -99.5 % | 1562.00 | 5226 | 1530.20 | 1564.04 | 1.0 |
