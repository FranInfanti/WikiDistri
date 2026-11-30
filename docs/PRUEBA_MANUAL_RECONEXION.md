# Prueba manual de reconexión del cliente

Todos los comandos se ejecutan desde la raíz de WikiDistri, con Docker Desktop
abierto. Se usa el cliente habitual, sin scripts de demo. Necesitás dos terminales.

## 1. La entrada: seis artículos

El único dataset de ejemplo es `examples/reconnection/articles.parquet`, con seis
filas. El cliente consume Parquet; no hay que descargar Kaggle ni generar CSV.

| Orden | Nombre | Idioma | Fecha | Abstract | Sección |
| --- | --- | --- | --- | --- | --- |
| 1 | Alpha | en | 2019-01-01 | apple apple banana | Biography |
| 2 | Bravo | fr | 2020-01-01 | apple cerise | Biographie |
| 3 | Charlie | en | 2020-06-01 | banana delta | — |
| 4 | Delta | fr | 2018-01-01 | apple delta | — |
| 5 | Echo | en | 2022-01-01 | apple banana cerise delta echo | — |
| 6 | Foxtrot | fr | 2022-01-01 | echo | — |

Las URL son `https://example.test/alpha`, etc., con los nombres en minúsculas.
Todos tienen `image=null`: la consulta 2 devuelve filas sin descargar imágenes.

## 2. Construir y arrancar

```sh
mkdir -p input output
cp examples/reconnection/articles.parquet input/reconnection.parquet
docker compose build
docker compose build client_0
docker compose up -d --wait
docker compose ps -a
```

El perfil `client` mantiene el cliente separado del arranque de las etapas.
RabbitMQ debe estar healthy; las demás etapas deben seguir Up.

Podés abrir el contenido real del Parquet desde la terminal:

```sh
docker compose run --rm --no-deps client_0 python -c \
  'import pyarrow.parquet as pq; t = pq.read_table("/app/input/reconnection.parquet"); print("Filas:", t.num_rows); print(t.to_pandas().to_string(index=False))'
```

## 3. Caída durante la subida

### Terminal 1: enviar el primer lote y esperar

```sh
docker compose run --rm --no-deps --name cliente-manual \
  -e RUN_ID=manual_subida_01 \
  -e INPUT_PARQUET=/app/input/reconnection.parquet \
  -e BATCH_SIZE=2 -e PARQUET_BATCH_SIZE=2 \
  -e SEND_BATCH_DELAY_SECONDS=3600 \
  client_0
```

Esperá `Sent batch: 2 articles` y `Diagnostic pause after batch: 3600.0 seconds`.
Se enviaron Alpha y Bravo. La demora es una opción de diagnóstico: da una hora
para mirar los archivos y matar el proceso sin depender de acertar el momento.
Mientras tanto puede recibir resultados de esos artículos.

### Terminal 2: ver lo enviado y recibido

```sh
ls -lh output/client_0/run_manual_subida_01/
cat output/client_0/run_manual_subida_01/query_1.csv.partial
cat output/client_0/run_manual_subida_01/query_2.csv.partial
```

En la terminal 1 se ve un único `Sent batch: 2 articles`, seguido de la pausa.
El ACK inicial indica `articles_sent=0 eof_sent=False`. Como la entrada se lee
en orden, el primer lote contiene Alpha y Bravo. El ACK al reconectar confirmará
cuántos artículos aceptó realmente el gateway.

Los `.partial` pueden estar vacíos aunque haya respuestas recibidas, porque las
escrituras CSV usan búfer. Su tamaño no sirve para demostrar ausencia de recepción.

### Terminal 2: provocar la caída

```sh
docker kill --signal KILL cliente-manual
```

La terminal 1 sale con código 137. Dejá funcionando el gateway y todos los workers.
El gateway puede registrar un error de socket por esta caída deliberada.

Volvé a mirar los archivos, incluso unos segundos después:

```sh
wc -c output/client_0/run_manual_subida_01/*.partial
cat output/client_0/run_manual_subida_01/session.json
```

No aparecen nuevas recepciones ni cambian los archivos del cliente muerto.
`completed` sigue en `false`. Los workers pueden seguir procesando los artículos
aceptados; el gateway retiene sus respuestas. `session.json` no guarda el contador
de artículos: ese progreso está en memoria del gateway.

### Terminal 1: reconectar y enviar el resto

Se conserva el mismo RUN_ID, cliente, entrada y tamaño de lote. Esta vez se omite
la demora de diagnóstico:

```sh
docker compose run --rm --no-deps --name cliente-manual \
  -e RUN_ID=manual_subida_01 \
  -e INPUT_PARQUET=/app/input/reconnection.parquet \
  -e BATCH_SIZE=2 -e PARQUET_BATCH_SIZE=2 \
  client_0
echo $?
```

Debe mostrar `Session ACK: articles_sent=2 eof_sent=False`, omitir los dos
artículos aceptados y terminar con código 0. La coordinación del pipeline puede
tardar varios segundos aunque la entrada sea pequeña.

En la terminal 1 debe verse:

```text
Session ACK: articles_sent=2 eof_sent=False
Skipping 2 articles already accepted by Gateway
Sent batch: 2 articles
Sent batch: 2 articles
```

El ACK demuestra que sólo se habían aceptado dos artículos antes de la caída.
Los dos lotes nuevos completan los cuatro restantes. En la terminal 2 podés seguir
el procesamiento con `docker compose logs -f gateway`; `Ctrl+C` sale de los logs.

Los resultados de Alpha/Bravo pueden recibirse otra vez: el cliente reconstruye
los CSV desde cero con el replay del gateway. No deben duplicarse en los CSV finales.

```sh
docker compose logs gateway | grep -E 'Reconnected|Upload completed|All jobs finished'
cat output/client_0/run_manual_subida_01/session.json
find output/client_0/run_manual_subida_01 -name '*.partial'
wc -l output/client_0/run_manual_subida_01/query_*.csv
```

El gateway reutiliza el mismo req_id, acepta seis artículos en total y termina las
cinco consultas. `completed` queda en `true`, no hay `.partial`, y las cantidades
de filas de las consultas 1 a 5 son **2, 2, 4, 5, 1**.

## 4. Las cinco respuestas exactas

Abrí cada archivo con `cat`. El orden puede variar en las consultas 1, 2, 3 y 5;
en la consulta 4 debe respetarse el orden indicado. No hay encabezados.

### query_1.csv

```sh
cat output/client_0/run_manual_subida_01/query_1.csv
```

```csv
https://example.test/alpha,2019-01-01 00:00:00
https://example.test/charlie,2020-06-01 00:00:00
```

### query_2.csv

```sh
cat output/client_0/run_manual_subida_01/query_2.csv
```

```csv
Alpha,https://example.test/alpha,
Bravo,https://example.test/bravo,
```

La última columna queda vacía porque no hay imagen.

### query_3.csv

```sh
cat output/client_0/run_manual_subida_01/query_3.csv
```

```csv
apple
cerise
delta
echo
```

### query_4.csv

```sh
cat output/client_0/run_manual_subida_01/query_4.csv
```

```csv
apple,4
banana,3
delta,3
cerise,2
echo,2
```

Se cuenta presencia por artículo: `apple apple` en Alpha cuenta una vez.

### query_5.csv

```sh
cat output/client_0/run_manual_subida_01/query_5.csv
```

```csv
https://example.test/echo,5
```

La media de palabras de los cuatro artículos anteriores a 2021 es
`(3 + 2 + 2 + 2) / 4 = 2,25`. Entre los posteriores, Echo tiene cinco palabras
y supera esa media; Foxtrot tiene una y no la supera.

## 5. Caída después de enviar todo, sin leer resultados

Sí, puede ocurrir: subir la entrada y leer resultados son tareas independientes.
Esta prueba retrasa la lectura de resultados, después del HELLO/ACK inicial.
La aplicación no consume respuestas DATA, aunque puedan llegar al búfer TCP
del sistema operativo. No equivale a impedir la llegada de paquetes de red.

### Terminal 1: subir los seis artículos sin leer las respuestas

```sh
docker compose run --rm --no-deps --name cliente-manual \
  -e RUN_ID=manual_respuestas_01 \
  -e INPUT_PARQUET=/app/input/reconnection.parquet \
  -e BATCH_SIZE=2 -e PARQUET_BATCH_SIZE=2 \
  -e RECEIVE_RESULTS_DELAY_SECONDS=3600 \
  client_0
```

### Terminal 2: comprobar el envío completo

```sh
docker compose logs -f gateway
```

La terminal 1 debe mostrar tres `Sent batch: 2 articles` y la pausa antes de leer
resultados. En el gateway debe aparecer `Upload completed ... articles_sent=6`.
La pausa ocurre después del ACK inicial y antes de abrir los CSV o leer resultados.
Mientras dure, la aplicación no consume respuestas DATA.

Esperá el nuevo `All jobs finished` asociado al req_id de `manual_respuestas_01`;
`Accepted client connection` relaciona ese RUN_ID con el req_id.
Así comprobás que los resultados ya existen antes de matar al cliente.

Salí de los logs con `Ctrl+C` y ejecutá:

```sh
docker kill --signal KILL cliente-manual
```

### Terminal 1: reconectar sin demora

```sh
docker compose run --rm --no-deps --name cliente-manual \
  -e RUN_ID=manual_respuestas_01 \
  -e INPUT_PARQUET=/app/input/reconnection.parquet \
  -e BATCH_SIZE=2 -e PARQUET_BATCH_SIZE=2 \
  client_0
echo $?
```

Debe mostrar `Session ACK: articles_sent=6 eof_sent=True` y salir con código 0.
No debe aparecer ningún `Sent batch`: el cliente no vuelve a subir la entrada.
Recibe los resultados guardados y completa los cinco CSV.

```sh
cat output/client_0/run_manual_respuestas_01/session.json
wc -l output/client_0/run_manual_respuestas_01/query_*.csv
```

Las cinco respuestas deben ser exactamente las de la sección 4.

## 6. Apagar y limpiar estas dos pruebas

Ejecutá esto sólo al terminar ambos casos, nunca entre una caída y su reconexión:

```sh
docker compose --profile client down --volumes --remove-orphans
rm -rf output/client_0/run_manual_subida_01 output/client_0/run_manual_respuestas_01
rm -f input/reconnection.parquet
```

Se conserva el dataset original de seis filas en `examples/reconnection/`.
Para repetir, volvé al paso 2. Si conservás las runs anteriores, elegí IDs nuevos
en todos los comandos: una run completada no admite reutilización de su ID.

## Qué cubre esta prueba

- El mismo gateway permanece activo desde el primer envío hasta la reconexión.
- El progreso y los resultados retenidos viven en memoria del gateway; su reinicio
  no está cubierto. Tampoco se cubren fallas de publicación parcial del broker.
- No cambies la entrada ni su orden al retomar.
- Los CSV pueden quedar vacíos temporalmente por buffering. Su contenido final,
  el código de salida 0 y `completed=true` confirman que la salida se completó.
- Los logs de envío indican escritura al socket; el ACK de reconexión confirma
  el progreso aceptado por el gateway. No son evidencia de procesamiento terminado.
- Sin las variables de diagnóstico no hay demoras adicionales.
