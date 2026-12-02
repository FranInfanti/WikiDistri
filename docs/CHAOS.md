# Prueba de caídas con `chaos.py`

Este script prueba la tolerancia a fallos haciendo que contenedores Docker terminen de forma abrupta en puntos definidos por `fault_tolerance.crash(at=...)`.

No reinicia los contenedores. Debe haber un mecanismo de reinicio activo, como el watchdog o  manualmente.

## Requisitos

Ejecutar desde la raíz del proyecto:

```bash
cd /ruta/a/WikiDistri
python3 scripts/chaos.py --help
```

Requisitos:

- Docker con acceso al demonio.
- Contenedores ejecutándose mediante Docker Compose.
- Python 3.11 o superior, por el módulo `tomllib`.
- Los servicios deben tener configurado `CRASH_NAME` y `CRASH_CONTROL_DIR=/crash_control`.
- La configuración predeterminada se lee desde `config/chaos.toml`.

## Uso básico

Iniciar Docker Compose y, en otra terminal, ejecutar:

```bash
python3 scripts/chaos.py
```

Esto usa:

- `config/chaos.toml`.
- Todos los grupos y contenedores definidos en `[groups]`.
- Todos los puntos definidos en `[group_points]`.
- Los valores de intervalos y límites definidos en TOML.

Detener la prueba con `Ctrl+C`. El script desarma los procesos todavía activos y muestra un resumen de crashes, kills forzados y cancelaciones.

## Ejemplos

Usar otro archivo de configuración:

```bash
python3 scripts/chaos.py --config config/chaos.toml
```

Crashear solo un grupo:

```bash
python3 scripts/chaos.py --processes readers
python3 scripts/chaos.py --processes filters sum_amount
```

Crashear contenedores específicos:

```bash
python3 scripts/chaos.py --processes word_reader_0 sum_count_3
```

Limitar los puntos probados:

```bash
python3 scripts/chaos.py --points BEFORE_SAVE_PENDING AFTER_SAVE_PENDING
```

Limitar la cantidad total de crashes:

```bash
python3 scripts/chaos.py --max-crashes 5
```

Usar una semilla para repetir una secuencia:

```bash
python3 scripts/chaos.py --seed 42
```

## Funcionamiento

El script usa dos tipos de puntos.

### Puntos DATA

Son los puntos con timeout definido en `[point_timeouts]`.

Para cada punto, arma un contenedor y espera hasta que llegue a ese punto:

- Si el proceso llega al punto, termina mediante `os._exit(1)`.
- Si vence el timeout, el script ejecuta `docker kill` sobre el contenedor.
- Después espera `interval` antes de continuar.

Los puntos DATA pueden forzar fallos incluso cuando el proceso no alcanzó el punto esperado.

### Puntos EOF

Son los puntos que no tienen timeout en `[point_timeouts]`.

El script selecciona un punto EOF para un grupo completo y arma varios contenedores del grupo, respetando `min_alive`. Cuando uno llega al punto:

- Ese contenedor crashea.
- Los archivos de control restantes del grupo se desarman.
- Se espera `interval` antes de procesar el siguiente evento EOF.

Esto permite probar fallos coordinados al finalizar cada fase del sistema.

## Configuración `config/chaos.toml`

### `[chaos]`

```toml
[chaos]
interval = 10.0
min_alive = 3
control_dir = "/crash_control"
default_data_timeout = 5.0
```

- `interval`: segundos de espera entre intentos.
- `min_alive`: contenedores mínimos que deben seguir vivos dentro de un grupo. Por ejemplo, si el grupo tiene 5 contenedores y `min_alive = 3`, como máximo se pueden armar 2.
- `control_dir`: directorio dentro de los contenedores donde se escriben los archivos de control.
- `default_data_timeout`: timeout usado por puntos DATA que no tengan valor específico en `[point_timeouts]`.

### `[groups]`

Asigna nombres de contenedores a grupos:

```toml
[groups]
readers = ["word_reader_0", "word_reader_1"]
filters = ["filter_0", "filter_1"]
```

El nombre de un grupo puede pasarse directamente con `--processes readers`. Si se pasa un nombre de contenedor exacto, también se acepta.

### `[group_points]`

Define qué puntos puede usar cada grupo:

```toml
[group_points]
readers = ["BEFORE_SAVE_PENDING", "AFTER_SAVE_PENDING", "AFTER_EOF_ACK"]
filters = ["BEFORE_SAVE_PENDING", "AFTER_DATA_COMPLETED"]
```

Los puntos deben coincidir con llamadas reales a `fault_tolerance.crash(at=...)`. Un punto inexistente no provocará que el contenedor crasheé.

Cuando se usa `--points`, cada punto sigue limitado por los puntos admitidos para su grupo.

### `[point_timeouts]`

Define qué puntos son DATA y su timeout:

```toml
[point_timeouts]
BEFORE_SAVE_PENDING = 10.0
AFTER_DATA_COMPLETED = 15.0
```

- Un punto presente con `float > 0` se considera DATA.
- Un punto ausente se considera EOF.
- Un punto presente con `0` o negativo usa `default_data_timeout`.
- No se usa `null` ni `None`; TOML no admite esos valores.

Ejemplo de clasificación:

- `BEFORE_SAVE_PENDING = 10.0`: punto DATA, espera hasta 10 segundos.
- `BEFORE_SAVE_EOF`: no está en `[point_timeouts]`, por lo tanto es EOF.

## Modos de armado

El script admite dos formas de crear los archivos de control:

```bash
python3 scripts/chaos.py --arm-via exec
python3 scripts/chaos.py --arm-via volume
```

- `exec`: ejecuta `docker exec` dentro de cada contenedor. Es el modo predeterminado y no requiere un volumen compartido.
- `volume`: escribe los archivos desde el host. Solo funciona si `./crash_control` o el directorio indicado coincide con el volumen compartido por los contenedores.

Cuando se usa `volume`, el directorio host predeterminado está determinado por el script y debe coincidir con el montaje configurado en Docker Compose.