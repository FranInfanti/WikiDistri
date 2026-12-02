# WikiDistri

To download a specific amount of files per language use:

```bash
docker compose run --build --rm -e FILES_PER_LANGUAGE=1 dataset-downloader
```

To run the client use:

```bash
docker compose up --build client_0
```

> [!TIP]
> To restore a previous execution, configure the following environment in the [docker-compose.yml](docker-compose.yml)
> ```
> RUN_ID=id_of_the_client
> ```

To run the whole system, including the clients, use:

```bash
docker compose --profile client up --build
```

## Pruebas de tolerancia a fallos

Para configurar y ejecutar crashes controlados con Docker, consultá [docs/CHAOS.md](docs/CHAOS.md). El script usa `scripts/chaos.py` y la configuración `config/chaos.toml`.
