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

## Fault Tolerance Testing

The project supports fault tolerance testing through controlled crash simulations in Docker containers.

For instructions on configuring and running these tests, refer to the [Chaos Testing Guide](docs/CHAOS.md).

Tests are executed using `scripts/chaos.py`, with parameters defined in `config/chaos.toml`.