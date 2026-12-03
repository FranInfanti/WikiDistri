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

## Notebook output generation

The `notebook` service generates the five expected CSV files from the downloaded Parquet dataset. The number of files processed per language is configurable with `FILES_PER_LANGUAGE` in `docker-compose.yml`:

```yaml
notebook:
  environment:
    PER_LANGUAGE_SAMPLE_AMOUNT: ${FILES_PER_LANGUAGE:-1}
```

Run the notebook with the default of 1 file per language:

```bash
docker compose --profile notebook run --build --rm notebook
```

Run it with another amount:

```bash
FILES_PER_LANGUAGE=5 docker compose --profile notebook run --build --rm notebook
```

For example, `FILES_PER_LANGUAGE=5` processes up to 5 English Parquet files and 5 French Parquet files. The results are written to:

```text
output/expected_<amount>/
```

To download the corresponding dataset first:

```bash
FILES_PER_LANGUAGE=5 docker compose run --build --rm dataset-downloader
```

The environment variable must match the number of downloaded files used to generate the expected output.