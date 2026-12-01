<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query DataHub Datasets, Lineage, Glossary and Data Quality in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-datahub/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-datahub/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-datahub/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-datahub?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/datahub/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-datahub</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Datasets, columns, owners, glossary, lineage, assertions and usage from DataHub as SQL.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/datahub/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'datahub' AS datahub (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-datahub@v0.2.0 vgi-datahub-worker'
);

-- Snowflake datasets per schema (platform pushes down)
SELECT schema, count(*) AS tables
FROM datahub.main.datasets
WHERE platform = 'snowflake'
GROUP BY schema
ORDER BY tables DESC;

-- Datasets nobody owns
SELECT qualified_name, domain
FROM datahub.main.datasets
WHERE len(owners) = 0 AND NOT deprecated
ORDER BY qualified_name;

-- Columns tagged PII
SELECT qualified_name, column_name
FROM datahub.main.columns
WHERE list_contains(tags, 'pii')
ORDER BY qualified_name, column_name;
```

## Connect to DataHub

Every table and the `search` / `lineage` functions read one secret of type `datahub`:

| Field | Meaning |
|---|---|
| `GMS_URL` | DataHub's metadata service (GMS) root. Self-hosted: `http://localhost:8080`. DataHub Cloud: `https://<tenant>.acryl.io/gms`. GraphQL goes to `<GMS_URL>/api/graphql`. |
| `FRONTEND_URL` | The DataHub UI root (e.g. `http://localhost:9002`). Used to build each row's `url`; if `GMS_URL` is unset, GraphQL goes to `<FRONTEND_URL>/api/v2/graphql`. For a DataHub Cloud `.../gms` URL the frontend is derived automatically. |
| `TOKEN` | A personal access token (DataHub UI → Settings → Access Tokens), sent as `Authorization: Bearer`. Redacted in `duckdb_secrets()`; never logged or stored in scan state. |
| `PAGE_SIZE` | Entities per scroll page (1–1000, default 100). |

```sql
CREATE SECRET datahub (TYPE datahub, GMS_URL 'https://acme.acryl.io/gms', TOKEN '...');
```

Keep one `datahub` secret per session (`CREATE OR REPLACE SECRET` to switch servers).
`429 Too Many Requests` and 5xx responses are retried with exponential backoff, honouring
`Retry-After`.

## Documentation

- **[Orchard: Query DataHub Datasets, Lineage, Glossary and Data Quality](https://query.farm/products/orchard/connectors/datahub/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/datahub/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
