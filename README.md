# flow-poc

One slice of a multi-tenant file processing design, as running code: the classify step.
A file is registered, a work row is created for it, a Dispatcher releases work in fair
shares, a worker claims the row, labels the file and marks the row done.

The LLM is replaced by a keyword stub and Pub/Sub by an in-memory queue, so the whole
thing runs on a laptop with one PostgreSQL container.

## Run it

```
cp .env.example .env
docker compose up -d --wait
uv sync
uv run python -m flow_poc.provision schema
uv run python -m flow_poc.provision tenant acme --weight 3
uv run python -m flow_poc.provision token <tenant id printed above>
uv run uvicorn flow_poc.api:create_app --factory --port 8000
uv run python -m flow_poc.pipeline
```

The API serves its own documentation at `http://localhost:8000/docs`.

## Check it

```
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run mypy
```

The tests need the PostgreSQL container. Every test starts from an empty schema in the
`flow_test` database.

## Left out on purpose

- A real LLM call, text extraction and file download.
- Pub/Sub, the dead-letter topic and the batch path.
- A worker extending its lease while it works, and a standby Dispatcher.
- Schema migrations: `db/schema.sql` is applied once to an empty database.
