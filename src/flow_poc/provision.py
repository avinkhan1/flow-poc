"""Owner-level tasks: apply the schema, onboard a tenant, issue a development token."""

import argparse
from datetime import timedelta
from pathlib import Path
from uuid import UUID

import psycopg
from psycopg import sql
from psycopg.rows import TupleRow

from flow_poc.auth import issue_token
from flow_poc.config import Settings

type OwnerConn = psycopg.Connection[TupleRow]

SCHEMA_FILE = Path(__file__).resolve().parents[2] / "db" / "schema.sql"
PARTITIONED_TABLES = ("files", "classifications", "work_items")
DEV_TOKEN_TTL = timedelta(hours=12)


def apply_schema(conn: OwnerConn) -> None:
    conn.execute(SCHEMA_FILE.read_bytes())


def create_tenant(conn: OwnerConn, name: str, weight: int = 1) -> UUID:
    """Insert the tenant and create its partition of every partitioned table."""
    row = conn.execute(
        "INSERT INTO tenants (name, weight) VALUES (%s, %s) RETURNING tenant_id", (name, weight)
    ).fetchone()
    if row is None:
        raise LookupError("tenant insert returned no row")
    tenant_id: UUID = row[0]
    for table in PARTITIONED_TABLES:
        conn.execute(
            sql.SQL("CREATE TABLE {} PARTITION OF {} FOR VALUES IN ({})").format(
                sql.Identifier(f"{table}_{tenant_id.hex}"),
                sql.Identifier(table),
                sql.Literal(str(tenant_id)),
            )
        )
    return tenant_id


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("schema")
    tenant = commands.add_parser("tenant")
    tenant.add_argument("name")
    tenant.add_argument("--weight", type=int, default=1)
    token = commands.add_parser("token")
    token.add_argument("tenant_id", type=UUID)
    args = parser.parse_args()

    settings = Settings()
    if args.command == "token":
        print(issue_token(args.tenant_id, settings.jwt_secret.get_secret_value(), DEV_TOKEN_TTL))
        return
    if settings.owner_database_url is None:
        raise SystemExit("FLOW_OWNER_DATABASE_URL is not set")
    with psycopg.connect(settings.owner_database_url) as conn:
        if args.command == "schema":
            apply_schema(conn)
            print("schema applied")
        else:
            print(create_tenant(conn, args.name, args.weight))


if __name__ == "__main__":
    main()
