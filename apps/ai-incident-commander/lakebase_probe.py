"""Lakebase (Postgres) binding probe for the deployment app.

``GET /probe/lakebase`` proves, inside the running app process and under the
app service principal only:

- the Databricks Apps runtime injected the ``PG*`` connection settings for
  the bound ``postgres`` resource (``PGHOST``, ``PGPORT``, ``PGDATABASE``,
  ``PGUSER``, and optionally ``PGSSLMODE``);
- the app service principal itself mints a short-lived OAuth database
  credential through the SDK (``generate_database_credential``) for the
  pinned Lakebase endpoint, and that token is used only as the in-memory
  PostgreSQL password for this one connection -- it is never logged,
  persisted, echoed, or accepted from request input, a CLI, or a notebook;
- one bounded read-only round trip succeeds: ``SELECT 1`` plus the
  effective ``current_user``/``current_database`` and the database
  privileges and role attributes actually observed for that identity.

The response carries only closed status labels, a reduced identity form,
the observed database name, privilege/attribute booleans and latency. No
row data beyond the ``SELECT 1`` result, no host, and no credential or
exception message ever leaves this module. Every failure is a closed label
with the exception class name (and SQLSTATE when present) only.
"""

from __future__ import annotations

import hashlib
import importlib.util
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timezone

LAKEBASE_CONNECT_TIMEOUT_S = 30.0

_PG_REQUIRED_VARS = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER")

_CAPABILITY_SQL = (
    "SELECT current_user::text, current_database(),"
    " has_database_privilege(current_user::text, current_database(), 'CONNECT'),"
    " has_database_privilege(current_user::text, current_database(), 'CREATE'),"
    " COALESCE((SELECT rolcanlogin FROM pg_roles WHERE rolname = current_user), false),"
    " COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname = current_user), false),"
    " COALESCE((SELECT rolcreatedb FROM pg_roles WHERE rolname = current_user), false),"
    " COALESCE((SELECT rolcreaterole FROM pg_roles WHERE rolname = current_user), false),"
    " COALESCE((SELECT rolbypassrls FROM pg_roles WHERE rolname = current_user), false)"
)

# A credential minter turns the pinned endpoint path into a short-lived
# database token. A connector opens one PostgreSQL connection with that
# token. Tests replace both so no test touches the network or a credential.
CredentialMinter = Callable[[str], str]
Connector = Callable[..., object]


def _observed_at() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _reduced_identifier(value: str) -> dict[str, str] | None:
    """Reduced form of an identity, identical in shape to the app probe's."""
    if not value:
        return None
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
    return {"sha256_prefix16": digest[:16], "suffix4": value[-4:]}


def _reduced_error(error: BaseException) -> dict[str, object]:
    """Closed error shape: class name plus a message fingerprint, never text."""
    reduced: dict[str, object] = {
        "error_type": type(error).__name__,
        "error_message_reduced": "sha256:"
        + hashlib.sha256(
            str(error).encode("utf-8", errors="replace")
        ).hexdigest()[:16],
    }
    sqlstate = getattr(error, "sqlstate", None)
    if isinstance(sqlstate, str) and sqlstate:
        reduced["sqlstate"] = sqlstate
    return reduced


def _sdk_mint_credential(endpoint: str) -> str:
    """Mint a short-lived database credential under the runtime identity.

    ``WorkspaceClient()`` uses only the OAuth credentials the Databricks
    Apps runtime injects for the app service principal. The token is
    returned to the caller for immediate in-memory use and nothing else.
    """
    from databricks.sdk import WorkspaceClient

    credential = WorkspaceClient().postgres.generate_database_credential(
        endpoint=endpoint
    )
    token = getattr(credential, "token", None)
    if not isinstance(token, str) or not token:
        raise ValueError("empty database credential token")
    return token


def mint_database_credential(endpoint: str) -> str:
    """Mint a short-lived database credential under the runtime identity."""
    return _sdk_mint_credential(endpoint)


def connect_postgres(
    *,
    host: str,
    port: int,
    dbname: str,
    user: str,
    password: str,
    sslmode: str,
    connect_timeout_s: float,
) -> object:
    """Open one PostgreSQL connection; the password never leaves the caller."""
    return _psycopg_connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        sslmode=sslmode,
        connect_timeout_s=connect_timeout_s,
    )


def _psycopg_connect(
    *,
    host: str,
    port: int,
    dbname: str,
    user: str,
    password: str,
    sslmode: str,
    connect_timeout_s: float,
) -> object:
    import psycopg

    return psycopg.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        sslmode=sslmode,
        connect_timeout=connect_timeout_s,
        autocommit=True,
    )


def run_lakebase_probe(
    env: Mapping[str, str],
    *,
    credential_minter: CredentialMinter | None = None,
    connector: Connector | None = None,
    connect_timeout_s: float = LAKEBASE_CONNECT_TIMEOUT_S,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """One bounded Lakebase round trip under the app service principal.

    Fails closed before any mint or connection attempt when the runtime did
    not inject the binding settings. The returned mapping carries no
    credential, host, or exception message.
    """
    base: dict[str, object] = {"observed_at": _observed_at()}
    missing = [name for name in _PG_REQUIRED_VARS if not env.get(name, "")]
    if missing:
        return {
            **base,
            "status": "LAKEBASE_BINDING_MISSING",
            "error_class": "NOT_ATTEMPTED",
            "missing_pg_vars": missing,
        }
    endpoint = env.get("LAKEBASE_ENDPOINT", "")
    if not endpoint:
        return {
            **base,
            "status": "LAKEBASE_ENDPOINT_MISSING",
            "error_class": "CONFIGURATION_MISSING",
        }
    try:
        port = int(env["PGPORT"])
    except ValueError:
        return {
            **base,
            "status": "LAKEBASE_CONFIG_INVALID",
            "error_class": "CONFIGURATION_MISSING",
        }

    started = clock()
    minter = credential_minter
    if minter is None:
        if importlib.util.find_spec("databricks.sdk") is None:
            return {
                **base,
                "status": "SDK_UNAVAILABLE",
                "error_class": "DEPENDENCY_MISSING",
                "latency_ms": round((clock() - started) * 1000),
            }
        minter = _sdk_mint_credential
    try:
        token = minter(endpoint)
    except Exception as error:
        return {
            **base,
            "status": "CREDENTIAL_MINT_FAILED",
            "error_class": "AUTH_FAILED",
            "latency_ms": round((clock() - started) * 1000),
            **_reduced_error(error),
        }
    if not isinstance(token, str) or not token:
        return {
            **base,
            "status": "CREDENTIAL_MINT_FAILED",
            "error_class": "AUTH_FAILED",
            "error_type": "EmptyCredential",
            "latency_ms": round((clock() - started) * 1000),
        }

    connect = connector
    if connect is None:
        if importlib.util.find_spec("psycopg") is None:
            return {
                **base,
                "status": "DRIVER_UNAVAILABLE",
                "error_class": "DEPENDENCY_MISSING",
                "latency_ms": round((clock() - started) * 1000),
            }
        connect = _psycopg_connect
    try:
        connection = connect(
            host=env["PGHOST"],
            port=port,
            dbname=env["PGDATABASE"],
            user=env["PGUSER"],
            password=token,
            sslmode=env.get("PGSSLMODE") or "require",
            connect_timeout_s=connect_timeout_s,
        )
    except Exception as error:
        return {
            **base,
            "status": "CONNECT_FAILED",
            "error_class": "CONNECT_FAILED",
            "latency_ms": round((clock() - started) * 1000),
            **_reduced_error(error),
        }

    try:
        with connection.cursor() as cursor:  # type: ignore[attr-defined]
            cursor.execute("SELECT 1")
            select_one_row = cursor.fetchone()
            cursor.execute(_CAPABILITY_SQL)
            capability_row = cursor.fetchone()
    except Exception as error:
        return {
            **base,
            "status": "QUERY_FAILED",
            "error_class": "QUERY_FAILED",
            "latency_ms": round((clock() - started) * 1000),
            **_reduced_error(error),
        }
    finally:
        try:
            connection.close()  # type: ignore[attr-defined]
        except Exception:
            pass

    latency_ms = round((clock() - started) * 1000)
    if not select_one_row or select_one_row[0] != 1:
        return {
            **base,
            "status": "SELECT_1_UNEXPECTED",
            "error_class": "QUERY_FAILED",
            "latency_ms": latency_ms,
        }
    if capability_row is None or len(capability_row) < 9:
        return {
            **base,
            "status": "QUERY_FAILED",
            "error_class": "QUERY_FAILED",
            "stage": "capability",
            "latency_ms": latency_ms,
        }
    current_user = capability_row[0] if isinstance(capability_row[0], str) else ""
    current_database = (
        capability_row[1] if isinstance(capability_row[1], str) else ""
    )
    return {
        **base,
        "status": "OK",
        "error_class": "NONE",
        "latency_ms": latency_ms,
        "select_1_ok": True,
        "endpoint_configured": True,
        "identity": {
            "current_user_reduced": _reduced_identifier(current_user),
            "matches_runtime_pguser": current_user == env["PGUSER"],
        },
        "database": {
            "current_database": current_database,
            "matches_runtime_pgdatabase": current_database == env["PGDATABASE"],
        },
        "database_privileges": {
            "connect": bool(capability_row[2]),
            "create": bool(capability_row[3]),
        },
        "role_attributes": {
            "can_login": bool(capability_row[4]),
            "superuser": bool(capability_row[5]),
            "createdb": bool(capability_row[6]),
            "createrole": bool(capability_row[7]),
            "bypassrls": bool(capability_row[8]),
        },
    }
