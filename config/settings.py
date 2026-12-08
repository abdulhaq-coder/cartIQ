from dataclasses import dataclass
from functools import lru_cache
import os
import re
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

_VALID_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class MySQLConfig:
    host: str
    port: int
    database: str
    user: str
    password: str


@dataclass(frozen=True)
class PostgresConfig:
    host: str
    port: int
    database: str
    schema: str
    user: str
    password: str


@dataclass(frozen=True)
class Settings:
    mysql: MySQLConfig
    postgres: PostgresConfig
    batch_size: int = 2000


def _require_env(key: str, default: str | None = None) -> str:
    val = os.getenv(key, default)
    if val is None or val == "":
        raise ValueError(f"Missing required environment variable: {key}")
    return val


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    pg_schema = _require_env("PG_SCHEMA", "public")
    if not _VALID_IDENT.match(pg_schema):
        raise ValueError(f"Invalid PG_SCHEMA identifier: {pg_schema!r}")

    return Settings(
        mysql=MySQLConfig(
            host=_require_env("MYSQL_HOST"),
            port=int(_require_env("MYSQL_PORT", "3306")),
            database=_require_env("MYSQL_DATABASE"),
            user=_require_env("MYSQL_USER"),
            password=_require_env("MYSQL_PASSWORD"),
        ),
        postgres=PostgresConfig(
            host=_require_env("PG_HOST"),
            port=int(_require_env("PG_PORT", "5432")),
            database=_require_env("PG_DATABASE"),
            schema=pg_schema,
            user=_require_env("PG_USER"),
            password=_require_env("PG_PASSWORD"),
        ),
        batch_size=int(_require_env("ETL_BATCH_SIZE", "2000")),
    )
