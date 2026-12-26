import re
from pathlib import Path

from alembic.config import Config
from sqlalchemy import create_engine, inspect

from alembic import command
from app.core.config import get_settings
from app.models.tables import Base

REPO_ROOT = Path(__file__).resolve().parent.parent


def _alembic_config() -> Config:
    cfg = Config(str(REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "alembic"))
    return cfg


def test_orm_metadata_has_complete_table_and_column_comments() -> None:
    expected_tables = {
        "cron_jobs",
        "task_records",
        "event_records",
        "delivery_dispatches",
        "service_identities",
        "service_credentials",
        "service_grants",
        "subscription_scopes",
        "subscription_queues",
        "event_subscriptions",
        "event_type_configs",
        "queues",
        "service_kafka_configs",
        "event_kafka_outbox",
        "system_settings",
    }
    assert set(Base.metadata.tables) == expected_tables

    for table_name, table in Base.metadata.tables.items():
        assert table.comment and table.comment.strip(), f"Missing table comment on {table_name}"
        for col in table.columns:
            assert col.comment and col.comment.strip(), (
                f"Missing column comment on {table_name}.{col.name}"
            )


def test_mysql_offline_migrations_emit_all_comments_and_preserve_on_alter(
    monkeypatch, capsys
) -> None:
    monkeypatch.setenv("MYSQL_DSN", "mysql+asyncmy://user:pass@localhost:3306/coffee")
    get_settings.cache_clear()
    try:
        command.upgrade(_alembic_config(), "head", sql=True)
        sql = capsys.readouterr().out
    finally:
        get_settings.cache_clear()

    for table_name, table in Base.metadata.tables.items():
        escaped_table_comment = table.comment.replace("'", "''")
        assert f"COMMENT='{escaped_table_comment}'" in sql, (
            f"MySQL DDL missing table comment for {table_name}"
        )
        for col in table.columns:
            escaped_col_comment = col.comment.replace("'", "''")
            assert f"COMMENT '{escaped_col_comment}'" in sql, (
                f"MySQL DDL missing column comment for {table_name}.{col.name}"
            )

    alter_lines = [
        line.strip()
        for line in sql.splitlines()
        if re.match(r"^ALTER TABLE .+ (CHANGE|MODIFY) ", line.strip())
    ]
    assert len(alter_lines) >= 17  # 0003 + 0007 column alterations
    for line in alter_lines:
        assert " COMMENT '" in line, f"MySQL ALTER statement drops column comment: {line}"


def test_sqlite_alembic_upgrade_downgrade_compatibility(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "migrations.sqlite3"
    monkeypatch.setenv("MYSQL_DSN", f"sqlite+aiosqlite:///{db_path}")
    get_settings.cache_clear()
    try:
        cfg = _alembic_config()
        command.upgrade(cfg, "head")

        sync_engine = create_engine(f"sqlite:///{db_path}")
        try:
            inspector = inspect(sync_engine)
            migrated_tables = set(inspector.get_table_names()) - {"alembic_version"}
            assert migrated_tables == set(Base.metadata.tables)
            for table_name, table in Base.metadata.tables.items():
                migrated_cols = {col["name"] for col in inspector.get_columns(table_name)}
                assert migrated_cols == {col.name for col in table.columns}
        finally:
            sync_engine.dispose()

        command.downgrade(cfg, "base")
        sync_engine = create_engine(f"sqlite:///{db_path}")
        try:
            remaining = set(inspect(sync_engine).get_table_names()) - {"alembic_version"}
            assert remaining == set()
        finally:
            sync_engine.dispose()

        command.upgrade(cfg, "head")
    finally:
        get_settings.cache_clear()
