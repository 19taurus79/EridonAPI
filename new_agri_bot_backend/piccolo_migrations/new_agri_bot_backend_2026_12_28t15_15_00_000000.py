from piccolo.apps.migrations.auto.migration_manager import MigrationManager
from piccolo.columns.column_types import (
    Boolean,
    JSONB,
    Text,
    Timestamptz,
    UUID,
    Varchar,
)
from piccolo.columns.defaults.timestamptz import TimestamptzNow
from piccolo.columns.defaults.uuid import UUID4
from piccolo.columns.indexes import IndexMethod


ID = "2026-12-28T15:15:00:000000"
VERSION = "1.26.1"
DESCRIPTION = "Add AccountantSheet table for interactive accountant sheets"


async def forwards():
    manager = MigrationManager(
        migration_id=ID, app_name="new_agri_bot_backend", description=DESCRIPTION
    )

    manager.add_table(
        class_name="AccountantSheet",
        tablename="accountant_sheet",
        schema=None,
        columns=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="id",
        db_column_name="id",
        column_class_name="UUID",
        column_class=UUID,
        params={
            "default": UUID4(),
            "null": False,
            "primary_key": True,
            "unique": False,
            "index": False,
            "index_method": IndexMethod.btree,
            "choices": None,
            "db_column_name": None,
            "secret": False,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="token",
        db_column_name="token",
        column_class_name="Varchar",
        column_class=Varchar,
        params={
            "length": 64,
            "null": False,
            "unique": True,
            "index": True,
            "index_method": IndexMethod.btree,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="delivery_ids",
        db_column_name="delivery_ids",
        column_class_name="JSONB",
        column_class=JSONB,
        params={"default": [], "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="status",
        db_column_name="status",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 30, "default": "sent", "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="delivery_type",
        db_column_name="delivery_type",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 100, "default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="delivery_date",
        db_column_name="delivery_date",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 50, "default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="ttn",
        db_column_name="ttn",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 255, "default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="accountant_name",
        db_column_name="accountant_name",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 255, "default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="comment",
        db_column_name="comment",
        column_class_name="Text",
        column_class=Text,
        params={"default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="question_text",
        db_column_name="question_text",
        column_class_name="Text",
        column_class=Text,
        params={"default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="orders_snapshot",
        db_column_name="orders_snapshot",
        column_class_name="JSONB",
        column_class=JSONB,
        params={"default": [], "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="checked_keys",
        db_column_name="checked_keys",
        column_class_name="JSONB",
        column_class=JSONB,
        params={"default": [], "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="updated_after_sent",
        db_column_name="updated_after_sent",
        column_class_name="Boolean",
        column_class=Boolean,
        params={"default": False, "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="sent_at",
        db_column_name="sent_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="updated_at",
        db_column_name="updated_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="AccountantSheet",
        tablename="accountant_sheet",
        column_name="completed_at",
        db_column_name="completed_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": None, "null": True},
        schema=None,
    )

    return manager
