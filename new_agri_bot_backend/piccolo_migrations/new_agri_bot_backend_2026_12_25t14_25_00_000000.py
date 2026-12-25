from piccolo.apps.migrations.auto.migration_manager import MigrationManager
from piccolo.columns.column_types import (
    BigInt,
    Boolean,
    Integer,
    JSONB,
    Text,
    Timestamptz,
    UUID,
    Varchar,
)
from piccolo.columns.defaults.timestamptz import TimestamptzNow
from piccolo.columns.defaults.uuid import UUID4
from piccolo.columns.indexes import IndexMethod


ID = "2026-12-25T14:25:00:000000"
VERSION = "1.26.1"
DESCRIPTION = "Add SchedulerJobConfig and UserNotificationPreference tables"


async def forwards():
    manager = MigrationManager(
        migration_id=ID, app_name="new_agri_bot_backend", description=DESCRIPTION
    )

    manager.add_table(
        class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        schema=None,
        columns=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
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
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="job_key",
        db_column_name="job_key",
        column_class_name="Varchar",
        column_class=Varchar,
        params={
            "length": 100,
            "null": False,
            "unique": True,
            "index": True,
            "index_method": IndexMethod.btree,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="name",
        db_column_name="name",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 255, "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="description",
        db_column_name="description",
        column_class_name="Text",
        column_class=Text,
        params={"default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="is_enabled",
        db_column_name="is_enabled",
        column_class_name="Boolean",
        column_class=Boolean,
        params={"default": True, "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="trigger_type",
        db_column_name="trigger_type",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 20, "default": "cron", "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="days_of_week",
        db_column_name="days_of_week",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 50, "default": "mon-fri", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="hour",
        db_column_name="hour",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 50, "default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="minute",
        db_column_name="minute",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 50, "default": "0", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="interval_minutes",
        db_column_name="interval_minutes",
        column_class_name="Integer",
        column_class=Integer,
        params={"default": None, "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="recipients_mode",
        db_column_name="recipients_mode",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 30, "default": "default", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="custom_recipient_ids",
        db_column_name="custom_recipient_ids",
        column_class_name="JSONB",
        column_class=JSONB,
        params={"default": "[]", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="extra_params",
        db_column_name="extra_params",
        column_class_name="JSONB",
        column_class=JSONB,
        params={"default": "{}", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="paused_until",
        db_column_name="paused_until",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": None, "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="SchedulerJobConfig",
        tablename="scheduler_job_config",
        column_name="updated_at",
        db_column_name="updated_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )

    manager.add_table(
        class_name="UserNotificationPreference",
        tablename="user_notification_preference",
        schema=None,
        columns=None,
    )
    manager.add_column(
        table_class_name="UserNotificationPreference",
        tablename="user_notification_preference",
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
        table_class_name="UserNotificationPreference",
        tablename="user_notification_preference",
        column_name="telegram_id",
        db_column_name="telegram_id",
        column_class_name="BigInt",
        column_class=BigInt,
        params={
            "null": False,
            "index": True,
            "index_method": IndexMethod.btree,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="UserNotificationPreference",
        tablename="user_notification_preference",
        column_name="notification_type",
        db_column_name="notification_type",
        column_class_name="Varchar",
        column_class=Varchar,
        params={
            "length": 60,
            "null": False,
            "index": True,
            "index_method": IndexMethod.btree,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="UserNotificationPreference",
        tablename="user_notification_preference",
        column_name="is_enabled",
        db_column_name="is_enabled",
        column_class_name="Boolean",
        column_class=Boolean,
        params={"default": True, "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="UserNotificationPreference",
        tablename="user_notification_preference",
        column_name="muted_until",
        db_column_name="muted_until",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": None, "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="UserNotificationPreference",
        tablename="user_notification_preference",
        column_name="updated_at",
        db_column_name="updated_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )

    return manager
