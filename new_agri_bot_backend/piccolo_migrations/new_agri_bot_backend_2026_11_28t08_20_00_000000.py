from piccolo.apps.migrations.auto.migration_manager import MigrationManager
from piccolo.columns.base import OnDelete, OnUpdate
from piccolo.columns.column_types import (
    BigInt,
    Boolean,
    ForeignKey,
    Serial,
    Text,
    Timestamptz,
    UUID,
    Varchar,
)
from piccolo.columns.defaults.timestamptz import TimestamptzNow
from piccolo.columns.defaults.uuid import UUID4
from piccolo.columns.indexes import IndexMethod
from piccolo.table import Table


class Deliveries(Table, tablename="deliveries", schema=None):
    id = Serial(
        null=False,
        primary_key=True,
        unique=False,
        index=False,
        index_method=IndexMethod.btree,
        choices=None,
        db_column_name="id",
        secret=False,
    )


class DeliveryChatMessage(Table, tablename="delivery_chat_message", schema=None):
    id = UUID(
        default=UUID4(),
        null=False,
        primary_key=True,
        unique=False,
        index=False,
        index_method=IndexMethod.btree,
        choices=None,
        db_column_name=None,
        secret=False,
    )


ID = "2026-11-28T08:20:00:000000"
VERSION = "1.26.1"
DESCRIPTION = "Add DeliveryChatMessage, DeliveryTelegramLink, DeliveryChatRead, and TelegramReplySession tables"


async def forwards():
    manager = MigrationManager(
        migration_id=ID, app_name="new_agri_bot_backend", description=DESCRIPTION
    )

    manager.add_table(
        class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        schema=None,
        columns=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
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
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="delivery",
        db_column_name="delivery",
        column_class_name="ForeignKey",
        column_class=ForeignKey,
        params={
            "references": Deliveries,
            "on_delete": OnDelete.cascade,
            "on_update": OnUpdate.cascade,
            "target_column": None,
            "null": True,
            "primary_key": False,
            "unique": False,
            "index": True,
            "index_method": IndexMethod.btree,
            "choices": None,
            "db_column_name": None,
            "secret": False,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="event_type",
        db_column_name="event_type",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 30, "default": "message", "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="source",
        db_column_name="source",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 20, "default": "web", "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="author_telegram_id",
        db_column_name="author_telegram_id",
        column_class_name="BigInt",
        column_class=BigInt,
        params={"default": 0, "null": True, "index": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="author_name",
        db_column_name="author_name",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 255, "default": "", "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="author_role",
        db_column_name="author_role",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 50, "default": "Користувач", "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="message_text",
        db_column_name="message_text",
        column_class_name="Text",
        column_class=Text,
        params={"default": "", "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="reply_to_message_id",
        db_column_name="reply_to_message_id",
        column_class_name="ForeignKey",
        column_class=ForeignKey,
        params={
            "references": "self",
            "on_delete": OnDelete.set_null,
            "on_update": OnUpdate.cascade,
            "target_column": None,
            "null": True,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="telegram_delivery_status",
        db_column_name="telegram_delivery_status",
        column_class_name="Varchar",
        column_class=Varchar,
        params={"length": 20, "default": "saved", "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="telegram_error",
        db_column_name="telegram_error",
        column_class_name="Text",
        column_class=Text,
        params={"default": "", "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="is_edited",
        db_column_name="is_edited",
        column_class_name="Boolean",
        column_class=Boolean,
        params={"default": False, "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="created_at",
        db_column_name="created_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatMessage",
        tablename="delivery_chat_message",
        column_name="updated_at",
        db_column_name="updated_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )

    manager.add_table(
        class_name="DeliveryTelegramLink",
        tablename="delivery_telegram_link",
        schema=None,
        columns=None,
    )
    manager.add_column(
        table_class_name="DeliveryTelegramLink",
        tablename="delivery_telegram_link",
        column_name="id",
        db_column_name="id",
        column_class_name="UUID",
        column_class=UUID,
        params={"default": UUID4(), "null": False, "primary_key": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryTelegramLink",
        tablename="delivery_telegram_link",
        column_name="delivery",
        db_column_name="delivery",
        column_class_name="ForeignKey",
        column_class=ForeignKey,
        params={
            "references": Deliveries,
            "on_delete": OnDelete.cascade,
            "on_update": OnUpdate.cascade,
            "index": True,
            "null": True,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryTelegramLink",
        tablename="delivery_telegram_link",
        column_name="chat_message",
        db_column_name="chat_message",
        column_class_name="ForeignKey",
        column_class=ForeignKey,
        params={
            "references": DeliveryChatMessage,
            "on_delete": OnDelete.cascade,
            "on_update": OnUpdate.cascade,
            "null": True,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryTelegramLink",
        tablename="delivery_telegram_link",
        column_name="tg_chat_id",
        db_column_name="tg_chat_id",
        column_class_name="BigInt",
        column_class=BigInt,
        params={"default": 0, "null": False, "index": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryTelegramLink",
        tablename="delivery_telegram_link",
        column_name="tg_message_id",
        db_column_name="tg_message_id",
        column_class_name="BigInt",
        column_class=BigInt,
        params={"default": 0, "null": False, "index": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryTelegramLink",
        tablename="delivery_telegram_link",
        column_name="created_at",
        db_column_name="created_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )

    manager.add_table(
        class_name="DeliveryChatRead",
        tablename="delivery_chat_read",
        schema=None,
        columns=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatRead",
        tablename="delivery_chat_read",
        column_name="id",
        db_column_name="id",
        column_class_name="UUID",
        column_class=UUID,
        params={"default": UUID4(), "null": False, "primary_key": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatRead",
        tablename="delivery_chat_read",
        column_name="delivery",
        db_column_name="delivery",
        column_class_name="ForeignKey",
        column_class=ForeignKey,
        params={
            "references": Deliveries,
            "on_delete": OnDelete.cascade,
            "on_update": OnUpdate.cascade,
            "index": True,
            "null": True,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatRead",
        tablename="delivery_chat_read",
        column_name="user_telegram_id",
        db_column_name="user_telegram_id",
        column_class_name="BigInt",
        column_class=BigInt,
        params={"default": 0, "null": False, "index": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="DeliveryChatRead",
        tablename="delivery_chat_read",
        column_name="last_read_at",
        db_column_name="last_read_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )

    manager.add_table(
        class_name="TelegramReplySession",
        tablename="telegram_reply_session",
        schema=None,
        columns=None,
    )
    manager.add_column(
        table_class_name="TelegramReplySession",
        tablename="telegram_reply_session",
        column_name="telegram_id",
        db_column_name="telegram_id",
        column_class_name="BigInt",
        column_class=BigInt,
        params={"default": 0, "null": False, "primary_key": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="TelegramReplySession",
        tablename="telegram_reply_session",
        column_name="delivery",
        db_column_name="delivery",
        column_class_name="ForeignKey",
        column_class=ForeignKey,
        params={
            "references": Deliveries,
            "on_delete": OnDelete.cascade,
            "on_update": OnUpdate.cascade,
            "null": True,
        },
        schema=None,
    )
    manager.add_column(
        table_class_name="TelegramReplySession",
        tablename="telegram_reply_session",
        column_name="reply_to_message_id",
        db_column_name="reply_to_message_id",
        column_class_name="UUID",
        column_class=UUID,
        params={"default": None, "null": True},
        schema=None,
    )
    manager.add_column(
        table_class_name="TelegramReplySession",
        tablename="telegram_reply_session",
        column_name="expires_at",
        db_column_name="expires_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )
    manager.add_column(
        table_class_name="TelegramReplySession",
        tablename="telegram_reply_session",
        column_name="updated_at",
        db_column_name="updated_at",
        column_class_name="Timestamptz",
        column_class=Timestamptz,
        params={"default": TimestamptzNow(), "null": False},
        schema=None,
    )

    return manager
