"""Tests for two-way delivery chat (Web <-> Telegram) and reply routing."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest

from new_agri_bot_backend import delivery_chat


def _mock_query_first(result):
    q = MagicMock()
    q.where.return_value = q
    q.order_by.return_value = q
    q.limit.return_value = q
    q.first.return_value = q
    q.run = AsyncMock(return_value=result)
    return q


def _mock_query_list(result):
    q = MagicMock()
    q.where.return_value = q
    q.order_by.return_value = q
    q.limit.return_value = q
    q.run = AsyncMock(return_value=result)
    return q


def _mock_count(count_val):
    q = MagicMock()
    q.where.return_value = q
    q.run = AsyncMock(return_value=count_val)
    return q


def test_format_delivery_card_text_escapes_html():
    delivery = SimpleNamespace(
        id=1482,
        status="Створено",
        client='ТОВ <Агро> & "Тест"',
        manager="Гаража Денис",
        delivery_date="2026-12-01",
        total_weight=776.25,
        address="Станичне",
        contact="Оксана",
        phone="+380672240352",
    )
    text = delivery_chat.format_delivery_card_text(
        delivery=delivery,
        author_name="Олена <Логіст>",
        author_role="Логіст",
        message_text="Перевірте <час> & контакт",
        order_refs=["ТГ-00075155"],
        quoted_text="Попередній текст",
        history_lines=["• <code>14:10</code> <b>Денис:</b> Ок"],
    )

    assert "Доставка #1482" in text
    assert "&lt;Агро&gt; &amp;" in text
    assert "&lt;час&gt; &amp; контакт" in text
    assert "ТГ-00075155" in text
    assert "Останні повідомлення по заявці" in text


@pytest.mark.asyncio
async def test_determine_recipients_logist_to_manager():
    delivery = SimpleNamespace(id=10, manager="Гаража Денис", created_by=777001)
    manager_user = SimpleNamespace(telegram_id=777001, is_allowed=True, username="garazha")

    with (
        patch.object(delivery_chat, "ALL_LOGISTICS_AND_ADMINS", {1001}),
        patch.object(delivery_chat, "LOGISTICS_TELEGRAM_IDS", [1001]),
        patch.object(
            delivery_chat.Users,
            "objects",
            return_value=_mock_query_first(manager_user),
        ),
    ):
        recipients, err = await delivery_chat._determine_notification_recipients(delivery, 1001)

    assert recipients == [777001]
    assert err is None


@pytest.mark.asyncio
async def test_determine_recipients_unlinked_manager():
    delivery = SimpleNamespace(id=10, manager="Невідомий Менеджер", created_by=None)

    with (
        patch.object(delivery_chat, "ALL_LOGISTICS_AND_ADMINS", {1001}),
        patch.object(
            delivery_chat,
            "resolve_delivery_manager_info",
            new=AsyncMock(return_value=(None, False, None)),
        ),
    ):
        recipients, err = await delivery_chat._determine_notification_recipients(delivery, 1001)

    assert recipients == []
    assert "не прив'язано" in (err or "")


@pytest.mark.asyncio
async def test_handle_incoming_telegram_reply_via_link():
    msg_uuid = uuid4()
    link = SimpleNamespace(delivery=1482, chat_message=msg_uuid)
    user = SimpleNamespace(
        telegram_id=777001,
        is_allowed=True,
        is_guest=False,
        full_name_for_orders="Гаража Денис Олександрович",
        first_name="Денис",
        last_name="Гаража",
        username="garazha",
        is_admin=False,
    )
    delivery = SimpleNamespace(
        id=1482,
        client="АГРОЛАТІНВЕСТ ТОВ",
        manager="Гаража Денис Олександрович",
        created_by=777001,
    )
    saved_row = {
        "id": uuid4(),
        "delivery": 1482,
        "event_type": "message",
        "source": "telegram",
        "author_telegram_id": 777001,
        "author_name": "Гаража Денис Олександрович",
        "author_role": "Менеджер",
        "message_text": "Так, Оксана на місці з 08:30",
        "reply_to_message_id": msg_uuid,
        "telegram_delivery_status": "delivered_tg",
        "telegram_error": None,
        "is_edited": False,
        "created_at": datetime.now(timezone.utc),
        "updated_at": datetime.now(timezone.utc),
    }

    mock_msg_instance = MagicMock()
    mock_msg_instance.id = saved_row["id"]
    mock_msg_instance.save.return_value.run = AsyncMock()

    with (
        patch.object(delivery_chat.DeliveryTelegramLink, "objects", return_value=_mock_query_first(link)),
        patch.object(delivery_chat.Users, "objects", return_value=_mock_query_first(user)),
        patch.object(delivery_chat.Deliveries, "objects", return_value=_mock_query_first(delivery)),
        patch.object(delivery_chat, "DeliveryChatMessage", return_value=mock_msg_instance) as mock_cls,
        patch.object(delivery_chat, "dispatch_delivery_chat_to_telegram", new=AsyncMock(return_value=("delivered_tg", None))),
        patch.object(delivery_chat, "broadcast_chat_event", new=AsyncMock()) as mock_ws,
    ):
        mock_cls.select.return_value = _mock_query_first(saved_row)
        result = await delivery_chat.handle_incoming_telegram_reply(
            tg_chat_id=777001,
            sender_tg_id=777001,
            text="Так, Оксана на місці з 08:30",
            reply_to_tg_message_id=9911,
        )

    assert result == (1482, "АГРОЛАТІНВЕСТ ТОВ")
    mock_ws.assert_awaited_once()
    ws_args = mock_ws.call_args.args
    assert ws_args[0] == "DELIVERY_CHAT_MESSAGE_CREATED"
    assert ws_args[1] == 1482


@pytest.mark.asyncio
async def test_handle_incoming_telegram_reply_expired_session_ignored():
    expired_session = SimpleNamespace(
        telegram_id=777001,
        delivery=1482,
        reply_to_message_id=None,
        expires_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )

    delete_query = MagicMock()
    delete_query.where.return_value.run = AsyncMock()

    with (
        patch.object(delivery_chat.TelegramReplySession, "objects", return_value=_mock_query_first(expired_session)),
        patch.object(delivery_chat.TelegramReplySession, "delete", return_value=delete_query) as mock_del,
    ):
        result = await delivery_chat.handle_incoming_telegram_reply(
            tg_chat_id=777001,
            sender_tg_id=777001,
            text="Якийсь текст",
            reply_to_tg_message_id=None,
        )

    assert result is None
    mock_del.assert_called_once()


@pytest.mark.asyncio
async def test_get_delivery_chat_summaries_unread_count():
    now = datetime.now(timezone.utc)
    messages = [
        {
            "id": uuid4(),
            "delivery": 100,
            "source": "system",
            "author_telegram_id": 1001,
            "author_name": "Система",
            "message_text": "Створено",
            "created_at": now - timedelta(minutes=20),
        },
        {
            "id": uuid4(),
            "delivery": 100,
            "source": "telegram",
            "author_telegram_id": 777001,
            "author_name": "Гаража Денис",
            "message_text": "Перший відгук",
            "created_at": now - timedelta(minutes=10),
        },
        {
            "id": uuid4(),
            "delivery": 100,
            "source": "telegram",
            "author_telegram_id": 777001,
            "author_name": "Гаража Денис",
            "message_text": "Другий відгук",
            "created_at": now - timedelta(minutes=2),
        },
    ]
    reads = [
        {"delivery": 100, "last_read_at": now - timedelta(minutes=5)},
    ]

    with (
        patch.object(delivery_chat.DeliveryChatMessage, "select", return_value=_mock_query_list(messages)),
        patch.object(delivery_chat.DeliveryChatRead, "select", return_value=_mock_query_list(reads)),
    ):
        res = await delivery_chat.get_delivery_chat_summaries(
            ids="100",
            current_user=SimpleNamespace(telegram_id=1001),
        )

    summary = res.summaries[100]
    assert summary.total_count == 3
    assert summary.unread_count == 1
    assert summary.last_message_text == "Другий відгук"
    assert summary.last_message_source == "telegram"
