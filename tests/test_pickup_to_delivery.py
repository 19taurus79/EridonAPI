"""Tests for converting pickup deliveries ('Самовивіз') to regular delivery via Telegram."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from new_agri_bot_backend import delivery_notifications


def test_strip_pickup_comment_prefix_removes_technical_parts():
    assert (
        delivery_notifications.strip_pickup_comment_prefix(
            "САМОВИВІЗ. Агора знаходиться Вінниця б5 Лг50450"
        )
        == "Агора знаходиться Вінниця б5 Лг50450"
    )

    ttn_comment = (
        "САМОВИВІЗ (ТТН, Забирає клієнт). Авто: MAN, Номер: AX1234HP, Водій: Іванов. "
        "Адреса: м. Харків\n\nПривезти до 14:00\n[Логіст Олена]: Уточніть адресу"
    )
    assert delivery_notifications.strip_pickup_comment_prefix(ttn_comment) == "Привезти до 14:00"

    assert (
        delivery_notifications.strip_pickup_comment_prefix(
            "САМОВИВІЗ (ТТН, Забираю сам). Адреса: м. Харків"
        )
        == ""
    )


def test_resolve_restored_delivery_status():
    assert delivery_notifications.resolve_restored_delivery_status("В роботі") == "В роботі"
    assert delivery_notifications.resolve_restored_delivery_status("inprogress") == "В роботі"
    assert delivery_notifications.resolve_restored_delivery_status("Самовивіз") == "Створено"
    assert delivery_notifications.resolve_restored_delivery_status(None) == "Створено"


@pytest.mark.asyncio
async def test_notify_request_delivery_details_with_valid_db_adds_quick_confirm_button():
    delivery = SimpleNamespace(
        id=42,
        client="ТОВ Агро",
        delivery_date="2026-12-15",
        total_weight=300.0,
        contact="Олексій",
        phone="+380509400913",
    )
    client_address = {
        "region": "Харківська",
        "area": "Харківський",
        "commune": "Пісочинська",
        "city": "Коротич",
        "latitude": 49.97,
        "longitude": 35.98,
        "representative": "Олексій",
        "phone1": "+380509400913",
    }

    fake_note = MagicMock()
    fake_note.save.return_value = MagicMock(run=AsyncMock(return_value=None))

    with (
        patch.dict("os.environ", {"WEBAPP_URL": "https://miniapp.example.com"}),
        patch.object(delivery_notifications, "SEND_NOTIFICATIONS", True),
        patch.object(
            delivery_notifications.bot,
            "send_message",
            new=AsyncMock(return_value=SimpleNamespace(message_id=123)),
        ) as mock_send,
        patch.object(
            delivery_notifications,
            "DeliveryNotifications",
            return_value=fake_note,
        ),
    ):
        sent, err = await delivery_notifications.notify_request_delivery_details_to_manager(
            delivery=delivery,
            manager_tg_id=555111,
            comment="Уточніть адресу",
            client_address=client_address,
        )

    assert sent is True
    assert err is None
    mock_send.assert_awaited_once()
    kwargs = mock_send.await_args.kwargs
    keyboard = kwargs["reply_markup"]
    assert len(keyboard.inline_keyboard) == 2
    assert keyboard.inline_keyboard[0][0].callback_data == "confirm_delivery_db:42"
    assert "delivery/fill/42" in keyboard.inline_keyboard[1][0].web_app.url


@pytest.mark.asyncio
async def test_notify_request_delivery_details_without_coords_shows_only_miniapp_button():
    delivery = SimpleNamespace(
        id=43,
        client="ТОВ Без Координат",
        delivery_date="2026-12-15",
        total_weight=150.0,
        contact="",
        phone="",
    )
    client_address = {
        "region": "Харківська",
        "area": "",
        "commune": "",
        "city": "Харків",
        "latitude": 0.0,
        "longitude": 0.0,
        "representative": "",
        "phone1": "",
    }

    fake_note = MagicMock()
    fake_note.save.return_value = MagicMock(run=AsyncMock(return_value=None))

    with (
        patch.dict("os.environ", {"WEBAPP_URL": "https://miniapp.example.com"}),
        patch.object(delivery_notifications, "SEND_NOTIFICATIONS", True),
        patch.object(
            delivery_notifications.bot,
            "send_message",
            new=AsyncMock(return_value=SimpleNamespace(message_id=124)),
        ) as mock_send,
        patch.object(
            delivery_notifications,
            "DeliveryNotifications",
            return_value=fake_note,
        ),
    ):
        sent, err = await delivery_notifications.notify_request_delivery_details_to_manager(
            delivery=delivery,
            manager_tg_id=555222,
            comment=None,
            client_address=client_address,
        )

    assert sent is True
    assert err is None
    kwargs = mock_send.await_args.kwargs
    keyboard = kwargs["reply_markup"]
    assert len(keyboard.inline_keyboard) == 1
    assert "delivery/fill/43" in keyboard.inline_keyboard[0][0].web_app.url


@pytest.mark.asyncio
async def test_confirm_delivery_db_callback_updates_delivery_and_restores_status():
    from aiogram import Dispatcher
    from new_agri_bot_backend import bot_handlers, delivery_chat, tables, websocket_manager

    dp = Dispatcher()
    bot_handlers.setup_bot_handlers(dp)

    # Находим зарегистрированный хендлер confirm_delivery_db
    target_handler = None
    for observer_handler in dp.callback_query.handlers:
        if observer_handler.callback.__name__ == "handle_confirm_delivery_db":
            target_handler = observer_handler.callback
            break

    assert target_handler is not None

    user = SimpleNamespace(
        telegram_id=777001,
        is_allowed=True,
        is_guest=False,
        full_name_for_orders="Полівода Антон Сергійович",
        first_name="Антон",
        last_name="Полівода",
    )
    delivery = SimpleNamespace(
        id=99,
        client="Шальопа В.О. ФОП Харків",
        manager="Полівода Антон Сергійович",
        address="Самовивіз",
        contact="",
        phone="",
        comment="САМОВИВІЗ. Агора знаходиться Вінниця б5\n[Логіст]: Уточніть адресу",
        latitude=0.0,
        longitude=0.0,
        status="Потрібні дані доставки",
        previous_status="В роботі",
        delivery_date="2026-12-15",
        save=MagicMock(return_value=MagicMock(run=AsyncMock(return_value=None))),
    )
    client_address = {
        "region": "Харківська",
        "area": "Харківський",
        "commune": "Харківська",
        "city": "м. Харків",
        "latitude": 49.9935,
        "longitude": 36.2304,
        "representative": "Олексій Володимирович",
        "phone1": "+380509400913",
    }

    user_q = MagicMock()
    user_q.where.return_value = user_q
    user_q.first.return_value = user_q
    user_q.run = AsyncMock(return_value=user)

    deliv_q = MagicMock()
    deliv_q.where.return_value = deliv_q
    deliv_q.first.return_value = deliv_q
    deliv_q.run = AsyncMock(return_value=delivery)

    ca_q = MagicMock()
    ca_q.where.return_value = ca_q
    ca_q.first.return_value = ca_q
    ca_q.run = AsyncMock(return_value=client_address)

    callback = SimpleNamespace(
        data="confirm_delivery_db:99",
        from_user=SimpleNamespace(id=777001),
        message=SimpleNamespace(
            edit_text=AsyncMock(),
            edit_reply_markup=AsyncMock(),
        ),
        answer=AsyncMock(),
    )

    with (
        patch.object(bot_handlers.Users, "objects", return_value=user_q),
        patch.object(tables.Deliveries, "objects", return_value=deliv_q),
        patch.object(tables.ClientAddress, "select", return_value=ca_q),
        patch.object(delivery_chat, "record_delivery_system_event", new=AsyncMock()),
        patch.object(delivery_notifications, "notify_delivery_details_filled", new=AsyncMock()),
        patch.object(websocket_manager.manager, "broadcast", new=AsyncMock()) as mock_ws,
    ):
        await target_handler(callback)

    assert delivery.status == "В роботі"
    assert delivery.previous_status is None
    assert "м. Харків" in delivery.address
    assert delivery.latitude == 49.9935
    assert delivery.longitude == 36.2304
    assert delivery.contact == "Олексій Володимирович"
    assert delivery.phone == "+380509400913"
    assert delivery.comment == "Агора знаходиться Вінниця б5"
    delivery.save.return_value.run.assert_awaited_once()
    mock_ws.assert_awaited_once()
    callback.message.edit_text.assert_awaited_once()
    callback.answer.assert_awaited_once_with("✅ Дані доставки підтверджено!")


@pytest.mark.asyncio
async def test_find_client_address_by_name_handles_whitespace_and_case():
    expected = {"id": 44, "client": "Шальопа В.О. ФОП Харків"}

    miss_q = MagicMock()
    miss_q.where.return_value = miss_q
    miss_q.first.return_value = miss_q
    miss_q.run = AsyncMock(return_value=None)

    all_q = MagicMock()
    all_q.run = AsyncMock(return_value=[{"id": 1, "client": "Інший"}, expected])

    fake_col = MagicMock()
    with (
        patch.object(
            delivery_notifications.ClientAddress,
            "client",
            fake_col,
        ),
        patch.object(
            delivery_notifications.ClientAddress,
            "select",
            side_effect=[miss_q, miss_q, miss_q, all_q],
        ),
    ):
        found = await delivery_notifications.find_client_address_by_name(
            "  шальопа  в.о.  фоп  харків "
        )

    assert found == expected


@pytest.mark.asyncio
async def test_notify_delivery_status_change_preserves_pending_request_notifications():
    delivery = SimpleNamespace(
        id=77,
        client="ТОВ Тест",
        delivery_date="2026-12-15",
        ttn=None,
    )
    old_status_note = SimpleNamespace(
        id=1,
        delivery_id=77,
        telegram_id=1001,
        message_id=501,
        event_type="status_change",
    )
    active_manager_prompt = SimpleNamespace(
        id=2,
        delivery_id=77,
        telegram_id=555111,
        message_id=502,
        event_type="request_delivery_details",
    )

    select_q = MagicMock()
    select_q.where.return_value = select_q
    select_q.run = AsyncMock(return_value=[old_status_note, active_manager_prompt])

    del_q = MagicMock()
    del_q.where.return_value = del_q
    del_q.run = AsyncMock(return_value=None)

    fake_col = MagicMock()
    with (
        patch.object(delivery_notifications, "SEND_NOTIFICATIONS", True),
        patch.object(delivery_notifications, "ALL_RECIPIENTS", []),
        patch.object(delivery_notifications.DeliveryNotifications, "id", fake_col),
        patch.object(
            delivery_notifications.DeliveryNotifications,
            "objects",
            return_value=select_q,
        ),
        patch.object(
            delivery_notifications.DeliveryNotifications,
            "delete",
            return_value=del_q,
        ),
        patch.object(
            delivery_notifications.bot,
            "delete_message",
            new=AsyncMock(),
        ) as mock_delete_msg,
    ):
        await delivery_notifications.notify_delivery_status_change(
            delivery=delivery,
            status="Потрібні дані доставки",
            actor_name="Логіст",
            actor_id=1001,
        )

    mock_delete_msg.assert_awaited_once_with(chat_id=1001, message_id=501)
