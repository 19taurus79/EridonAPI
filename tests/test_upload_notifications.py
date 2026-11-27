"""Tests for data update notifications in utils.py (excluding accountants)."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from new_agri_bot_backend import utils


def _mock_piccolo_select(rows):
    query = MagicMock()
    query.where.return_value.run = AsyncMock(return_value=rows)
    return query


def _mock_piccolo_update():
    query = MagicMock()
    query.where.return_value.run = AsyncMock(return_value=[])
    return query


@pytest.mark.asyncio
async def test_send_message_to_managers_excludes_accountants():
    """Accountants (matched by telegram_id or telegram_username) must not receive data update notifications."""
    users_rows = [
        {"telegram_id": 1001, "username": "manager_one", "status_message_id": None},
        {"telegram_id": 2001, "username": "acc_by_id", "status_message_id": 10},
        {"telegram_id": 2002, "username": "Acc_By_Username", "status_message_id": None},
        {"telegram_id": 1002, "username": "inactive_acc_user", "status_message_id": 20},
    ]
    # Only active accountants are returned by `.where(Accountants.is_active == True)`
    accountants_rows = [
        {"telegram_id": 2001, "telegram_username": None},
        {"telegram_id": None, "telegram_username": "@acc_by_username"},
    ]

    mock_bot = MagicMock()
    mock_bot.delete_message = AsyncMock()
    mock_bot.send_message = AsyncMock(side_effect=[
        SimpleNamespace(message_id=501),
        SimpleNamespace(message_id=502),
    ])
    mock_bot.pin_chat_message = AsyncMock()

    with (
        patch.object(utils, "SEND_NOTIFICATIONS", True),
        patch.object(utils, "bot", mock_bot),
        patch.object(utils.Users, "select", return_value=_mock_piccolo_select(users_rows)),
        patch.object(utils.Accountants, "select", return_value=_mock_piccolo_select(accountants_rows)),
        patch.object(utils.Users, "update", return_value=_mock_piccolo_update()) as mock_update,
    ):
        await utils.send_message_to_managers()

    sent_chat_ids = [call.kwargs["chat_id"] for call in mock_bot.send_message.call_args_list]
    assert sent_chat_ids == [1001, 1002]
    assert mock_bot.send_message.call_count == 2
    assert mock_bot.pin_chat_message.call_count == 2
    assert mock_update.call_count == 2


@pytest.mark.asyncio
async def test_send_message_to_managers_when_no_accountants():
    """All allowed users receive notifications when there are no active accountants."""
    users_rows = [
        {"telegram_id": 1001, "username": "manager_one", "status_message_id": None},
    ]

    mock_bot = MagicMock()
    mock_bot.send_message = AsyncMock(return_value=SimpleNamespace(message_id=601))
    mock_bot.pin_chat_message = AsyncMock()

    with (
        patch.object(utils, "SEND_NOTIFICATIONS", True),
        patch.object(utils, "bot", mock_bot),
        patch.object(utils.Users, "select", return_value=_mock_piccolo_select(users_rows)),
        patch.object(utils.Accountants, "select", return_value=_mock_piccolo_select([])),
        patch.object(utils.Users, "update", return_value=_mock_piccolo_update()),
    ):
        await utils.send_message_to_managers()

    assert mock_bot.send_message.call_count == 1
    assert mock_bot.send_message.call_args.kwargs["chat_id"] == 1001
