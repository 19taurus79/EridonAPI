"""
Двосторонній чат у контексті заявки на доставку (Web/Mini App ↔ Telegram Bot).
Забезпечує збереження повної історії повідомлень і системних подій,
маршрутизацію відповідей з Telegram через Reply або активну сесію,
та real-time оновлення через WebSocket.
"""

from __future__ import annotations

import html
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from uuid import UUID

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from fastapi import APIRouter, Depends, HTTPException, Path, Query
from pydantic import BaseModel, Field

from .config import ADMINS_ID, LOGISTICS_TELEGRAM_IDS, SEND_NOTIFICATIONS, bot, logger
from .tables import (
    Deliveries,
    DeliveryChatMessage,
    DeliveryChatRead,
    DeliveryItems,
    DeliveryTelegramLink,
    TelegramReplySession,
    Users,
)
from .telegram_auth import check_not_guest, get_current_telegram_user
from .websocket_manager import manager as ws_manager


ALL_LOGISTICS_AND_ADMINS = set(LOGISTICS_TELEGRAM_IDS) | set(ADMINS_ID)
REPLY_SESSION_TTL_MINUTES = 15


# ---------------------------------------------------------------------------
# Pydantic schemas
# ---------------------------------------------------------------------------


class CreateDeliveryChatMessageRequest(BaseModel):
    message_text: str = Field(..., min_length=1, max_length=4000)
    reply_to_message_id: Optional[UUID] = None


class UpdateDeliveryChatMessageRequest(BaseModel):
    message_text: str = Field(..., min_length=1, max_length=4000)


class DeliveryChatMessageResponse(BaseModel):
    id: UUID
    delivery_id: int
    event_type: str
    source: str
    author_telegram_id: Optional[int] = None
    author_name: str
    author_role: str
    message_text: str
    reply_to_message_id: Optional[UUID] = None
    telegram_delivery_status: str
    telegram_error: Optional[str] = None
    is_edited: bool
    created_at: datetime
    updated_at: datetime


class DeliveryChatThreadResponse(BaseModel):
    delivery_id: int
    manager_name: Optional[str] = None
    manager_telegram_linked: bool
    manager_username: Optional[str] = None
    messages: List[DeliveryChatMessageResponse]


class DeliveryChatSummaryItem(BaseModel):
    delivery_id: int
    total_count: int
    unread_count: int
    last_message_text: Optional[str] = None
    last_message_author: Optional[str] = None
    last_message_source: Optional[str] = None
    last_message_at: Optional[datetime] = None


class DeliveryChatSummariesResponse(BaseModel):
    summaries: Dict[int, DeliveryChatSummaryItem]


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _get_field(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _serialize_message(row: Any) -> Dict[str, Any]:
    delivery_val = _get_field(row, "delivery")
    if isinstance(delivery_val, dict):
        delivery_val = delivery_val.get("id")
    reply_val = _get_field(row, "reply_to_message_id")
    if isinstance(reply_val, dict):
        reply_val = reply_val.get("id")

    created_at = _get_field(row, "created_at")
    updated_at = _get_field(row, "updated_at")

    return {
        "id": str(_get_field(row, "id")),
        "delivery_id": int(delivery_val) if delivery_val is not None else 0,
        "event_type": _get_field(row, "event_type") or "message",
        "source": _get_field(row, "source") or "web",
        "author_telegram_id": _get_field(row, "author_telegram_id"),
        "author_name": _get_field(row, "author_name") or "Користувач",
        "author_role": _get_field(row, "author_role") or "Користувач",
        "message_text": _get_field(row, "message_text") or "",
        "reply_to_message_id": str(reply_val) if reply_val else None,
        "telegram_delivery_status": _get_field(row, "telegram_delivery_status") or "saved",
        "telegram_error": _get_field(row, "telegram_error"),
        "is_edited": bool(_get_field(row, "is_edited", False)),
        "created_at": created_at.isoformat() if isinstance(created_at, datetime) else str(created_at),
        "updated_at": updated_at.isoformat() if isinstance(updated_at, datetime) else str(updated_at),
    }


def resolve_user_display_name(user_obj: Any) -> str:
    full_name = _get_field(user_obj, "full_name_for_orders")
    if full_name and str(full_name).strip():
        return str(full_name).strip()
    first = str(_get_field(user_obj, "first_name") or "").strip()
    last = str(_get_field(user_obj, "last_name") or "").strip()
    combined = f"{first} {last}".strip()
    if combined:
        return combined
    username = _get_field(user_obj, "username")
    if username:
        return f"@{username}"
    tg_id = _get_field(user_obj, "telegram_id")
    return f"Користувач {tg_id}" if tg_id else "Користувач"


def resolve_user_role(telegram_id: Optional[int], user_obj: Any = None) -> str:
    if telegram_id and telegram_id in LOGISTICS_TELEGRAM_IDS:
        return "Логіст"
    if _get_field(user_obj, "is_admin", False) or (telegram_id and telegram_id in ADMINS_ID):
        return "Адміністратор"
    return "Менеджер"


async def resolve_delivery_manager_info(
    delivery: Any,
) -> Tuple[Optional[int], bool, Optional[str]]:
    """
    Повертає (manager_telegram_id, manager_telegram_linked, manager_username) для доставки.
    Пріоритет: Users по delivery.manager -> fallback delivery.created_by.
    """
    manager_name = (_get_field(delivery, "manager") or "").strip()
    user_record = None

    if manager_name and manager_name.lower() not in {"невідомий", "менеджер", "null", "none", "undefined"}:
        user_record = (
            await Users.objects()
            .where(Users.full_name_for_orders == manager_name)
            .first()
            .run()
        )
        if not user_record:
            user_record = (
                await Users.objects()
                .where(Users.full_name_for_orders.ilike(manager_name))
                .first()
                .run()
            )
        if not user_record:
            norm = " ".join(manager_name.split())
            if norm != manager_name:
                user_record = (
                    await Users.objects()
                    .where(Users.full_name_for_orders.ilike(norm))
                    .first()
                    .run()
                )

    if user_record:
        return (
            user_record.telegram_id,
            bool(user_record.is_allowed),
            user_record.username or None,
        )

    created_by = _get_field(delivery, "created_by")
    if created_by:
        creator_record = (
            await Users.objects()
            .where(Users.telegram_id == created_by)
            .first()
            .run()
        )
        if creator_record:
            return (
                creator_record.telegram_id,
                bool(creator_record.is_allowed),
                creator_record.username or None,
            )
        return (int(created_by), True, None)

    return (None, False, None)


def _get_webapp_delivery_url(delivery_id: int) -> str:
    base_url = (
        os.getenv("WEBAPP_URL") or "https://telegram-mini-app-six-inky.vercel.app"
    ).rstrip("/").replace("localhost", "127.0.0.1")
    return f"{base_url}/map?deliveryId={delivery_id}&openChat=1"


def build_delivery_chat_keyboard(
    delivery_id: int,
    message_id: UUID,
    history_count: int = 0,
    expanded: bool = False,
) -> InlineKeyboardMarkup:
    hist_label = "🔽 Згорнути історію" if expanded else (
        f"📜 Історія ({history_count})" if history_count > 0 else "📜 Історія"
    )
    hist_callback = (
        f"dchat:compact:{delivery_id}:{message_id}"
        if expanded
        else f"dchat:history:{delivery_id}:{message_id}"
    )

    url = _get_webapp_delivery_url(delivery_id)
    app_btn = (
        InlineKeyboardButton(text="📱 Відкрити в Mini App", web_app=WebAppInfo(url=url))
        if url.startswith("https")
        else InlineKeyboardButton(text="📱 Відкрити в Mini App", url=url)
    )

    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="💬 Відповісти",
                    callback_data=f"dchat:reply:{delivery_id}:{message_id}",
                ),
                InlineKeyboardButton(text=hist_label, callback_data=hist_callback),
            ],
            [app_btn],
        ]
    )


async def _get_delivery_order_refs(delivery_id: int) -> List[str]:
    rows = (
        await DeliveryItems.select(DeliveryItems.order_ref)
        .where(DeliveryItems.delivery == delivery_id)
        .run()
    )
    seen: List[str] = []
    for row in rows:
        ref = (row.get("order_ref") or "").strip()
        if ref and ref not in seen:
            seen.append(ref)
    return seen


def format_delivery_card_text(
    delivery: Any,
    author_name: str,
    author_role: str,
    message_text: str,
    order_refs: Optional[List[str]] = None,
    quoted_text: Optional[str] = None,
    history_lines: Optional[List[str]] = None,
) -> str:
    delivery_id = _get_field(delivery, "id")
    status_val = html.escape(str(_get_field(delivery, "status") or "Створено"))
    client_val = html.escape(str(_get_field(delivery, "client") or "Не вказано"))
    manager_val = html.escape(str(_get_field(delivery, "manager") or "Не вказано"))
    date_val = html.escape(str(_get_field(delivery, "delivery_date") or "Не вказано"))
    weight_val = _get_field(delivery, "total_weight") or 0
    address_val = html.escape(str(_get_field(delivery, "address") or "Не вказано"))
    contact_val = html.escape(str(_get_field(delivery, "contact") or ""))
    phone_val = html.escape(str(_get_field(delivery, "phone") or ""))

    contact_parts = [p for p in [contact_val, phone_val] if p]
    contact_line = f" ({' • '.join(contact_parts)})" if contact_parts else ""
    refs_line = (
        f"📄 Доповнення: <code>{html.escape(', '.join(order_refs))}</code>\n"
        if order_refs
        else ""
    )

    quote_block = ""
    if quoted_text:
        short_q = quoted_text[:120] + ("..." if len(quoted_text) > 120 else "")
        quote_block = f"<i>↩️ На: «{html.escape(short_q)}»</i>\n"

    history_block = ""
    if history_lines:
        history_block = (
            "\n📜 <b>Останні повідомлення по заявці:</b>\n"
            + "\n".join(history_lines)
            + "\n"
        )

    return (
        f"📦 <b>Доставка #{delivery_id} • {status_val}</b>\n"
        f"👤 Клієнт: <b>{client_val}</b>\n"
        f"👨‍💼 Менеджер: {manager_val} • 📅 {date_val} • ⚖️ {weight_val} кг\n"
        f"{refs_line}"
        f"📍 {address_val}{contact_line}\n\n"
        f"💬 <b>{html.escape(author_name)} ({html.escape(author_role)}):</b>\n"
        f"{quote_block}"
        f"<blockquote>{html.escape(message_text)}</blockquote>"
        f"{history_block}\n"
        f"<i>↩️ Зробіть Reply на це повідомлення або натисніть «Відповісти» нижче</i>"
    )


async def _determine_notification_recipients(
    delivery: Any,
    sender_telegram_id: Optional[int],
) -> Tuple[List[int], Optional[str]]:
    """
    Визначає список Telegram ID отримувачів для повідомлення у чаті доставки.
    - Якщо пише логіст/адмін → отримувач відповідальний менеджер заявки.
    - Якщо пише менеджер → отримувачі логісти/адміни (плюс менеджер заявки, якщо писав інший користувач).
    """
    manager_tg_id, manager_linked, _ = await resolve_delivery_manager_info(delivery)

    if sender_telegram_id and sender_telegram_id in ALL_LOGISTICS_AND_ADMINS:
        if not manager_tg_id:
            return ([], "Telegram менеджера не прив'язано до системи")
        if not manager_linked:
            return ([], "Обліковий запис менеджера ще не активований у боті")
        if manager_tg_id == sender_telegram_id:
            # Якщо менеджер і сам є у списку адмінів — сповістимо інших логістів
            others = [uid for uid in LOGISTICS_TELEGRAM_IDS if uid != sender_telegram_id]
            return (others, None if others else "Відправник є єдиним отримувачем")
        return ([manager_tg_id], None)

    recipients = set(LOGISTICS_TELEGRAM_IDS)
    if manager_tg_id and manager_linked and manager_tg_id != sender_telegram_id:
        recipients.add(manager_tg_id)
    if sender_telegram_id and sender_telegram_id in recipients:
        recipients.discard(sender_telegram_id)

    return (sorted(recipients), None)


async def dispatch_delivery_chat_to_telegram(
    delivery: Any,
    chat_msg: DeliveryChatMessage,
    quoted_text: Optional[str] = None,
) -> Tuple[str, Optional[str]]:
    """
    Відправляє картку повідомлення у Telegram і зберігає зв'язок для Reply.
    Повертає (telegram_delivery_status, telegram_error).
    """
    if not SEND_NOTIFICATIONS:
        return ("saved", "Сповіщення Telegram вимкнені у налаштуваннях сервера")

    sender_tg_id = _get_field(chat_msg, "author_telegram_id")
    recipients, resolve_err = await _determine_notification_recipients(delivery, sender_tg_id)
    if not recipients:
        return ("failed_tg", resolve_err or "Не знайдено отримувачів у Telegram")

    delivery_id = int(_get_field(delivery, "id"))
    order_refs = await _get_delivery_order_refs(delivery_id)
    total_msgs = await DeliveryChatMessage.count().where(
        DeliveryChatMessage.delivery == delivery_id
    ).run()

    text = format_delivery_card_text(
        delivery=delivery,
        author_name=_get_field(chat_msg, "author_name"),
        author_role=_get_field(chat_msg, "author_role"),
        message_text=_get_field(chat_msg, "message_text"),
        order_refs=order_refs,
        quoted_text=quoted_text,
    )
    keyboard = build_delivery_chat_keyboard(
        delivery_id=delivery_id,
        message_id=_get_field(chat_msg, "id"),
        history_count=int(total_msgs or 0),
    )

    sent_count = 0
    errors: List[str] = []

    for chat_id in recipients:
        try:
            tg_msg = await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode="HTML",
                reply_markup=keyboard,
            )
            link = DeliveryTelegramLink(
                delivery=delivery_id,
                chat_message=_get_field(chat_msg, "id"),
                tg_chat_id=chat_id,
                tg_message_id=tg_msg.message_id,
            )
            await link.save().run()
            sent_count += 1
        except TelegramForbiddenError:
            errors.append(f"Користувач {chat_id} заблокував бота")
        except TelegramBadRequest as exc:
            errors.append(f"Помилка Telegram ({chat_id}): {exc}")
        except Exception as exc:
            logger.error(f"❌ Помилка відправки чату доставки #{delivery_id} у TG {chat_id}: {exc}")
            errors.append(str(exc))

    if sent_count > 0:
        return ("delivered_tg", "; ".join(errors) if errors else None)
    return ("failed_tg", "; ".join(errors) if errors else "Не вдалося надіслати у Telegram")


async def broadcast_chat_event(event_type: str, delivery_id: int, payload: Dict[str, Any]) -> None:
    try:
        await ws_manager.broadcast(
            {
                "type": event_type,
                "payload": {
                    "delivery_id": delivery_id,
                    **payload,
                },
            }
        )
    except Exception as exc:
        logger.warning(f"⚠️ WebSocket broadcast error ({event_type}): {exc}")


async def record_delivery_system_event(
    delivery_id: int,
    event_type: str,
    message_text: str,
    actor_telegram_id: Optional[int] = None,
    actor_name: str = "Система",
) -> Optional[Dict[str, Any]]:
    """
    Фіксує системну подію доставки у хронології чату та транслює її через WebSocket.
    """
    try:
        now_utc = datetime.now(timezone.utc)
        msg = DeliveryChatMessage(
            delivery=delivery_id,
            event_type=event_type,
            source="system",
            author_telegram_id=actor_telegram_id,
            author_name=actor_name or "Система",
            author_role="Подія",
            message_text=message_text,
            telegram_delivery_status="not_applicable",
            created_at=now_utc,
            updated_at=now_utc,
        )
        await msg.save().run()
        saved = await DeliveryChatMessage.select().where(DeliveryChatMessage.id == msg.id).first().run()
        if not saved:
            return None
        serialized = _serialize_message(saved)
        await broadcast_chat_event(
            "DELIVERY_CHAT_MESSAGE_CREATED",
            delivery_id,
            {"message": serialized},
        )
        return serialized
    except Exception as exc:
        logger.warning(f"⚠️ Не вдалося записати системну подію у чат доставки #{delivery_id}: {exc}")
        return None


async def build_history_digest_lines(delivery_id: int, limit: int = 8) -> List[str]:
    rows = (
        await DeliveryChatMessage.select()
        .where(DeliveryChatMessage.delivery == delivery_id)
        .order_by(DeliveryChatMessage.created_at, ascending=False)
        .limit(limit)
        .run()
    )
    rows_chrono = list(reversed(rows))
    lines: List[str] = []
    for row in rows_chrono:
        created_at = row.get("created_at")
        time_str = created_at.strftime("%d.%m %H:%M") if isinstance(created_at, datetime) else ""
        author = html.escape(str(row.get("author_name") or "Система"))
        text = html.escape(str(row.get("message_text") or ""))
        if len(text) > 160:
            text = text[:157] + "..."
        prefix = "⚡" if row.get("source") == "system" else "•"
        lines.append(f"{prefix} <code>{time_str}</code> <b>{author}:</b> {text}")
    return lines


async def handle_incoming_telegram_reply(
    tg_chat_id: int,
    sender_tg_id: int,
    text: str,
    reply_to_tg_message_id: Optional[int] = None,
) -> Optional[Tuple[int, str]]:
    """
    Обробляє відповідь користувача з Telegram:
    1) За reply_to_message_id (у таблиці DeliveryTelegramLink), або
    2) За активною сесією TelegramReplySession (після натискання кнопки 'Відповісти').
    Повертає (delivery_id, client_name) або None, якщо повідомлення не відноситься до чату доставки.
    """
    cleaned = (text or "").strip()
    if not cleaned:
        return None

    delivery_id: Optional[int] = None
    reply_to_chat_msg_id: Optional[UUID] = None

    if reply_to_tg_message_id:
        link = (
            await DeliveryTelegramLink.objects()
            .where(
                (DeliveryTelegramLink.tg_chat_id == tg_chat_id)
                & (DeliveryTelegramLink.tg_message_id == reply_to_tg_message_id)
            )
            .first()
            .run()
        )
        if link:
            delivery_id = int(link.delivery)
            reply_to_chat_msg_id = link.chat_message

    used_session = False
    if delivery_id is None:
        session = (
            await TelegramReplySession.objects()
            .where(TelegramReplySession.telegram_id == sender_tg_id)
            .first()
            .run()
        )
        if session:
            now_utc = datetime.now(timezone.utc)
            expires_at = session.expires_at
            if expires_at and expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            if expires_at and expires_at >= now_utc:
                delivery_id = int(session.delivery)
                reply_to_chat_msg_id = session.reply_to_message_id
                used_session = True
            else:
                await TelegramReplySession.delete().where(
                    TelegramReplySession.telegram_id == sender_tg_id
                ).run()

    if delivery_id is None:
        return None

    user = await Users.objects().where(Users.telegram_id == sender_tg_id).first().run()
    if not user or not user.is_allowed or getattr(user, "is_guest", False):
        return None

    delivery = await Deliveries.objects().where(Deliveries.id == delivery_id).first().run()
    if not delivery:
        return None

    if used_session:
        await TelegramReplySession.delete().where(
            TelegramReplySession.telegram_id == sender_tg_id
        ).run()

    now_utc = datetime.now(timezone.utc)
    author_name = resolve_user_display_name(user)
    author_role = resolve_user_role(sender_tg_id, user)

    msg = DeliveryChatMessage(
        delivery=delivery_id,
        event_type="message",
        source="telegram",
        author_telegram_id=sender_tg_id,
        author_name=author_name,
        author_role=author_role,
        message_text=cleaned,
        reply_to_message_id=reply_to_chat_msg_id,
        telegram_delivery_status="delivered_tg",
        created_at=now_utc,
        updated_at=now_utc,
    )
    await msg.save().run()

    quoted_text = None
    if reply_to_chat_msg_id:
        quoted = (
            await DeliveryChatMessage.select(DeliveryChatMessage.message_text)
            .where(DeliveryChatMessage.id == reply_to_chat_msg_id)
            .first()
            .run()
        )
        if quoted:
            quoted_text = quoted.get("message_text")

    # Пересилаємо відповідь іншій стороні в Telegram (наприклад, логістам)
    await dispatch_delivery_chat_to_telegram(delivery, msg, quoted_text=quoted_text)

    saved = await DeliveryChatMessage.select().where(DeliveryChatMessage.id == msg.id).first().run()
    if saved:
        await broadcast_chat_event(
            "DELIVERY_CHAT_MESSAGE_CREATED",
            delivery_id,
            {"message": _serialize_message(saved)},
        )

    return (delivery_id, str(delivery.client or f"Доставка #{delivery_id}"))


async def ensure_delivery_chat_tables() -> None:
    """Гарантує наявність таблиць чату доставок при старті застосунку."""
    for table_cls in (
        DeliveryChatMessage,
        DeliveryTelegramLink,
        DeliveryChatRead,
        TelegramReplySession,
    ):
        await table_cls.create_table(if_not_exists=True).run()


# ---------------------------------------------------------------------------
# FastAPI Router
# ---------------------------------------------------------------------------

router = APIRouter(
    prefix="/deliveries",
    tags=["12. Чат по доставках (Web ↔ Telegram)"],
    dependencies=[Depends(get_current_telegram_user)],
)


@router.get(
    "/chat/summaries",
    response_model=DeliveryChatSummariesResponse,
    summary="Зведення переписок по списку доставок",
)
async def get_delivery_chat_summaries(
    ids: Optional[str] = Query(None, description="Список ID доставок через кому"),
    current_user: Any = Depends(get_current_telegram_user),
):
    user_tg_id = _get_field(current_user, "telegram_id")

    delivery_ids: List[int] = []
    if ids:
        for part in ids.split(","):
            part = part.strip()
            if part.isdigit():
                delivery_ids.append(int(part))

    msg_query = DeliveryChatMessage.select().order_by(DeliveryChatMessage.created_at, ascending=True)
    if delivery_ids:
        msg_query = msg_query.where(DeliveryChatMessage.delivery.is_in(delivery_ids))
    all_messages = await msg_query.run()

    reads_query = DeliveryChatRead.select().where(DeliveryChatRead.user_telegram_id == user_tg_id)
    if delivery_ids:
        reads_query = reads_query.where(DeliveryChatRead.delivery.is_in(delivery_ids))
    read_rows = await reads_query.run()

    read_map: Dict[int, datetime] = {}
    for row in read_rows:
        d_id = row.get("delivery")
        ts = row.get("last_read_at")
        if d_id is not None and isinstance(ts, datetime):
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            read_map[int(d_id)] = ts

    grouped: Dict[int, List[Dict[str, Any]]] = {}
    for m in all_messages:
        d_id = int(m["delivery"])
        grouped.setdefault(d_id, []).append(m)

    summaries: Dict[int, DeliveryChatSummaryItem] = {}
    target_ids = delivery_ids if delivery_ids else list(grouped.keys())

    for d_id in target_ids:
        msgs = grouped.get(d_id, [])
        last_read = read_map.get(d_id)
        unread = 0
        last_user_msg: Optional[Dict[str, Any]] = None

        for m in msgs:
            is_user_msg = m.get("source") != "system"
            if is_user_msg:
                last_user_msg = m
                m_created = m.get("created_at")
                if isinstance(m_created, datetime):
                    if m_created.tzinfo is None:
                        m_created = m_created.replace(tzinfo=timezone.utc)
                    is_own = m.get("author_telegram_id") == user_tg_id
                    if not is_own and (last_read is None or m_created > last_read):
                        unread += 1

        last_msg = last_user_msg or (msgs[-1] if msgs else None)
        summaries[d_id] = DeliveryChatSummaryItem(
            delivery_id=d_id,
            total_count=len(msgs),
            unread_count=unread,
            last_message_text=last_msg.get("message_text") if last_msg else None,
            last_message_author=last_msg.get("author_name") if last_msg else None,
            last_message_source=last_msg.get("source") if last_msg else None,
            last_message_at=last_msg.get("created_at") if last_msg else None,
        )

    return DeliveryChatSummariesResponse(summaries=summaries)


@router.get(
    "/{delivery_id}/chat/messages",
    response_model=DeliveryChatThreadResponse,
    summary="Історія переписки та подій доставки",
)
async def get_delivery_chat_messages(
    delivery_id: int = Path(..., description="ID доставки"),
    current_user: Any = Depends(get_current_telegram_user),
):
    delivery = await Deliveries.objects().where(Deliveries.id == delivery_id).first().run()
    if not delivery:
        raise HTTPException(status_code=404, detail="Доставку не знайдено")

    _, manager_linked, manager_username = await resolve_delivery_manager_info(delivery)
    rows = (
        await DeliveryChatMessage.select()
        .where(DeliveryChatMessage.delivery == delivery_id)
        .order_by(DeliveryChatMessage.created_at, ascending=True)
        .run()
    )

    messages = [_serialize_message(row) for row in rows]
    return {
        "delivery_id": delivery_id,
        "manager_name": delivery.manager,
        "manager_telegram_linked": manager_linked,
        "manager_username": manager_username,
        "messages": messages,
    }


@router.post(
    "/{delivery_id}/chat/messages",
    response_model=DeliveryChatMessageResponse,
    dependencies=[Depends(check_not_guest)],
    summary="Надіслати повідомлення менеджеру/логісту у контексті доставки",
)
async def create_delivery_chat_message(
    delivery_id: int = Path(..., description="ID доставки"),
    request: CreateDeliveryChatMessageRequest = ...,
    current_user: Any = Depends(get_current_telegram_user),
):
    delivery = await Deliveries.objects().where(Deliveries.id == delivery_id).first().run()
    if not delivery:
        raise HTTPException(status_code=404, detail="Доставку не знайдено")

    sender_tg_id = _get_field(current_user, "telegram_id")
    author_name = resolve_user_display_name(current_user)
    author_role = resolve_user_role(sender_tg_id, current_user)

    quoted_text = None
    if request.reply_to_message_id:
        quoted = (
            await DeliveryChatMessage.select()
            .where(
                (DeliveryChatMessage.id == request.reply_to_message_id)
                & (DeliveryChatMessage.delivery == delivery_id)
            )
            .first()
            .run()
        )
        if not quoted:
            raise HTTPException(status_code=404, detail="Цитоване повідомлення не знайдено")
        quoted_text = quoted.get("message_text")

    now_utc = datetime.now(timezone.utc)
    msg = DeliveryChatMessage(
        delivery=delivery_id,
        event_type="message",
        source="web",
        author_telegram_id=sender_tg_id,
        author_name=author_name,
        author_role=author_role,
        message_text=request.message_text.strip(),
        reply_to_message_id=request.reply_to_message_id,
        telegram_delivery_status="saved",
        created_at=now_utc,
        updated_at=now_utc,
    )
    await msg.save().run()

    tg_status, tg_err = await dispatch_delivery_chat_to_telegram(
        delivery=delivery,
        chat_msg=msg,
        quoted_text=quoted_text,
    )

    await DeliveryChatMessage.update(
        {
            DeliveryChatMessage.telegram_delivery_status: tg_status,
            DeliveryChatMessage.telegram_error: tg_err,
        }
    ).where(DeliveryChatMessage.id == msg.id).run()

    # Позначаємо прочитаним для автора
    if sender_tg_id:
        await _upsert_read_state(delivery_id, int(sender_tg_id), now_utc)

    saved = await DeliveryChatMessage.select().where(DeliveryChatMessage.id == msg.id).first().run()
    serialized = _serialize_message(saved)
    await broadcast_chat_event(
        "DELIVERY_CHAT_MESSAGE_CREATED",
        delivery_id,
        {"message": serialized},
    )
    return serialized


@router.put(
    "/{delivery_id}/chat/messages/{message_id}",
    response_model=DeliveryChatMessageResponse,
    dependencies=[Depends(check_not_guest)],
    summary="Редагувати повідомлення у чаті доставки",
)
async def update_delivery_chat_message(
    delivery_id: int = Path(..., description="ID доставки"),
    message_id: UUID = Path(..., description="UUID повідомлення"),
    request: UpdateDeliveryChatMessageRequest = ...,
    current_user: Any = Depends(get_current_telegram_user),
):
    msg = (
        await DeliveryChatMessage.select()
        .where(
            (DeliveryChatMessage.id == message_id)
            & (DeliveryChatMessage.delivery == delivery_id)
        )
        .first()
        .run()
    )
    if not msg:
        raise HTTPException(status_code=404, detail="Повідомлення не знайдено")
    if msg.get("source") == "system":
        raise HTTPException(status_code=400, detail="Системні події не можна редагувати")

    user_tg_id = _get_field(current_user, "telegram_id")
    if msg.get("author_telegram_id") != user_tg_id:
        raise HTTPException(status_code=403, detail="Можна редагувати лише власні повідомлення")

    now_utc = datetime.now(timezone.utc)
    await DeliveryChatMessage.update(
        {
            DeliveryChatMessage.message_text: request.message_text.strip(),
            DeliveryChatMessage.is_edited: True,
            DeliveryChatMessage.updated_at: now_utc,
        }
    ).where(DeliveryChatMessage.id == message_id).run()

    updated = await DeliveryChatMessage.select().where(DeliveryChatMessage.id == message_id).first().run()
    serialized = _serialize_message(updated)
    await broadcast_chat_event(
        "DELIVERY_CHAT_MESSAGE_UPDATED",
        delivery_id,
        {"message": serialized},
    )
    return serialized


@router.delete(
    "/{delivery_id}/chat/messages/{message_id}",
    dependencies=[Depends(check_not_guest)],
    summary="Видалити повідомлення у чаті доставки",
)
async def delete_delivery_chat_message(
    delivery_id: int = Path(..., description="ID доставки"),
    message_id: UUID = Path(..., description="UUID повідомлення"),
    current_user: Any = Depends(get_current_telegram_user),
):
    msg = (
        await DeliveryChatMessage.select()
        .where(
            (DeliveryChatMessage.id == message_id)
            & (DeliveryChatMessage.delivery == delivery_id)
        )
        .first()
        .run()
    )
    if not msg:
        raise HTTPException(status_code=404, detail="Повідомлення не знайдено")
    if msg.get("source") == "system":
        raise HTTPException(status_code=400, detail="Системні події не можна видаляти")

    user_tg_id = _get_field(current_user, "telegram_id")
    is_admin = bool(_get_field(current_user, "is_admin", False))
    if msg.get("author_telegram_id") != user_tg_id and not is_admin:
        raise HTTPException(status_code=403, detail="Недостатньо прав")

    await DeliveryChatMessage.delete().where(DeliveryChatMessage.id == message_id).run()
    await broadcast_chat_event(
        "DELIVERY_CHAT_MESSAGE_DELETED",
        delivery_id,
        {"message_id": str(message_id)},
    )
    return {"status": "ok", "message": "Повідомлення видалено"}


async def _upsert_read_state(delivery_id: int, user_tg_id: int, read_ts: datetime) -> None:
    existing = (
        await DeliveryChatRead.objects()
        .where(
            (DeliveryChatRead.delivery == delivery_id)
            & (DeliveryChatRead.user_telegram_id == user_tg_id)
        )
        .first()
        .run()
    )
    if existing:
        await DeliveryChatRead.update({DeliveryChatRead.last_read_at: read_ts}).where(
            DeliveryChatRead.id == existing.id
        ).run()
    else:
        await DeliveryChatRead(
            delivery=delivery_id,
            user_telegram_id=user_tg_id,
            last_read_at=read_ts,
        ).save().run()


@router.post(
    "/{delivery_id}/chat/read",
    summary="Позначити повідомлення чату доставки як прочитані",
)
async def mark_delivery_chat_read(
    delivery_id: int = Path(..., description="ID доставки"),
    current_user: Any = Depends(get_current_telegram_user),
):
    user_tg_id = _get_field(current_user, "telegram_id")
    if user_tg_id:
        await _upsert_read_state(delivery_id, int(user_tg_id), datetime.now(timezone.utc))
    return {"status": "ok"}
