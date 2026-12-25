from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton

from ..config import logger
from ..tables import UserNotificationPreference
from ..telegram_auth import get_current_telegram_user

# Реєстр типів сповіщень, які користувач може вимикати/вмикати персонально
NOTIFICATION_TYPES: Dict[str, Dict[str, str]] = {
    "supplements_check": {
        "label": "Статуси доповнень",
        "description": "Планові перевірки доповнень із некоректними статусами (Пн–Пт: 09:30, 14:00, 17:00).",
    },
    "unresolved_deliveries": {
        "label": "Завислі заявки (Створено)",
        "description": "Нагадування про заявки на доставку, які не прийнято в роботу.",
    },
    "urgent_pickups": {
        "label": "Термінові самовивози",
        "description": "Попередження про самовивіз на сьогодні, що чекає понад 30 робочих хвилин.",
    },
    "np_delivery_received": {
        "label": "Вручення посилок Нової Пошти",
        "description": "Сповіщення, коли клієнт отримав посилку за ТТН.",
    },
    "moved_items": {
        "label": "Переміщення товарів",
        "description": "Звіти про нові дані щодо переміщення товарів за вашими контрактами.",
    },
}

MUTE_DURATIONS: Dict[str, Dict[str, Any]] = {
    "1d": {"label": "1 день", "delta": timedelta(days=1)},
    "3d": {"label": "3 дні", "delta": timedelta(days=3)},
    "7d": {"label": "1 тиждень", "delta": timedelta(days=7)},
    "30d": {"label": "1 місяць", "delta": timedelta(days=30)},
    "forever": {"label": "Назавжди", "delta": None},
}


def _to_aware_utc(dt: Any) -> Optional[datetime]:
    if not isinstance(dt, datetime):
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def get_notification_type_label(notification_type: str) -> str:
    meta = NOTIFICATION_TYPES.get(notification_type)
    return meta["label"] if meta else notification_type


def build_opt_out_keyboard(
    notification_type: str,
    extra_rows: Optional[List[List[InlineKeyboardButton]]] = None,
) -> InlineKeyboardMarkup:
    """Формує inline-клавіатуру з кнопкою вибору періоду відключення."""
    rows: List[List[InlineKeyboardButton]] = list(extra_rows or [])
    rows.append([
        InlineKeyboardButton(
            text="🔕 Вимкнути ці сповіщення",
            callback_data=f"notif_optout:{notification_type}",
        )
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_mute_duration_keyboard(notification_type: str) -> InlineKeyboardMarkup:
    """Клавіатура вибору терміну паузи сповіщень у Telegram."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="1 день", callback_data=f"notif_mute:{notification_type}:1d"),
                InlineKeyboardButton(text="3 дні", callback_data=f"notif_mute:{notification_type}:3d"),
            ],
            [
                InlineKeyboardButton(text="1 тиждень", callback_data=f"notif_mute:{notification_type}:7d"),
                InlineKeyboardButton(text="1 місяць", callback_data=f"notif_mute:{notification_type}:30d"),
            ],
            [
                InlineKeyboardButton(text="♾ Назавжди", callback_data=f"notif_mute:{notification_type}:forever"),
                InlineKeyboardButton(text="↩️ Скасувати", callback_data=f"notif_mute:{notification_type}:cancel"),
            ],
        ]
    )


async def is_user_notification_enabled(telegram_id: Optional[int], notification_type: str) -> bool:
    """
    Перевіряє, чи увімкнено вказаний тип сповіщень для користувача.
    - Якщо запису немає -> True.
    - Якщо muted_until у майбутньому -> False (тимчасово заглушено).
    - Якщо muted_until минув -> автоматично вмикаємо назад і повертаємо True.
    - Якщо is_enabled == False і muted_until порожній -> False (вимкнено назавжди).
    """
    if not telegram_id:
        return False
    try:
        pref = (
            await UserNotificationPreference.objects()
            .where(
                (UserNotificationPreference.telegram_id == int(telegram_id))
                & (UserNotificationPreference.notification_type == notification_type)
            )
            .first()
            .run()
        )
        if pref is None:
            return True

        now_utc = datetime.now(timezone.utc)
        muted_until = _to_aware_utc(getattr(pref, "muted_until", None))

        if muted_until:
            if now_utc < muted_until:
                return False
            # Термін паузи минув — автоматично вмикаємо назад
            pref.is_enabled = True
            pref.muted_until = None
            pref.updated_at = now_utc
            await pref.save().run()
            logger.info(f"▶️ Пауза для {telegram_id}/{notification_type} завершилася — сповіщення відновлено.")
            return True

        return bool(pref.is_enabled)
    except Exception as e:
        logger.warning(
            f"⚠️ Помилка перевірки UserNotificationPreference для {telegram_id}/{notification_type}: {e}"
        )
        return True


async def set_user_notification_preference(
    telegram_id: int,
    notification_type: str,
    is_enabled: bool,
    muted_until: Optional[datetime] = None,
) -> UserNotificationPreference:
    """Створює або оновлює налаштування сповіщення для конкретного користувача."""
    now_utc = datetime.now(timezone.utc)
    normalized_muted = None if is_enabled else _to_aware_utc(muted_until)

    pref = (
        await UserNotificationPreference.objects()
        .where(
            (UserNotificationPreference.telegram_id == int(telegram_id))
            & (UserNotificationPreference.notification_type == notification_type)
        )
        .first()
        .run()
    )
    if pref:
        pref.is_enabled = is_enabled
        pref.muted_until = normalized_muted
        pref.updated_at = now_utc
        await pref.save().run()
        return pref

    pref = UserNotificationPreference(
        telegram_id=int(telegram_id),
        notification_type=notification_type,
        is_enabled=is_enabled,
        muted_until=normalized_muted,
        updated_at=now_utc,
    )
    await pref.save().run()
    return pref


async def get_user_all_preferences(telegram_id: int) -> List[Dict[str, Any]]:
    """Повертає повний список типів сповіщень з їхнім поточним статусом та muted_until."""
    now_utc = datetime.now(timezone.utc)
    existing_map: Dict[str, Dict[str, Any]] = {}
    try:
        rows = (
            await UserNotificationPreference.select()
            .where(UserNotificationPreference.telegram_id == int(telegram_id))
            .run()
        )
        for row in rows:
            n_type = row["notification_type"]
            muted_until = _to_aware_utc(row.get("muted_until"))
            is_enabled = bool(row["is_enabled"])
            if muted_until:
                if now_utc < muted_until:
                    is_enabled = False
                else:
                    # Автоматично відновлюємо, якщо термін вийшов
                    try:
                        await UserNotificationPreference.update({
                            UserNotificationPreference.is_enabled: True,
                            UserNotificationPreference.muted_until: None,
                            UserNotificationPreference.updated_at: now_utc,
                        }).where(UserNotificationPreference.id == row["id"]).run()
                    except Exception:
                        pass
                    is_enabled = True
                    muted_until = None

            existing_map[n_type] = {
                "is_enabled": is_enabled,
                "muted_until": muted_until.isoformat() if muted_until else None,
            }
    except Exception as e:
        logger.warning(f"⚠️ Не вдалося прочитати налаштування сповіщень для {telegram_id}: {e}")

    result: List[Dict[str, Any]] = []
    for n_type, meta in NOTIFICATION_TYPES.items():
        state = existing_map.get(n_type)
        result.append({
            "notification_type": n_type,
            "label": meta["label"],
            "description": meta["description"],
            "is_enabled": state["is_enabled"] if state else True,
            "muted_until": state["muted_until"] if state else None,
        })
    return result


async def get_user_disabled_notifications(telegram_id: int) -> List[Dict[str, Any]]:
    """Повертає лише ті типи сповіщень, які користувач вимкнув або тимчасово заглушив."""
    all_prefs = await get_user_all_preferences(telegram_id)
    return [item for item in all_prefs if not item["is_enabled"]]


# --- FastAPI Router ---
router = APIRouter(prefix="/notifications", tags=["10. Налаштування сповіщень"])


class UpdateNotificationPreferenceRequest(BaseModel):
    notification_type: str
    is_enabled: bool
    muted_until: Optional[datetime] = None


@router.get("/preferences", summary="Отримати персональні налаштування сповіщень")
async def get_my_notification_preferences(current_user=Depends(get_current_telegram_user)):
    tg_id = current_user.telegram_id
    all_prefs = await get_user_all_preferences(tg_id)
    disabled = [p for p in all_prefs if not p["is_enabled"]]
    return {
        "preferences": all_prefs,
        "disabled": disabled,
        "disabled_count": len(disabled),
    }


@router.put("/preferences", summary="Оновити статус типу сповіщень для поточного користувача")
async def update_my_notification_preference(
    payload: UpdateNotificationPreferenceRequest,
    current_user=Depends(get_current_telegram_user),
):
    if payload.notification_type not in NOTIFICATION_TYPES:
        raise HTTPException(
            status_code=400,
            detail=f"Невідомий тип сповіщень: {payload.notification_type}",
        )
    tg_id = current_user.telegram_id
    await set_user_notification_preference(
        telegram_id=tg_id,
        notification_type=payload.notification_type,
        is_enabled=payload.is_enabled,
        muted_until=payload.muted_until,
    )
    all_prefs = await get_user_all_preferences(tg_id)
    disabled = [p for p in all_prefs if not p["is_enabled"]]
    return {
        "status": "ok",
        "preferences": all_prefs,
        "disabled": disabled,
        "disabled_count": len(disabled),
    }
