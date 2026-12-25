import os
import json
import pytz
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from .config import bot, logger, SEND_NOTIFICATIONS, ADMINS_ID, LOGISTICS_TELEGRAM_IDS
from .tables import Events, SchedulerJobConfig

# Таймзона Київ
KIEV_TZ = pytz.timezone("Europe/Kyiv")

# Стан останньої застосованої конфігурації (job_key -> signature string)
_applied_job_signatures: Dict[str, str] = {}

SYNC_JOB_ID = "__scheduler_config_sync__"
SYNC_INTERVAL_SECONDS = 60


def resolve_recipients_from_config(
    recipients_mode: Optional[str],
    custom_recipient_ids: Any,
    default_ids: List[int],
) -> List[int]:
    """
    Визначає список Telegram ID отримувачів за режимом із БД.
    """
    mode = (recipients_mode or "default").strip().lower()
    if mode == "admins":
        return list(set(ADMINS_ID))
    if mode == "logistics":
        return list(set(LOGISTICS_TELEGRAM_IDS))
    if mode == "all":
        return list(set(ADMINS_ID + LOGISTICS_TELEGRAM_IDS))
    if mode == "custom":
        raw = custom_recipient_ids
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except Exception:
                raw = []
        if isinstance(raw, list):
            parsed: List[int] = []
            for item in raw:
                try:
                    parsed.append(int(item))
                except (TypeError, ValueError):
                    pass
            return list(set(parsed))
        return list(set(default_ids))
    return list(set(default_ids))


async def send_event_summary(
    subset: str = "all",
    day: str = "today",
    recipients_override: Optional[List[int]] = None,
):
    """
    Відправляє звіт про події адміністраторам.
    subset: "all" - всі, "unclosed" - лише зі статусом != 2
    day: "today" - на сьогодні, "tomorrow" - на завтра
    """
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). Пропускаємо send_event_summary.")
        return

    now = datetime.now(KIEV_TZ)
    if day == "today":
        target_date = now.date()
        day_str = "на сьогодні"
    else:
        target_date = (now + timedelta(days=1)).date()
        day_str = "на завтра"

    query = Events.select().where(Events.start_event == target_date)
    if subset == "unclosed":
        query = query.where(Events.event_status != 2)
        type_str = "📌 Не закриті події"
    else:
        type_str = "📅 Події"

    events = await query.run()

    if not events:
        return  # Не спамити взагалі, якщо подій немає

    msg_lines = [f"<b>{type_str} {day_str}:</b>", ""]
    for ev in events:
        status_emoji = "✅" if ev["event_status"] == 2 else ("⏳" if ev["event_status"] == 1 else "🆕")
        msg_lines.append(f"{status_emoji} {ev['event']} (Автор: {ev['event_creator_name']})")
    msg = "\n".join(msg_lines)

    if recipients_override is not None:
        admins = recipients_override
    else:
        admins_json = os.getenv("ADMINS", "[]")
        try:
            admins = json.loads(admins_json)
        except Exception as e:
            logger.error(f"Error parsing ADMINS env: {e}")
            return

    from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton

    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🗑 Видалити", callback_data="delete_msg")]
        ]
    )

    for admin_id in admins:
        try:
            await bot.send_message(chat_id=admin_id, text=msg, parse_mode="HTML", reply_markup=keyboard)
        except Exception as e:
            logger.error(f"Error sending scheduled message to {admin_id}: {e}")


async def check_and_delete_messages():
    """
    Перевіряє таблицю ScheduledDeletions та видаляє повідомлення, час яких вийшов.
    """
    from .tables import ScheduledDeletions
    from aiogram.exceptions import TelegramForbiddenError, TelegramBadRequest

    now = datetime.now()
    expired_messages = (
        await ScheduledDeletions.select()
        .where(ScheduledDeletions.delete_at <= now)
        .run()
    )

    if not expired_messages:
        return

    logger.info(f"🧹 Початок очищення застарілих повідомлень ({len(expired_messages)} шт.)")

    for msg in expired_messages:
        try:
            await bot.delete_message(chat_id=msg["chat_id"], message_id=msg["message_id"])
            logger.info(f"🗑 Видалено повідомлення {msg['message_id']} у чаті {msg['chat_id']}")
        except (TelegramForbiddenError, TelegramBadRequest) as e:
            logger.warning(f"⚠️ Не вдалося видалити повідомлення {msg['message_id']} у {msg['chat_id']}: {e}")
        except Exception as e:
            logger.error(f"❌ Помилка при видаленні запланованого повідомлення: {e}")

        # Видаляємо запис з БД у будь-якому випадку (щоб не пробувати вічно)
        await ScheduledDeletions.delete().where(ScheduledDeletions.id == msg["id"]).run()


# --- Дефолтні захардкожені конфігурації всіх 13 завдань ---
DEFAULT_JOBS: List[Dict[str, Any]] = [
    {
        "job_key": "cleanup_messages",
        "name": "Очищення запланованих повідомлень",
        "description": "Видаляє застарілі повідомлення з таблиці ScheduledDeletions.",
        "is_enabled": True,
        "trigger_type": "interval",
        "days_of_week": "*",
        "hour": "",
        "minute": "",
        "interval_minutes": 1,
        "recipients_mode": "default",
        "custom_recipient_ids": [],
        "extra_params": {},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "events_summary_0930",
        "name": "Події на сьогодні (ранок)",
        "description": "Всі події на сьогодні для адміністраторів.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "9",
        "minute": "30",
        "interval_minutes": None,
        "recipients_mode": "admins",
        "custom_recipient_ids": [],
        "extra_params": {"subset": "all", "day": "today"},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "events_summary_1500",
        "name": "Незакриті події на сьогодні (день)",
        "description": "Події зі статусом != 2 на сьогодні для адміністраторів.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "15",
        "minute": "0",
        "interval_minutes": None,
        "recipients_mode": "admins",
        "custom_recipient_ids": [],
        "extra_params": {"subset": "unclosed", "day": "today"},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "events_summary_1700",
        "name": "Події на завтра (вечір)",
        "description": "Всі події на завтра для адміністраторів.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "17",
        "minute": "0",
        "interval_minutes": None,
        "recipients_mode": "admins",
        "custom_recipient_ids": [],
        "extra_params": {"subset": "all", "day": "tomorrow"},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "supplements_check_0930",
        "name": "Перевірка доповнень (09:30)",
        "description": "Статус до постачання містить 'ні', статус заявки != 'затверджено'.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "9",
        "minute": "30",
        "interval_minutes": None,
        "recipients_mode": "default",
        "custom_recipient_ids": [],
        "extra_params": {},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "supplements_check_1400",
        "name": "Перевірка доповнень (14:00)",
        "description": "Статус до постачання містить 'ні', статус заявки != 'затверджено'.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "14",
        "minute": "0",
        "interval_minutes": None,
        "recipients_mode": "default",
        "custom_recipient_ids": [],
        "extra_params": {},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "supplements_check_1700",
        "name": "Перевірка доповнень (17:00)",
        "description": "Статус до постачання містить 'ні', статус заявки != 'затверджено'.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "17",
        "minute": "0",
        "interval_minutes": None,
        "recipients_mode": "default",
        "custom_recipient_ids": [],
        "extra_params": {},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "unresolved_deliveries_1500",
        "name": "Завислі заявки на завтра (15:00)",
        "description": "Заявки у статусі 'Створено' на завтра.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "15",
        "minute": "0",
        "interval_minutes": None,
        "recipients_mode": "all",
        "custom_recipient_ids": [],
        "extra_params": {"target_day": "tomorrow"},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "unresolved_deliveries_1700",
        "name": "Завислі заявки на завтра (17:00)",
        "description": "Заявки у статусі 'Створено' на завтра.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "17",
        "minute": "0",
        "interval_minutes": None,
        "recipients_mode": "all",
        "custom_recipient_ids": [],
        "extra_params": {"target_day": "tomorrow"},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "unresolved_deliveries_1730",
        "name": "Завислі заявки на сьогодні (17:30)",
        "description": "Заявки у статусі 'Створено' на сьогодні.",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "mon-fri",
        "hour": "17",
        "minute": "30",
        "interval_minutes": None,
        "recipients_mode": "all",
        "custom_recipient_ids": [],
        "extra_params": {"target_day": "today"},
        "misfire_grace_time": 60,
    },
    {
        "job_key": "urgent_pickups",
        "name": "Термінові самовивози",
        "description": "Самовивіз на сьогодні, що чекає >= 30 робочих хвилин (09:00–18:00 Пн–Пт).",
        "is_enabled": True,
        "trigger_type": "interval",
        "days_of_week": "mon-fri",
        "hour": "",
        "minute": "",
        "interval_minutes": 5,
        "recipients_mode": "all",
        "custom_recipient_ids": [],
        "extra_params": {
            "threshold_minutes": 30,
            "work_start_hour": 9,
            "work_end_hour": 18,
        },
        "misfire_grace_time": 60,
    },
    {
        "job_key": "np_reminders",
        "name": "Нагадування по доставках НП",
        "description": "Перевірка та відправка запланованих нагадувань з DeliveryReminders.",
        "is_enabled": True,
        "trigger_type": "interval",
        "days_of_week": "*",
        "hour": "",
        "minute": "",
        "interval_minutes": 1,
        "recipients_mode": "default",
        "custom_recipient_ids": [],
        "extra_params": {},
        "misfire_grace_time": 30,
    },
    {
        "job_key": "np_tracking",
        "name": "Трекінг вручення посилок Нової Пошти",
        "description": "Перевірка ТТН через API Нової Пошти (за замовчуванням щодня з 09:00 до 19:00 кожні 2 год).",
        "is_enabled": True,
        "trigger_type": "cron",
        "days_of_week": "*",
        "hour": "9,11,13,15,17,19",
        "minute": "0",
        "interval_minutes": None,
        "recipients_mode": "logistics",
        "custom_recipient_ids": [],
        "extra_params": {"lookback_days": 30},
        "misfire_grace_time": 300,
    },
]

DEFAULT_JOBS_MAP: Dict[str, Dict[str, Any]] = {j["job_key"]: j for j in DEFAULT_JOBS}


def _parse_extra_params(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def _build_job_callable_and_kwargs(job_key: str, cfg: Dict[str, Any]) -> Optional[Tuple[Any, Dict[str, Any]]]:
    """Повертає (func, kwargs) для вказаного job_key та конфігурації."""
    extra = _parse_extra_params(cfg.get("extra_params"))
    recipients_mode = cfg.get("recipients_mode") or "default"
    custom_ids = cfg.get("custom_recipient_ids") or []

    if job_key == "cleanup_messages":
        return check_and_delete_messages, {}

    if job_key.startswith("events_summary_"):
        subset = extra.get("subset", "all")
        day = extra.get("day", "today")
        recipients_override = (
            resolve_recipients_from_config(recipients_mode, custom_ids, ADMINS_ID)
            if recipients_mode != "default"
            else None
        )
        return send_event_summary, {
            "subset": subset,
            "day": day,
            "recipients_override": recipients_override,
        }

    if job_key.startswith("supplements_check_"):
        from .services.supplement_check import check_supplements_and_notify
        admins_override = (
            resolve_recipients_from_config(recipients_mode, custom_ids, ADMINS_ID)
            if recipients_mode != "default"
            else None
        )
        return check_supplements_and_notify, {"admins_override": admins_override}

    if job_key.startswith("unresolved_deliveries_"):
        from .delivery_notifications import check_unresolved_deliveries_and_notify
        target_day = extra.get("target_day", "tomorrow")
        recipients_override = (
            resolve_recipients_from_config(recipients_mode, custom_ids, list(set(ADMINS_ID + LOGISTICS_TELEGRAM_IDS)))
            if recipients_mode != "default"
            else None
        )
        return check_unresolved_deliveries_and_notify, {
            "target_day": target_day,
            "recipients_override": recipients_override,
        }

    if job_key == "urgent_pickups":
        from .delivery_notifications import check_urgent_pickups_and_notify
        recipients_override = (
            resolve_recipients_from_config(recipients_mode, custom_ids, list(set(ADMINS_ID + LOGISTICS_TELEGRAM_IDS)))
            if recipients_mode != "default"
            else None
        )
        return check_urgent_pickups_and_notify, {
            "threshold_minutes": float(extra.get("threshold_minutes", 30.0)),
            "work_start_hour": int(extra.get("work_start_hour", 9)),
            "work_end_hour": int(extra.get("work_end_hour", 18)),
            "recipients_override": recipients_override,
        }

    if job_key == "np_reminders":
        from .services.delivery_reminder_service import process_due_reminders
        return process_due_reminders, {}

    if job_key == "np_tracking":
        from .services.np_tracking_service import check_np_deliveries_status
        logistics_override = (
            resolve_recipients_from_config(recipients_mode, custom_ids, LOGISTICS_TELEGRAM_IDS)
            if recipients_mode != "default"
            else None
        )
        return check_np_deliveries_status, {
            "logistics_override": logistics_override,
            "lookback_days": int(extra.get("lookback_days", 30)),
        }

    return None


def _to_aware_utc(dt: Any) -> Optional[datetime]:
    if not isinstance(dt, datetime):
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _compute_signature(cfg: Dict[str, Any]) -> str:
    paused_until = _to_aware_utc(cfg.get("paused_until"))
    now_utc = datetime.now(timezone.utc)
    is_paused = bool(paused_until and paused_until > now_utc)
    payload = {
        "is_enabled": bool(cfg.get("is_enabled", True)) and not is_paused,
        "paused_until": paused_until.isoformat() if is_paused and paused_until else "",
        "trigger_type": str(cfg.get("trigger_type") or "cron"),
        "days_of_week": str(cfg.get("days_of_week") or ""),
        "hour": str(cfg.get("hour") or ""),
        "minute": str(cfg.get("minute") or ""),
        "interval_minutes": cfg.get("interval_minutes"),
        "recipients_mode": str(cfg.get("recipients_mode") or "default"),
        "custom_recipient_ids": cfg.get("custom_recipient_ids") or [],
        "extra_params": _parse_extra_params(cfg.get("extra_params")),
    }
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)


def _register_job_from_config(cfg: Dict[str, Any], fallback: Optional[Dict[str, Any]] = None):
    job_key = cfg["job_key"]
    sig = _compute_signature(cfg)
    if _applied_job_signatures.get(job_key) == sig:
        return

    # Видаляємо попередню версію джоба, якщо була
    existing = scheduler.get_job(job_key)
    if existing:
        scheduler.remove_job(job_key)

    paused_until = _to_aware_utc(cfg.get("paused_until"))
    now_utc = datetime.now(timezone.utc)
    if paused_until and paused_until > now_utc:
        _applied_job_signatures[job_key] = sig
        logger.info(f"⏸ Завдання планувальника на паузі до {paused_until.isoformat()}: {job_key}")
        return

    if not bool(cfg.get("is_enabled", True)):
        _applied_job_signatures[job_key] = sig
        logger.info(f"⏸ Завдання планувальника вимкнено в адмінці: {job_key}")
        return

    target = _build_job_callable_and_kwargs(job_key, cfg)
    if not target:
        logger.warning(f"⚠️ Невідомий job_key у SchedulerJobConfig: {job_key}")
        return

    func, kwargs = target
    misfire_grace = int((fallback or DEFAULT_JOBS_MAP.get(job_key) or {}).get("misfire_grace_time", 60))
    trigger_type = str(cfg.get("trigger_type") or "cron").strip().lower()

    try:
        if trigger_type == "interval":
            minutes = int(cfg.get("interval_minutes") or 1)
            if minutes < 1:
                minutes = 1
            scheduler.add_job(
                func,
                "interval",
                id=job_key,
                minutes=minutes,
                kwargs=kwargs,
                misfire_grace_time=misfire_grace,
                coalesce=True,
                replace_existing=True,
            )
            logger.info(f"✅ Планувальник: [{job_key}] interval кожні {minutes} хв.")
        else:
            cron_kwargs: Dict[str, Any] = {}
            dow = str(cfg.get("days_of_week") or "").strip()
            hour = str(cfg.get("hour") or "").strip()
            minute = str(cfg.get("minute") or "").strip()
            if dow and dow != "*":
                cron_kwargs["day_of_week"] = dow
            if hour:
                cron_kwargs["hour"] = hour
            if minute:
                cron_kwargs["minute"] = minute
            else:
                cron_kwargs["minute"] = "0"

            scheduler.add_job(
                func,
                "cron",
                id=job_key,
                kwargs=kwargs,
                misfire_grace_time=misfire_grace,
                coalesce=True,
                replace_existing=True,
                **cron_kwargs,
            )
            logger.info(f"✅ Планувальник: [{job_key}] cron {cron_kwargs}.")

        _applied_job_signatures[job_key] = sig
    except Exception as e:
        logger.error(f"❌ Некоректна конфігурація для [{job_key}]: {e}. Пробуємо дефолт.")
        if fallback and fallback is not cfg:
            _applied_job_signatures.pop(job_key, None)
            _register_job_from_config(fallback, fallback=None)


async def seed_default_scheduler_jobs():
    """
    Додає відсутні дефолтні завдання в таблицю SchedulerJobConfig.
    Існуючі записи НЕ перезаписуються, щоб зберігати правки з Piccolo Admin.
    """
    try:
        existing_rows = await SchedulerJobConfig.select(SchedulerJobConfig.job_key).run()
        existing_keys = {row["job_key"] for row in existing_rows}

        inserted = 0
        for job_def in DEFAULT_JOBS:
            if job_def["job_key"] in existing_keys:
                continue
            new_row = SchedulerJobConfig(
                job_key=job_def["job_key"],
                name=job_def["name"],
                description=job_def["description"],
                is_enabled=job_def["is_enabled"],
                trigger_type=job_def["trigger_type"],
                days_of_week=job_def["days_of_week"],
                hour=job_def["hour"],
                minute=job_def["minute"],
                interval_minutes=job_def["interval_minutes"],
                recipients_mode=job_def["recipients_mode"],
                custom_recipient_ids=job_def["custom_recipient_ids"],
                extra_params=job_def["extra_params"],
            )
            await new_row.save().run()
            inserted += 1

        if inserted:
            logger.info(f"🌱 Засіяно {inserted} дефолтних завдань у SchedulerJobConfig.")
    except Exception as e:
        logger.warning(f"⚠️ Не вдалося засіяти SchedulerJobConfig (використаємо дефолти з коду): {e}")


async def sync_scheduler_from_db():
    """
    Синхронізує активні завдання APScheduler з таблицею SchedulerJobConfig.
    Викликається при старті та періодично кожні 60 секунд.
    """
    try:
        rows = await SchedulerJobConfig.select().run()
        if not rows:
            for job_def in DEFAULT_JOBS:
                _register_job_from_config(job_def, fallback=job_def)
            return

        now_utc = datetime.now(timezone.utc)
        for row in rows:
            job_key = row["job_key"]
            paused_until = _to_aware_utc(row.get("paused_until"))
            if paused_until and now_utc >= paused_until:
                # Пауза завершилася — автоматично відновлюємо завдання в БД
                try:
                    await SchedulerJobConfig.update({
                        SchedulerJobConfig.is_enabled: True,
                        SchedulerJobConfig.paused_until: None,
                        SchedulerJobConfig.updated_at: now_utc,
                    }).where(SchedulerJobConfig.job_key == job_key).run()
                    row = dict(row)
                    row["is_enabled"] = True
                    row["paused_until"] = None
                    logger.info(f"▶️ Пауза для [{job_key}] завершилася — завдання автоматично відновлено.")
                except Exception as upd_err:
                    logger.warning(f"⚠️ Не вдалося автоматично відновити [{job_key}]: {upd_err}")

            fallback = DEFAULT_JOBS_MAP.get(job_key)
            _register_job_from_config(row, fallback=fallback)

        # Додаємо дефолти для ключів, яких ще немає в БД
        db_keys = {r["job_key"] for r in rows}
        for job_def in DEFAULT_JOBS:
            if job_def["job_key"] not in db_keys:
                _register_job_from_config(job_def, fallback=job_def)
    except Exception as e:
        logger.warning(f"⚠️ Помилка синхронізації планувальника з БД: {e}. Залишаємо поточний розклад.")
        if not _applied_job_signatures:
            for job_def in DEFAULT_JOBS:
                _register_job_from_config(job_def, fallback=job_def)


scheduler = AsyncIOScheduler(timezone=KIEV_TZ)


async def setup_scheduler():
    """Ініціалізує планувальник: сідує дефолти, застосовує конфіг з БД і запускає автосинхронізацію."""
    # Спочатку реєструємо дефолтні завдання миттєво (на випадок затримки БД),
    # потім сідуємо і синхронізуємо з БД.
    await seed_default_scheduler_jobs()
    await sync_scheduler_from_db()

    # Періодична синхронізація конфігурації з Piccolo Admin (без рестарту сервера)
    scheduler.add_job(
        sync_scheduler_from_db,
        "interval",
        id=SYNC_JOB_ID,
        seconds=SYNC_INTERVAL_SECONDS,
        misfire_grace_time=30,
        coalesce=True,
        replace_existing=True,
    )

    if not scheduler.running:
        scheduler.start()
    logger.info(
        f"Scheduler started with {len(_applied_job_signatures)} configured jobs and DB sync every {SYNC_INTERVAL_SECONDS}s."
    )
