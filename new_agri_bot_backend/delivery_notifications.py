from aiogram.exceptions import TelegramForbiddenError, TelegramBadRequest
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton, WebAppInfo
from .config import bot, LOGISTICS_TELEGRAM_IDS, ADMINS_ID, SEND_NOTIFICATIONS
from .tables import DeliveryNotifications, Deliveries, ClientAddress
import html
import logging
import os
import re
from typing import Any, Dict, Optional, Sequence, Tuple

logger = logging.getLogger("agri_bot")

# Об'єднуємо всіх отримувачів (адмінів та логістів) в один список унікальних ID
# Використовуємо set для унікальності, щоб уникнути подвійних повідомлень
ALL_RECIPIENTS = list(set(LOGISTICS_TELEGRAM_IDS + ADMINS_ID))

async def delete_delivery_notifications(
    delivery_id: int,
    exclude_event_types: Optional[Sequence[str]] = None,
):
    logger.info(f"🔍 Спроба видалення повідомлень для доставки ID: {delivery_id}")
    notifications = await DeliveryNotifications.objects().where(
        DeliveryNotifications.delivery_id == delivery_id
    ).run()

    excluded = set(exclude_event_types or [])
    to_delete = [
        note
        for note in notifications
        if getattr(note, "event_type", None) not in excluded
    ]

    logger.info(
        f"🔍 Знайдено повідомлень: {len(notifications)}, до видалення: {len(to_delete)}"
    )

    for note in to_delete:
        try:
            logger.info(f"🗑 Видалення повідомлення {note.message_id} у чаті {note.telegram_id}")
            await bot.delete_message(chat_id=note.telegram_id, message_id=note.message_id)
        except (TelegramForbiddenError, TelegramBadRequest) as e:
            logger.warning(f"⚠️ Не вдалося видалити повідомлення {note.message_id} для {note.telegram_id}: {e}")
        except Exception as e:
            logger.error(f"❌ Помилка при видаленні повідомлення: {e}")

    if not excluded:
        await DeliveryNotifications.delete().where(
            DeliveryNotifications.delivery_id == delivery_id
        ).run()
    elif to_delete:
        delete_ids = [note.id for note in to_delete if getattr(note, "id", None) is not None]
        if delete_ids:
            await DeliveryNotifications.delete().where(
                DeliveryNotifications.id.is_in(delete_ids)
            ).run()

async def notify_new_delivery(delivery: Deliveries, actor_name: str = None, custom_text: str = None):
    """Сповістити всіх логістів та адмінів про нову доставку"""
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). Пропускаємо notify_new_delivery.")
        return
    # Якщо доставка створюється зі статусом відмінним від "Створено", "Самовивіз" або "Нова Пошта",
    # то це фактично створення + зміна статусу.
    if delivery.status not in ["Створено", "Самовивіз", "Нова Пошта", "Доставка на склад", ""]:
        # Видаляємо старі, якщо були
        await delete_delivery_notifications(delivery.id)
        # Надсилаємо сповіщення про статус
        await notify_delivery_status_change(delivery, delivery.status, actor_name)
        return

    # Стандартна логіка для нової заявки
    await delete_delivery_notifications(delivery.id)
    
    if custom_text:
        text = custom_text
    else:
        safe_client = html.escape(delivery.client)
        safe_manager = html.escape(delivery.manager or "Невідомий")
        safe_address = html.escape(delivery.address or "Не вказано")
        
        if delivery.status == "Самовивіз":
            header = "🚗 <b>Нова заявка на Самовивіз!</b>"
        elif delivery.status == "Нова Пошта":
            header = "📦 <b>Нова заявка на Нову Пошту!</b>"
        elif delivery.status == "Доставка на склад":
            header = "🏭 <b>Нова заявка на доставку на склад!</b>"
        else:
            header = "🆕 <b>Нова заявка на доставку!</b>"

        location_line = f"🏢 Склад: <b>{html.escape(delivery.target_warehouse or 'На розсуд логіста')}</b>\n" if delivery.status == "Доставка на склад" else f"📍 Адреса: {safe_address}\n"

        text = (
            f"{header}\n\n"
            f"👤 Клієнт: <b>{safe_client}</b>\n"
            f"👨‍💼 Менеджер: {safe_manager}\n"
            f"{location_line}"
            f"📅 Дата: {delivery.delivery_date}\n"
            f"⚖️ Вага: {delivery.total_weight} кг\n"
            f"📝 Коментар: {html.escape(delivery.comment or '')}"
        )


    
    logger.info(f"🆕 Спроба сповіщення про нову доставку ID: {delivery.id}")
    logger.info(f"👥 Список отримувачів: {ALL_RECIPIENTS}")
    for admin_id in ALL_RECIPIENTS:
        try:
            logger.info(f"📤 Надсилання повідомлення для {admin_id}")
            msg = await bot.send_message(chat_id=admin_id, text=text, parse_mode="HTML")
            
            # Зберігаємо ID повідомлення для видалення в майбутньому
            new_note = DeliveryNotifications(
                delivery_id=delivery.id,
                telegram_id=admin_id,
                message_id=msg.message_id,
                event_type="created"
            )
            await new_note.save().run()
            logger.info(f"✅ Повідомлення надіслано та збережено в БД. ID запису: {new_note.id}, Message ID: {msg.message_id}")
        except Exception as e:
            logger.error(f"❌ Помилка відправки або збереження повідомлення отримувачу {admin_id}: {e}")

async def _send_and_save_notification(delivery_id: int, text: str, actor_id: int = None, event_type: str = "notification"):
    """Внутрішня функція для розсилки повідомлень всім отримувачам (крім актора)"""
    for admin_id in ALL_RECIPIENTS:
        if actor_id and admin_id == actor_id:
            continue
            
        try:
            msg = await bot.send_message(chat_id=admin_id, text=text, parse_mode="HTML")
            
            new_note = DeliveryNotifications(
                delivery_id=delivery_id,
                telegram_id=admin_id,
                message_id=msg.message_id,
                event_type=event_type
            )
            await new_note.save().run()
            
            # Запланувати видалення через 30 хвилин
            try:
                from .utils import schedule_message_deletion
                await schedule_message_deletion(chat_id=admin_id, message_id=msg.message_id, delay_minutes=30)
            except Exception as e:
                logger.warning(f"⚠️ Не вдалося запланувати видалення повідомлення {msg.message_id}: {e}")
                
        except Exception as e:
            logger.error(f"❌ Помилка відправки повідомлення отримувачу {admin_id}: {e}")


async def notify_delivery_status_change(delivery: Deliveries, status: str, actor_name: str = None, actor_id: int = None):
    """Повідомити всіх логістів про зміну статусу доставки (крім автора зміни)"""
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). Пропускаємо notify_delivery_status_change.")
        return
    
    # 1. Видаляємо попередні статусні повідомлення (але не активні запити даних менеджеру)
    exclude_types = (
        ["request_delivery_details", "request_np_details"]
        if status in ("Потрібні дані доставки", "Потрібні дані НП")
        else None
    )
    await delete_delivery_notifications(delivery.id, exclude_event_types=exclude_types)
    
    # 2. Формуємо текст
    safe_client = html.escape(delivery.client)
    
    if status == "Виконано":
        status_text = "🎉 <b>Виконано</b>"
    else:
        status_text = f"🔄 Статус змінено на: <b>{status}</b>"

    actor_info = f"\n👤 Хто: <b>{html.escape(actor_name)}</b>" if actor_name else ""
    ttn_info = f"\n📦 ТТН: <code>{html.escape(str(delivery.ttn))}</code>" if getattr(delivery, "ttn", None) else ""
    
    text = (
        f"{status_text}\n\n"
        f"👤 Клієнт: <b>{safe_client}</b>"
        f"{actor_info}\n"
        f"📅 Дата: {delivery.delivery_date}"
        f"{ttn_info}"
    )
    
    # 3. Надсилаємо
    await _send_and_save_notification(
        delivery_id=delivery.id, 
        text=text, 
        actor_id=actor_id, 
        event_type="status_change"
    )

async def notify_delivery_date_change(delivery: Deliveries, new_date, actor_name: str = None, actor_id: int = None):
    """Повідомити всіх логістів про зміну дати доставки (крім автора зміни)"""
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено. Пропускаємо notify_delivery_date_change.")
        return
        
    # 1. Видаляємо старі
    await delete_delivery_notifications(delivery.id)
    
    # 2. Формуємо текст
    safe_client = html.escape(delivery.client)
    actor_info = f"\n👤 Хто: <b>{html.escape(actor_name)}</b>" if actor_name else ""
    
    text = (
        f"📅 <b>Змінено дату доставки</b>\n\n"
        f"👤 Клієнт: <b>{safe_client}</b>"
        f"{actor_info}\n"
        f"🆕 <b>Дата: {new_date}</b>"
    )
    
    # 3. Надсилаємо
    await _send_and_save_notification(
        delivery_id=delivery.id, 
        text=text, 
        actor_id=actor_id, 
        event_type="date_change"
    )

async def check_unresolved_deliveries_and_notify(
    target_day: str,
    recipients_override=None,
):
    """
    Перевіряє заявки зі статусом 'Створено' на сьогодні або завтра
    та надсилає сповіщення менеджеру та адміністраторам/логістам.
    """
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). Пропускаємо перевірку завислих заявок.")
        return

    import pytz
    from datetime import datetime, timedelta

    KIEV_TZ = pytz.timezone("Europe/Kyiv")
    now = datetime.now(KIEV_TZ)

    if target_day == "today":
        target_date = now.date()
    elif target_day == "tomorrow":
        target_date = (now + timedelta(days=1)).date()
    else:
        logger.error(f"❌ Невідомий тип дня для перевірки: {target_day}")
        return

    logger.info(f"🔍 Запуск перевірки завислих заявок на дату: {target_date} ({target_day})")

    try:
        # Шукаємо заявки в статусі "Створено" на вказану дату
        deliveries = await Deliveries.objects().where(
            (Deliveries.status == "Створено") &
            (Deliveries.delivery_date == target_date)
        ).run()
    except Exception as e:
        logger.error(f"❌ Помилка отримання заявок з БД: {e}")
        return

    if not deliveries:
        logger.info(f"✅ Завислих заявок на {target_date} не знайдено.")
        return

    logger.info(f"⚠️ Знайдено завислих заявок: {len(deliveries)} на {target_date}")

    for delivery in deliveries:
        safe_client = html.escape(delivery.client)
        safe_manager = html.escape(delivery.manager or "Невідомий")
        
        # Текст для менеджера
        manager_text = (
            f"⚠️ <b>Заявка не прийнята в роботу!</b>\n\n"
            f"👤 Клієнт: <b>{safe_client}</b>\n"
            f"👨‍💼 Менеджер: {safe_manager}\n"
            f"📅 Дата доставки: <b>{delivery.delivery_date}</b>\n"
            f"⚖️ Вага: {delivery.total_weight or 0} кг\n"
            f"📝 Статус: <b>Створено</b>\n\n"
            f"Будь ласка, зв'яжіться з логістом для уточнення деталей доставки."
        )

        # Текст для адміністраторів та логістів
        admin_text = (
            f"⚠️ <b>Заявка не прийнята в роботу!</b>\n\n"
            f"👤 Клієнт: <b>{safe_client}</b>\n"
            f"👨‍💼 Менеджер: {safe_manager}\n"
            f"📅 Дата доставки: <b>{delivery.delivery_date}</b>\n"
            f"⚖️ Вага: {delivery.total_weight or 0} кг\n"
            f"📝 Статус: <b>Створено</b>\n\n"
            f"Будь ласка, перевірте заявку та візьміть її в роботу або зв'яжіться з менеджером."
        )

        # Відправляємо менеджеру (з перевіркою персональних налаштувань та кнопкою відключення)
        from .services.notification_preferences import (
            is_user_notification_enabled,
            build_opt_out_keyboard,
        )
        if delivery.created_by:
            if await is_user_notification_enabled(delivery.created_by, "unresolved_deliveries"):
                try:
                    opt_out_kb = build_opt_out_keyboard("unresolved_deliveries")
                    await bot.send_message(
                        chat_id=delivery.created_by,
                        text=manager_text,
                        parse_mode="HTML",
                        reply_markup=opt_out_kb,
                    )
                    logger.info(f"✅ Надіслано сповіщення менеджеру {delivery.created_by} для доставки {delivery.id}")
                except Exception as e:
                    logger.error(f"❌ Помилка надсилання сповіщення менеджеру {delivery.created_by} для доставки {delivery.id}: {e}")
            else:
                logger.info(f"🔇 Користувач {delivery.created_by} вимкнув сповіщення unresolved_deliveries.")

        # Відправляємо логістам та адмінам (виключаємо менеджера, якщо він є серед них, щоб не дублювати)
        base_recipients = recipients_override if recipients_override is not None else ALL_RECIPIENTS
        admins_to_notify = [adm_id for adm_id in base_recipients if adm_id != delivery.created_by]
        for admin_id in admins_to_notify:
            try:
                await bot.send_message(chat_id=admin_id, text=admin_text, parse_mode="HTML")
                logger.info(f"✅ Надіслано сповіщення адміну/логісту {admin_id} для доставки {delivery.id}")
            except Exception as e:
                logger.error(f"❌ Помилка надсилання сповіщення адміну/логісту {admin_id} для доставки {delivery.id}: {e}")

def get_working_minutes_elapsed(start_dt, end_dt, tz, work_start_hour: int = 9, work_end_hour: int = 18) -> float:
    """
    Рахує кількість робочих хвилин (Пн-Пт, з work_start_hour:00 до work_end_hour:00 за київським часом)
    між start_dt та end_dt. Обидві дати мають бути aware (в таймзоні tz).
    """
    if start_dt >= end_dt:
        return 0.0

    import datetime as dt_mod
    
    total_seconds = 0.0
    current_date = start_dt.date()
    end_date = end_dt.date()

    while current_date <= end_date:
        if current_date.weekday() < 5:  # Пн-Пт
            work_start = tz.localize(dt_mod.datetime.combine(current_date, dt_mod.time(work_start_hour, 0, 0)))
            work_end = tz.localize(dt_mod.datetime.combine(current_date, dt_mod.time(work_end_hour, 0, 0)))

            overlap_start = max(start_dt, work_start)
            overlap_end = min(end_dt, work_end)

            if overlap_start < overlap_end:
                total_seconds += (overlap_end - overlap_start).total_seconds()

        current_date += dt_mod.timedelta(days=1)

    return total_seconds / 60.0

async def check_urgent_pickups_and_notify(
    threshold_minutes: float = 30.0,
    work_start_hour: int = 9,
    work_end_hour: int = 18,
    recipients_override=None,
):
    """
    Перевіряє термінові заявки зі статусом 'Самовивіз' на сьогодні,
    які не були взяті в роботу протягом 30 робочих хвилин (з 09:00 до 18:00 по буднях).
    Надсилає сповіщення менеджеру та адміністраторам.
    """
    if not SEND_NOTIFICATIONS:
        return

    import pytz
    from datetime import datetime, timezone

    KIEV_TZ = pytz.timezone("Europe/Kyiv")
    now_kiev = datetime.now(KIEV_TZ)
    
    # Сповіщення надсилаємо тільки в будні дні
    if now_kiev.weekday() >= 5:
        return

    today_date = now_kiev.date()

    try:
        deliveries = await Deliveries.objects().where(
            (Deliveries.status == "Самовивіз") &
            (Deliveries.delivery_date == today_date)
        ).run()
    except Exception as e:
        logger.error(f"❌ Помилка отримання термінових самовивозів з БД: {e}")
        return

    for delivery in deliveries:
        if not delivery.created_at:
            continue

        # Переводимо naive UTC datetime з БД в aware datetime в KIEV_TZ
        created_at_utc = delivery.created_at.replace(tzinfo=timezone.utc)
        created_at_kiev = created_at_utc.astimezone(KIEV_TZ)

        # Рахуємо робочі хвилини
        working_minutes = get_working_minutes_elapsed(
            created_at_kiev,
            now_kiev,
            KIEV_TZ,
            work_start_hour=work_start_hour,
            work_end_hour=work_end_hour,
        )

        if working_minutes < threshold_minutes:
            continue

        # Перевіряємо, чи вже надсилалося сповіщення про перевищення 30 хвилин
        already_notified = await DeliveryNotifications.objects().where(
            (DeliveryNotifications.delivery_id == delivery.id) &
            (DeliveryNotifications.event_type == "pickup_warning")
        ).first().run()

        if already_notified:
            continue

        logger.info(f"⚠️ Знайдено завислу термінову заявку 'Самовивіз' ID: {delivery.id} (створена: {delivery.created_at}, робочих хвилин: {working_minutes:.1f})")

        safe_client = html.escape(delivery.client)
        safe_manager = html.escape(delivery.manager or "Невідомий")

        # Текст для менеджера
        manager_text = (
            f"⚠️ <b>Терміновий самовивіз не прийнято в роботу!</b>\n\n"
            f"👤 Клієнт: <b>{safe_client}</b>\n"
            f"👨‍💼 Менеджер: {safe_manager}\n"
            f"📅 Дата доставки: <b>{delivery.delivery_date} (Сьогодні)</b>\n"
            f"⚖️ Вага: {delivery.total_weight or 0} кг\n"
            f"📝 Статус: <b>Самовивіз</b>\n\n"
            f"Заявка була створена більше 30 робочих хвилин тому. Будь ласка, зв'яжіться з логістом."
        )

        # Текст для адміністраторів та логістів
        admin_text = (
            f"⚠️ <b>Терміновий самовивіз не прийнято в роботу!</b>\n\n"
            f"👤 Клієнт: <b>{safe_client}</b>\n"
            f"👨‍💼 Менеджер: {safe_manager}\n"
            f"📅 Дата доставки: <b>{delivery.delivery_date} (Сьогодні)</b>\n"
            f"⚖️ Вага: {delivery.total_weight or 0} кг\n"
            f"📝 Статус: <b>Самовивіз</b>\n\n"
            f"Заявка була створена більше 30 робочих хвилин тому. Будь ласка, обробіть її або зв'яжіться з менеджером."
        )

        # Відправляємо менеджеру та зберігаємо в БД (з перевіркою персональних налаштувань)
        from .services.notification_preferences import (
            is_user_notification_enabled,
            build_opt_out_keyboard,
        )
        if delivery.created_by:
            if await is_user_notification_enabled(delivery.created_by, "urgent_pickups"):
                try:
                    opt_out_kb = build_opt_out_keyboard("urgent_pickups")
                    msg = await bot.send_message(
                        chat_id=delivery.created_by,
                        text=manager_text,
                        parse_mode="HTML",
                        reply_markup=opt_out_kb,
                    )
                    new_note = DeliveryNotifications(
                        delivery_id=delivery.id,
                        telegram_id=delivery.created_by,
                        message_id=msg.message_id,
                        event_type="pickup_warning"
                    )
                    await new_note.save().run()
                    logger.info(f"✅ Надіслано та збережено сповіщення про самовивіз менеджеру {delivery.created_by}")
                except Exception as e:
                    logger.error(f"❌ Помилка надсилання сповіщення про самовивіз менеджеру {delivery.created_by}: {e}")
            else:
                logger.info(f"🔇 Користувач {delivery.created_by} вимкнув сповіщення urgent_pickups.")

        # Відправляємо адмінам та логістам та зберігаємо в БД (виключаючи менеджера)
        base_recipients = recipients_override if recipients_override is not None else ALL_RECIPIENTS
        admins_to_notify = [adm_id for adm_id in base_recipients if adm_id != delivery.created_by]
        for admin_id in admins_to_notify:
            try:
                msg = await bot.send_message(chat_id=admin_id, text=admin_text, parse_mode="HTML")
                new_note = DeliveryNotifications(
                    delivery_id=delivery.id,
                    telegram_id=admin_id,
                    message_id=msg.message_id,
                    event_type="pickup_warning"
                )
                await new_note.save().run()
                logger.info(f"✅ Надіслано та збережено сповіщення про самовивіз адміну/логісту {admin_id}")
            except Exception as e:
                logger.error(f"❌ Помилка надсилання сповіщення про самовивіз адміну/логісту {admin_id}: {e}")


async def notify_request_np_details_to_manager(delivery: Deliveries, comment: str = None):
    """Надіслати повідомлення менеджеру з кнопкою Mini App для заповнення реквізитів Нової Пошти"""
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). notify_request_np_details_to_manager пропущено.")
        return

    if not delivery.created_by:
        logger.warning(f"⚠️ Немає created_by для доставки {delivery.id}. Неможливо надіслати запит менеджеру.")
        return

    base_url = (os.getenv("WEBAPP_URL") or "https://telegram-mini-app-six-inky.vercel.app").rstrip("/").replace("localhost", "127.0.0.1")
    fill_url = f"{base_url}/delivery/np/{delivery.id}"

    if fill_url.startswith("https"):
        button = InlineKeyboardButton(text="📦 Заповнити дані Нової Пошти", web_app=WebAppInfo(url=fill_url))
    else:
        button = InlineKeyboardButton(text="📦 Заповнити дані Нової Пошти", url=fill_url)

    keyboard = InlineKeyboardMarkup(inline_keyboard=[[button]])

    safe_client = html.escape(delivery.client or "")
    text = (
        f"⚠️ <b>Потрібні дані для відправки Новою Поштою!</b>\n\n"
        f"👤 Клієнт: <b>{safe_client}</b>\n"
        f"📅 Очікувана дата: <b>{delivery.delivery_date or 'Не вказана'}</b>\n"
    )
    if comment and comment.strip():
        text += f"\n💬 <b>Коментар логіста:</b> <i>{html.escape(comment.strip())}</i>\n"

    text += "\nБудь ласка, вкажіть відділення або адресу одержувача та контактні дані, натиснувши кнопку нижче:"

    try:
        msg = await bot.send_message(
            chat_id=delivery.created_by,
            text=text,
            parse_mode="HTML",
            reply_markup=keyboard
        )
        new_note = DeliveryNotifications(
            delivery_id=delivery.id,
            telegram_id=delivery.created_by,
            message_id=msg.message_id,
            event_type="request_np_details"
        )
        await new_note.save().run()
        logger.info(f"✅ Сповіщення менеджеру {delivery.created_by} по доставці {delivery.id} надіслано.")
    except Exception as e:
        logger.error(f"❌ Помилка надсилання сповіщення менеджеру {delivery.created_by}: {e}")


async def notify_np_details_filled(delivery: Deliveries, actor_name: str = None):
    """Сповістити всіх логістів та адмінів про те, що менеджер заповнив дані Нової Пошти"""
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). notify_np_details_filled пропущено.")
        return

    try:
        pending_notes = await DeliveryNotifications.objects().where(
            (DeliveryNotifications.delivery_id == delivery.id)
            & (DeliveryNotifications.event_type == "request_np_details")
        ).run()
        for note in pending_notes:
            try:
                await bot.delete_message(chat_id=note.telegram_id, message_id=note.message_id)
            except Exception:
                pass
        if pending_notes:
            await DeliveryNotifications.delete().where(
                (DeliveryNotifications.delivery_id == delivery.id)
                & (DeliveryNotifications.event_type == "request_np_details")
            ).run()
    except Exception as e:
        logger.warning(f"⚠️ Не вдалося очистити старі запити НП по доставці {delivery.id}: {e}")

    safe_client = html.escape(delivery.client or "")
    safe_address = html.escape(delivery.address or "Не вказано")
    safe_contact = html.escape(delivery.contact or "")
    safe_phone = html.escape(delivery.phone or "")
    actor_info = f"\n👤 Менеджер: <b>{html.escape(actor_name)}</b>" if actor_name else ""

    text = (
        f"📦 <b>Дані Нової Пошти заповнено!</b>\n\n"
        f"👤 Клієнт: <b>{safe_client}</b>{actor_info}\n"
        f"📍 Відділення / Адреса: <b>{safe_address}</b>\n"
        f"📞 Одержувач: <b>{safe_contact} {safe_phone}</b>\n"
    )
    if delivery.comment:
        text += f"📝 Коментар: <i>{html.escape(delivery.comment)}</i>\n"

    for admin_id in ALL_RECIPIENTS:
        try:
            msg = await bot.send_message(chat_id=admin_id, text=text, parse_mode="HTML")
            new_note = DeliveryNotifications(
                delivery_id=delivery.id,
                telegram_id=admin_id,
                message_id=msg.message_id,
                event_type="np_filled"
            )
            await new_note.save().run()
            logger.info(f"✅ Сповіщення про заповнення НП надіслано логісту/адміну {admin_id}")
        except Exception as e:
            logger.error(f"❌ Помилка надсилання сповіщення про заповнення НП отримувачу {admin_id}: {e}")


async def find_client_address_by_name(client_name: Optional[str]) -> Optional[Dict[str, Any]]:
    """
    Знаходить запис ClientAddress за назвою клієнта
    (точний збіг, ilike, нормалізація пробілів).
    """
    raw_name = (client_name or "").strip()
    if not raw_name:
        return None

    record = await ClientAddress.select().where(ClientAddress.client == raw_name).first().run()
    if record:
        return record

    record = await ClientAddress.select().where(ClientAddress.client.ilike(raw_name)).first().run()
    if record:
        return record

    norm_name = " ".join(raw_name.split())
    if norm_name != raw_name:
        record = await ClientAddress.select().where(ClientAddress.client.ilike(norm_name)).first().run()
        if record:
            return record

    all_rows = await ClientAddress.select().run()
    norm_lower = norm_name.lower()
    for row in all_rows:
        row_norm = " ".join(str(row.get("client") or "").split()).lower()
        if row_norm == norm_lower:
            return row

    return None


def compose_client_address_text(client_address: Optional[Dict[str, Any]]) -> str:
    """Формує текстову адресу із запису довідника ClientAddress."""
    if not client_address:
        return ""

    parts = []
    region = str(client_address.get("region") or "").strip()
    area = str(client_address.get("area") or "").strip()
    commune = str(client_address.get("commune") or "").strip()
    city = str(client_address.get("city") or "").strip()

    if region and region.lower() != "undefined":
        parts.append(f"{region} обл.")
    if area and area.lower() != "undefined":
        parts.append(f"{area} район")
    if commune and commune.lower() != "undefined":
        parts.append(f"{commune} громада")
    if city and city.lower() != "undefined":
        parts.append(city)

    if parts:
        return ", ".join(parts)

    return str(client_address.get("address") or "").strip()


def strip_pickup_comment_prefix(comment: Optional[str]) -> str:
    """
    Видаляє технічні префікси самовивозу та службові рядки запиту логіста,
    залишаючи коментар менеджера.
    """
    if not comment:
        return ""

    cleaned = comment.strip()
    # 1. Формат із ТТН: "САМОВИВІЗ (ТТН, ...). ... Адреса: ..."
    cleaned = re.sub(
        r"^САМОВИВІЗ\s*\([^)]*\)[^\n]*(?:\n\n|\n|$)",
        "",
        cleaned,
        flags=re.IGNORECASE,
    )
    # 2. Звичайний формат: "САМОВИВІЗ." / "САМОВИВІЗ:" / "САМОВИВІЗ "
    cleaned = re.sub(r"^САМОВИВІЗ[.:!\s-]*", "", cleaned, flags=re.IGNORECASE)
    # 3. Службові нотатки логіста при запиті даних ("[Логіст ...]: ...")
    lines = [
        line
        for line in cleaned.split("\n")
        if not re.match(r"^\s*\[Логіст[^\]]*\]:", line, flags=re.IGNORECASE)
    ]
    return "\n".join(lines).strip()


def resolve_restored_delivery_status(previous_status: Optional[str]) -> str:
    """Повертає 'В роботі', якщо заявка вже була в роботі до запиту; інакше 'Створено'."""
    lower = (previous_status or "").strip().lower()
    if lower in ("в роботі", "inprogress"):
        return "В роботі"
    return "Створено"


def _has_valid_coordinates(client_address: Optional[Dict[str, Any]]) -> bool:
    if not client_address:
        return False
    try:
        lat = float(client_address.get("latitude") or 0)
        lng = float(client_address.get("longitude") or 0)
        return lat != 0.0 and lng != 0.0
    except (TypeError, ValueError):
        return False


async def notify_request_delivery_details_to_manager(
    delivery: Deliveries,
    manager_tg_id: int,
    comment: Optional[str] = None,
    client_address: Optional[Dict[str, Any]] = None,
) -> Tuple[bool, Optional[str]]:
    """
    Надсилає менеджеру запит на уточнення/підтвердження адреси та контакту
    для переведення заявки із самовивозу на звичайну доставку.
    Якщо у базі вже є валідні адреса, координати, контакт і телефон — додає кнопку
    швидкого підтвердження в 1 клік, а також кнопку Mini App для редагування.
    Повертає (успішність, текст помилки якщо не надіслано).
    """
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). notify_request_delivery_details_to_manager пропущено.")
        return False, "Сповіщення вимкнено в конфігурації сервера (SEND_NOTIFICATIONS=false)"

    if not manager_tg_id:
        logger.warning(f"⚠️ Немає telegram_id менеджера для доставки {delivery.id}.")
        return False, "Не знайдено Telegram ID менеджера"

    base_url = (
        os.getenv("WEBAPP_URL") or "https://telegram-mini-app-six-inky.vercel.app"
    ).rstrip("/").replace("localhost", "127.0.0.1")
    fill_url = f"{base_url}/delivery/fill/{delivery.id}"

    db_address = compose_client_address_text(client_address)
    has_coords = _has_valid_coordinates(client_address)
    db_contact = (getattr(delivery, "contact", None) or "").strip() or str(
        (client_address or {}).get("representative") or ""
    ).strip()
    db_phone = (getattr(delivery, "phone", None) or "").strip() or str(
        (client_address or {}).get("phone1") or ""
    ).strip()

    can_quick_confirm = bool(db_address and has_coords and db_contact and db_phone)

    rows = []
    if can_quick_confirm:
        rows.append([
            InlineKeyboardButton(
                text="✅ Підтвердити дані з бази",
                callback_data=f"confirm_delivery_db:{delivery.id}",
            )
        ])
        edit_btn_text = "✏️ Змінити / перевірити в Mini App"
    else:
        edit_btn_text = "📝 Вказати адресу та контакт"

    if fill_url.startswith("https"):
        rows.append([InlineKeyboardButton(text=edit_btn_text, web_app=WebAppInfo(url=fill_url))])
    else:
        rows.append([InlineKeyboardButton(text=edit_btn_text, url=fill_url)])

    keyboard = InlineKeyboardMarkup(inline_keyboard=rows)

    safe_client = html.escape(delivery.client or "")
    text = (
        f"🚚 <b>Потрібні дані для переведення на звичайну доставку!</b>\n\n"
        f"🆔 Заявка: <b>№{delivery.id}</b>\n"
        f"👤 Клієнт: <b>{safe_client}</b>\n"
        f"📅 Дата доставки: <b>{delivery.delivery_date or 'Не вказана'}</b>\n"
        f"⚖️ Вага: <b>{delivery.total_weight or 0} кг</b>\n"
    )

    if db_address or db_contact or db_phone:
        text += "\n📋 <b>Дані у базі (перевірте актуальність):</b>\n"
        text += f"📍 Адреса: <b>{html.escape(db_address) if db_address else 'Відсутня'}</b>"
        if db_address and not has_coords:
            text += " <i>(немає координат на карті)</i>"
        text += "\n"
        text += f"👤 Контакт: <b>{html.escape(db_contact) if db_contact else 'Не вказано'}</b>\n"
        text += f"📞 Телефон: <b>{html.escape(db_phone) if db_phone else 'Не вказано'}</b>\n"

    if comment and comment.strip():
        text += f"\n💬 <b>Коментар логіста:</b> <i>{html.escape(comment.strip())}</i>\n"

    if can_quick_confirm:
        text += "\nЯкщо ці дані актуальні — підтвердьте в 1 клік або відредагуйте через Mini App:"
    else:
        text += "\nБудь ласка, вкажіть точну адресу на карті, контактну особу та телефон через Mini App:"

    try:
        msg = await bot.send_message(
            chat_id=manager_tg_id,
            text=text,
            parse_mode="HTML",
            reply_markup=keyboard,
        )
        new_note = DeliveryNotifications(
            delivery_id=delivery.id,
            telegram_id=manager_tg_id,
            message_id=msg.message_id,
            event_type="request_delivery_details",
        )
        await new_note.save().run()
        logger.info(
            f"✅ Запит даних доставки №{delivery.id} надіслано менеджеру {manager_tg_id}."
        )
        return True, None
    except Exception as e:
        logger.error(
            f"❌ Помилка надсилання запиту даних доставки №{delivery.id} менеджеру {manager_tg_id}: {e}"
        )
        return False, str(e)


async def notify_delivery_details_filled(
    delivery: Deliveries,
    actor_name: Optional[str] = None,
    clear_pending_requests: bool = False,
):
    """Сповістити всіх логістів та адмінів, що менеджер підтвердив/заповнив адресу та контакт доставки."""
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). notify_delivery_details_filled пропущено.")
        return

    if clear_pending_requests:
        try:
            pending_notes = await DeliveryNotifications.objects().where(
                (DeliveryNotifications.delivery_id == delivery.id)
                & (DeliveryNotifications.event_type == "request_delivery_details")
            ).run()
            for note in pending_notes:
                try:
                    await bot.delete_message(chat_id=note.telegram_id, message_id=note.message_id)
                except Exception:
                    pass
            if pending_notes:
                await DeliveryNotifications.delete().where(
                    (DeliveryNotifications.delivery_id == delivery.id)
                    & (DeliveryNotifications.event_type == "request_delivery_details")
                ).run()
        except Exception as e:
            logger.warning(f"⚠️ Не вдалося очистити старі запити по доставці {delivery.id}: {e}")

    safe_client = html.escape(delivery.client or "")
    safe_address = html.escape(delivery.address or "Не вказано")
    safe_contact = html.escape(delivery.contact or "")
    safe_phone = html.escape(delivery.phone or "")
    safe_status = html.escape(delivery.status or "Створено")
    actor_info = f"\n👤 Підтвердив: <b>{html.escape(actor_name)}</b>" if actor_name else ""

    text = (
        f"🚚 <b>Дані для доставки підтверджено!</b>\n\n"
        f"🆔 Заявка: <b>№{delivery.id}</b> ({safe_status})\n"
        f"👤 Клієнт: <b>{safe_client}</b>{actor_info}\n"
        f"📍 Адреса: <b>{safe_address}</b>\n"
        f"📞 Отримувач: <b>{safe_contact} {safe_phone}</b>\n"
    )
    if delivery.comment:
        text += f"📝 Коментар: <i>{html.escape(delivery.comment)}</i>\n"

    for admin_id in ALL_RECIPIENTS:
        try:
            msg = await bot.send_message(chat_id=admin_id, text=text, parse_mode="HTML")
            new_note = DeliveryNotifications(
                delivery_id=delivery.id,
                telegram_id=admin_id,
                message_id=msg.message_id,
                event_type="delivery_filled",
            )
            await new_note.save().run()
            logger.info(f"✅ Сповіщення про заповнення адреси доставки №{delivery.id} надіслано {admin_id}")
        except Exception as e:
            logger.error(f"❌ Помилка надсилання сповіщення про заповнення доставки {admin_id}: {e}")




