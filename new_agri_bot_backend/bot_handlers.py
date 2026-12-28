import html
from datetime import datetime, timedelta, timezone
from uuid import UUID
from aiogram import Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton
from .config import logger, bot, ADMINS_ID, SUPERADMIN_TELEGRAM_ID
from .telegram_auth import confirm_login_token
from .mcp_linking import confirm_mcp_linking, cancel_mcp_linking
from .tables import Users

def setup_bot_handlers(dp: Dispatcher):
    """
    Налаштовує обробники повідомлень для Telegram-бота.
    """
    
    @dp.message(CommandStart())
    async def handle_bot_start(message):
        """Handle /start command"""
        telegram_id = message.from_user.id
        first_name = message.from_user.first_name or ""
        last_name = message.from_user.last_name or ""
        username = message.from_user.username or ""

        # Автоматично зберігаємо / оновлюємо користувача в таблиці Users
        user = None
        now_utc = datetime.now(timezone.utc)
        try:
            user = await Users.objects().where(Users.telegram_id == telegram_id).first().run()
            if not user:
                user = Users(
                    telegram_id=telegram_id,
                    username=username,
                    first_name=first_name,
                    last_name=last_name,
                    is_allowed=False,
                    is_guest=False,
                    registration_date=now_utc,
                    last_activity_date=now_utc,
                )
                await user.save().run()
                logger.info(f"✅ Додано нового користувача в Users через /start: {telegram_id} (@{username})")
            else:
                user.username = username
                user.first_name = first_name
                user.last_name = last_name
                user.last_activity_date = now_utc
                await user.save().run()
        except Exception as e:
            logger.error(f"❌ Помилка автореєстрації в handle_bot_start: {e}")

        # Обробка weblogin_ токенів для авторизації на сайті
        text = message.text or ""
        parts = text.split(" ", 1)
        if len(parts) == 2 and parts[1].startswith("weblogin_"):
            token = parts[1][len("weblogin_"):]
            success = await confirm_login_token(token, telegram_id)
            if success:
                await message.answer(
                    "✅ Вхід підтверджено! Поверніться в браузер — сторінка завантажиться автоматично."
                )
            else:
                await message.answer(
                    "❌ Посилання не знайдено або вже використано. Спробуйте ще раз."
                )
            return

        # Обробка mcp_ токенів для зв'язування з ChatGPT / MCP Gateway
        if len(parts) == 2 and (parts[1].startswith("mcp_") or parts[1].startswith("link_")):
            nonce = parts[1][4:] if parts[1].startswith("mcp_") else parts[1][5:]
            if len(nonce) > 52:
                await message.answer(
                    "❌ Недійсне посилання для прив'язки: токен перевищує допустиму довжину."
                )
                return

            if not user or not user.is_allowed:
                await message.answer(
                    "❌ Доступ заборонено: ваш акаунт не активовано або заблоковано в системі Eridon."
                )
                return

            keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="✅ Підтвердити прив'язку",
                        callback_data=f"mcp_confirm_{nonce}"
                    ),
                    InlineKeyboardButton(
                        text="❌ Скасувати",
                        callback_data=f"mcp_cancel_{nonce}"
                    ),
                ]
            ])
            display_name = html.escape(str(user.full_name_for_orders or first_name or "Користувач"))
            await message.answer(
                "⚠️ <b>Запит на підключення до ChatGPT MCP Gateway</b>\n\n"
                f"👤 Користувач: <b>{display_name}</b>\n"
                f"🆔 Telegram ID: <code>{telegram_id}</code>\n\n"
                "Ви підтверджуєте прив'язку вашого облікового запису Eridon до ChatGPT?",
                reply_markup=keyboard,
                parse_mode="HTML",
            )
            return

        is_pending = not user or not user.is_allowed

        if is_pending:
            # Клавіатура для вибору ролі адміністратором
            keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(text="👑 Адмін", callback_data=f"approve_admin_{telegram_id}"),
                    InlineKeyboardButton(text="👤 Користувач", callback_data=f"approve_user_{telegram_id}"),
                ],
                [
                    InlineKeyboardButton(text="👁 Гість", callback_data=f"approve_guest_{telegram_id}"),
                    InlineKeyboardButton(text="❌ Відмовити", callback_data=f"reject_{telegram_id}"),
                ]
            ])

            target_admin_id = SUPERADMIN_TELEGRAM_ID or (ADMINS_ID[0] if ADMINS_ID else None)
            if target_admin_id:
                try:
                    await bot.send_message(
                        chat_id=target_admin_id,
                        text=(
                            f"👤 <b>Запит на доступ від користувача!</b>\n\n"
                            f"Ім'я: <b>{first_name} {last_name}</b>\n"
                            f"Username: @{username or 'немає'}\n"
                            f"Telegram ID: <code>{telegram_id}</code>\n\n"
                            f"Оберіть роль для надання доступу:"
                        ),
                        reply_markup=keyboard,
                        parse_mode="HTML"
                    )
                except Exception as err:
                    logger.warning(f"Не вдалося надіслати сповіщення суперадміну {target_admin_id}: {err}")

            await message.answer(
                f"Вітаю, {first_name}! 👋\n\n"
                f"Я бот Eridon.\n"
                f"Ваш Telegram ID: <code>{telegram_id}</code> <i>(натисніть, щоб скопіювати)</i>\n\n"
                f"⏳ <b>Ваш запит на доступ надіслано адміністратору.</b>\n"
                f"Очікуйте підтвердження — вам надійде сповіщення в цей чат.",
                parse_mode="HTML"
            )
        else:
            await message.answer(
                f"Вітаю, {first_name}! 👋\n\n"
                f"Я бот Eridon.\n"
                f"Ваш Telegram ID: <code>{telegram_id}</code> <i>(натисніть, щоб скопіювати)</i>\n\n"
                f"✅ У вас є активний доступ до системи.\n"
                f"• Для входу у веб-додаток з комп'ютера — надішліть 6-значний код з екрана.",
                parse_mode="HTML"
            )

    @dp.callback_query(F.data.startswith("approve_admin_") | F.data.startswith("approve_user_") | F.data.startswith("approve_guest_"))
    async def handle_approve_user_callback(callback: CallbackQuery):
        """Обробник надання доступу та вибору ролі адміністратором"""
        # Перевірка: тільки суперадмін може затверджувати доступ
        approver_id = SUPERADMIN_TELEGRAM_ID or (ADMINS_ID[0] if ADMINS_ID else None)
        if approver_id and callback.from_user.id != approver_id:
            await callback.answer("❌ Тільки суперадміністратор може підтверджувати доступ.", show_alert=True)
            return

        parts = callback.data.split("_")
        role = parts[1]  # admin / user / guest
        user_id = int(parts[2])

        is_admin_flag = (role == "admin")
        is_guest_flag = (role == "guest")

        try:
            user = await Users.objects().where(Users.telegram_id == user_id).first().run()
            if user:
                user.is_allowed = True
                user.is_admin = is_admin_flag
                user.is_guest = is_guest_flag
                await user.save().run()
            else:
                user = Users(
                    telegram_id=user_id,
                    is_allowed=True,
                    is_admin=is_admin_flag,
                    is_guest=is_guest_flag,
                    registration_date=datetime.now(timezone.utc),
                    last_activity_date=datetime.now(timezone.utc),
                )
                await user.save().run()

            role_labels = {"admin": "👑 Адмін", "user": "👤 Користувач", "guest": "👁 Гість"}
            role_label = role_labels.get(role, role)

            orig_text = callback.message.html_text or callback.message.text or ""
            await callback.message.edit_text(
                f"{orig_text}\n\n✅ <b>Доступ надано!</b> Роль: {role_label}",
                parse_mode="HTML"
            )

            try:
                await bot.send_message(
                    chat_id=user_id,
                    text=f"🎉 <b>Вам надано доступ!</b> Роль: {role_label}.\nТепер ви можете користуватися системою.",
                    parse_mode="HTML"
                )
            except Exception as e:
                logger.warning(f"Не вдалося сповістити користувача {user_id}: {e}")

            await callback.answer(f"Доступ надано: {role_label}")
        except Exception as e:
            logger.error(f"Помилка при збереженні доступу для {user_id}: {e}")
            await callback.answer("❌ Помилка збереження", show_alert=True)

    @dp.callback_query(F.data.startswith("reject_"))
    async def handle_reject_user_callback(callback: CallbackQuery):
        """Обробник відхилення запиту на доступ"""
        # Перевірка: тільки суперадмін може відхиляти доступ
        approver_id = SUPERADMIN_TELEGRAM_ID or (ADMINS_ID[0] if ADMINS_ID else None)
        if approver_id and callback.from_user.id != approver_id:
            await callback.answer("❌ Тільки суперадміністратор може відхиляти доступ.", show_alert=True)
            return

        user_id = int(callback.data.split("_")[1])
        try:
            user = await Users.objects().where(Users.telegram_id == user_id).first().run()
            if user:
                user.is_allowed = False
                await user.save().run()

            orig_text = callback.message.html_text or callback.message.text or ""
            await callback.message.edit_text(
                f"{orig_text}\n\n❌ <b>У доступі відмовлено.</b>",
                parse_mode="HTML"
            )

            try:
                await bot.send_message(
                    chat_id=user_id,
                    text="❌ Вашу заявку на доступ відхилено адміністратором."
                )
            except Exception as e:
                logger.warning(f"Не вдалося сповістити користувача {user_id}: {e}")

            await callback.answer("Відхилено")
        except Exception as e:
            logger.error(f"Помилка при відхиленні доступу {user_id}: {e}")
            await callback.answer("❌ Помилка", show_alert=True)

    @dp.message(F.text.regexp(r"^\d{6}$"))
    async def handle_login_code(message):
        """Handle 6-digit login code."""
        token = message.text
        telegram_id = message.from_user.id
        
        success = await confirm_login_token(token, telegram_id)
        if success:
            await message.answer(
                "✅ Вхід підтверджено! Поверніться в браузер — сторінка завантажиться автоматично."
            )
        else:
            await message.answer(
                "❌ Код не знайдено або він вже застарів. Спробуйте згенерувати новий код."
            )

    @dp.callback_query(F.data == "delete_msg")
    async def handle_delete_msg_callback(callback: CallbackQuery):
        """Видаляє повідомлення при натисканні на кнопку 'Видалити'"""
        try:
            await callback.message.delete()
        except Exception as e:
            logger.error(f"Помилка при видаленні повідомлення через кнопку: {e}")
        
        try:
            await callback.answer()
        except Exception:
            pass

    @dp.callback_query(F.data.startswith("np_remind:done:"))
    async def handle_np_remind_done(callback: CallbackQuery):
        """Обробник кнопки 'Готово' у нагадуванні по доставці НП"""
        reminder_id_str = callback.data.split(":", 2)[2]
        try:
            reminder_id = int(reminder_id_str)
            from .services.delivery_reminder_service import mark_reminder_done
            await mark_reminder_done(reminder_id)
        except Exception as e:
            logger.error(f"Помилка оновлення статусу нагадування {reminder_id_str}: {e}")

        try:
            await callback.message.delete()
        except Exception as e:
            logger.warning(f"Не вдалося видалити повідомлення нагадування: {e}")

        try:
            await callback.answer("✅ Нагадування закрито!")
        except Exception:
            pass

    @dp.callback_query(F.data.startswith("np_remind:delay:"))
    async def handle_np_remind_delay(callback: CallbackQuery):
        """Обробник кнопки 'Перенести' у нагадуванні по доставці НП (переносить на 15 хв)"""
        reminder_id_str = callback.data.split(":", 2)[2]
        try:
            reminder_id = int(reminder_id_str)
            from .services.delivery_reminder_service import delay_reminder
            await delay_reminder(reminder_id, delay_minutes=15)
        except Exception as e:
            logger.error(f"Помилка перенесення нагадування {reminder_id_str}: {e}")

        try:
            await callback.message.delete()
        except Exception as e:
            logger.warning(f"Не вдалося видалити повідомлення при перенесенні: {e}")

        try:
            await callback.answer("⏰ Нагадування перенесено на 15 хвилин", show_alert=False)
        except Exception:
            pass

    @dp.callback_query(F.data.startswith("mcp_confirm_"))
    async def handle_mcp_confirm(callback: CallbackQuery):
        nonce = callback.data[len("mcp_confirm_"):]
        telegram_id = callback.from_user.id

        user = await Users.objects().where(Users.telegram_id == telegram_id).first().run()
        if not user or not user.is_allowed:
            await callback.answer("❌ Доступ заборонено.", show_alert=True)
            return

        success = await confirm_mcp_linking(nonce, telegram_id)
        if success:
            await callback.message.edit_text(
                "✅ <b>Прив'язку успішно підтверджено!</b>\n\n"
                "Тепер ви можете повернутися до ChatGPT та продовжити роботу з MCP Gateway.",
                parse_mode="HTML"
            )
            await callback.answer("Прив'язку успішно підтверджено!")
        else:
            await callback.message.edit_text(
                "❌ <b>Помилка прив'язки:</b> час дії посилання минув або воно вже використане.",
                parse_mode="HTML"
            )
            await callback.answer("Посилання застаріло або недійсне.", show_alert=True)

    @dp.callback_query(F.data.startswith("mcp_cancel_"))
    async def handle_mcp_cancel(callback: CallbackQuery):
        nonce = callback.data[len("mcp_cancel_"):]
        await cancel_mcp_linking(nonce)
        await callback.message.edit_text(
            "❌ <b>Прив'язку до ChatGPT скасовано.</b>",
            parse_mode="HTML"
        )
        await callback.answer("Прив'язку скасовано.")

    @dp.callback_query(F.data.startswith("dchat:history:") | F.data.startswith("dchat:compact:"))
    async def handle_delivery_chat_history_toggle(callback: CallbackQuery):
        """Розгортає або згортає останні повідомлення переписки по доставці прямо в боті"""
        parts = callback.data.split(":", 3)
        if len(parts) < 4:
            await callback.answer("Некоректні дані", show_alert=True)
            return

        action = parts[1]
        delivery_id = int(parts[2])
        msg_uuid_str = parts[3]

        try:
            from .tables import Deliveries, DeliveryChatMessage
            from .delivery_chat import (
                build_delivery_chat_keyboard,
                build_history_digest_lines,
                format_delivery_card_text,
                _get_delivery_order_refs,
            )

            delivery = await Deliveries.objects().where(Deliveries.id == delivery_id).first().run()
            chat_msg = await DeliveryChatMessage.select().where(
                DeliveryChatMessage.id == UUID(msg_uuid_str)
            ).first().run()
            if not delivery or not chat_msg:
                await callback.answer("Заявку або повідомлення не знайдено", show_alert=True)
                return

            order_refs = await _get_delivery_order_refs(delivery_id)
            total_msgs = await DeliveryChatMessage.count().where(
                DeliveryChatMessage.delivery == delivery_id
            ).run()

            expand = action == "history"
            history_lines = await build_history_digest_lines(delivery_id, limit=8) if expand else None

            quoted_text = None
            if chat_msg.get("reply_to_message_id"):
                quoted = await DeliveryChatMessage.select(DeliveryChatMessage.message_text).where(
                    DeliveryChatMessage.id == chat_msg["reply_to_message_id"]
                ).first().run()
                if quoted:
                    quoted_text = quoted.get("message_text")

            new_text = format_delivery_card_text(
                delivery=delivery,
                author_name=chat_msg.get("author_name") or "Користувач",
                author_role=chat_msg.get("author_role") or "Користувач",
                message_text=chat_msg.get("message_text") or "",
                order_refs=order_refs,
                quoted_text=quoted_text,
                history_lines=history_lines,
            )
            new_kb = build_delivery_chat_keyboard(
                delivery_id=delivery_id,
                message_id=UUID(msg_uuid_str),
                history_count=int(total_msgs or 0),
                expanded=expand,
            )

            await callback.message.edit_text(
                new_text,
                parse_mode="HTML",
                reply_markup=new_kb,
            )
            await callback.answer()
        except Exception as e:
            logger.error(f"❌ Помилка перемикання історії чату доставки #{delivery_id}: {e}")
            await callback.answer("Не вдалося завантажити історію", show_alert=True)

    @dp.callback_query(F.data.startswith("dchat:reply:"))
    async def handle_delivery_chat_reply_btn(callback: CallbackQuery):
        """Активує 15-хвилинну сесію відповіді на конкретну доставку без ручного Reply"""
        parts = callback.data.split(":", 3)
        if len(parts) < 4:
            await callback.answer("Некоректні дані", show_alert=True)
            return

        delivery_id = int(parts[2])
        msg_uuid = UUID(parts[3])
        tg_id = callback.from_user.id

        try:
            from .tables import Deliveries, TelegramReplySession
            from .delivery_chat import REPLY_SESSION_TTL_MINUTES

            delivery = await Deliveries.objects().where(Deliveries.id == delivery_id).first().run()
            if not delivery:
                await callback.answer("Доставку не знайдено", show_alert=True)
                return

            now_utc = datetime.now(timezone.utc)
            expires = now_utc + timedelta(minutes=REPLY_SESSION_TTL_MINUTES)

            existing = await TelegramReplySession.objects().where(
                TelegramReplySession.telegram_id == tg_id
            ).first().run()
            if existing:
                await TelegramReplySession.update({
                    TelegramReplySession.delivery: delivery_id,
                    TelegramReplySession.reply_to_message_id: msg_uuid,
                    TelegramReplySession.expires_at: expires,
                    TelegramReplySession.updated_at: now_utc,
                }).where(TelegramReplySession.telegram_id == tg_id).run()
            else:
                await TelegramReplySession(
                    telegram_id=tg_id,
                    delivery=delivery_id,
                    reply_to_message_id=msg_uuid,
                    expires_at=expires,
                    updated_at=now_utc,
                ).save().run()

            cancel_kb = InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text="❌ Скасувати", callback_data="dchat:cancel_reply")
            ]])
            await callback.message.answer(
                f"✍️ <b>Напишіть відповідь для доставки #{delivery_id}</b>\n"
                f"👤 Клієнт: <b>{html.escape(str(delivery.client or ''))}</b>\n\n"
                f"Наступне ваше повідомлення у цей чат буде додане до історії заявки.",
                parse_mode="HTML",
                reply_markup=cancel_kb,
            )
            await callback.answer("Режим відповіді активовано")
        except Exception as e:
            logger.error(f"❌ Помилка активації відповіді на доставку #{delivery_id}: {e}")
            await callback.answer("Помилка активації відповіді", show_alert=True)

    @dp.callback_query(F.data == "dchat:cancel_reply")
    async def handle_delivery_chat_cancel_reply(callback: CallbackQuery):
        try:
            from .tables import TelegramReplySession
            await TelegramReplySession.delete().where(
                TelegramReplySession.telegram_id == callback.from_user.id
            ).run()
            await callback.message.edit_text("❌ Режим відповіді скасовано.")
            await callback.answer()
        except Exception as e:
            logger.warning(f"Помилка скасування відповіді: {e}")

    @dp.message(F.text & ~F.text.startswith("/") & ~F.text.regexp(r"^\d{6}$"))
    async def handle_delivery_chat_text_reply(message):
        """Приймає текстову відповідь у Telegram (через Reply або активну сесію) і записує в історію доставки"""
        try:
            from .delivery_chat import handle_incoming_telegram_reply
            from .tables import DeliveryTelegramLink

            reply_tg_msg_id = message.reply_to_message.message_id if message.reply_to_message else None
            result = await handle_incoming_telegram_reply(
                tg_chat_id=message.chat.id,
                sender_tg_id=message.from_user.id,
                text=message.text,
                reply_to_tg_message_id=reply_tg_msg_id,
            )
            if not result:
                return

            delivery_id, client_name = result
            confirm_msg = await message.reply(
                f"✅ Відповідь додано до доставки <b>#{delivery_id}</b> ({html.escape(client_name)})",
                parse_mode="HTML",
            )
            # Прив'язуємо також підтвердження бота, щоб на нього теж можна було робити Reply
            await DeliveryTelegramLink(
                delivery=delivery_id,
                chat_message=None,
                tg_chat_id=message.chat.id,
                tg_message_id=confirm_msg.message_id,
            ).save().run()
        except Exception as e:
            logger.error(f"❌ Помилка обробки відповіді в чаті доставки з Telegram: {e}")

    @dp.callback_query(F.data.startswith("confirm_delivery_db:"))
    async def handle_confirm_delivery_db(callback: CallbackQuery):
        """Підтверджує адресу, координати та контакт клієнта з бази в 1 клік для переведення із самовивозу."""
        try:
            delivery_id = int(callback.data.split(":", 1)[1])
        except (IndexError, ValueError):
            await callback.answer("Некоректний ID доставки", show_alert=True)
            return

        tg_id = callback.from_user.id
        user = await Users.objects().where(Users.telegram_id == tg_id).first().run()
        if not user or not user.is_allowed or getattr(user, "is_guest", False):
            await callback.answer("❌ Доступ заборонено.", show_alert=True)
            return

        try:
            from .tables import Deliveries, ClientAddress
            from .delivery_notifications import (
                compose_client_address_text,
                strip_pickup_comment_prefix,
                resolve_restored_delivery_status,
                notify_delivery_details_filled,
                find_client_address_by_name,
            )
            from .delivery_chat import record_delivery_system_event
            from .websocket_manager import manager as ws_manager

            delivery = await Deliveries.objects().where(Deliveries.id == delivery_id).first().run()
            if not delivery:
                await callback.answer("Заявку не знайдено", show_alert=True)
                return

            addr_lower = (delivery.address or "").lower()
            status_lower = (delivery.status or "").lower()
            if (
                delivery.status != "Потрібні дані доставки"
                and "самовив" not in addr_lower
                and "самовив" not in status_lower
            ):
                await callback.answer("Ця заявка вже переведена на доставку.", show_alert=True)
                try:
                    await callback.message.edit_reply_markup(reply_markup=None)
                except Exception:
                    pass
                return

            client_address = await find_client_address_by_name(delivery.client)

            db_address = compose_client_address_text(client_address)
            try:
                lat = float((client_address or {}).get("latitude") or 0)
                lng = float((client_address or {}).get("longitude") or 0)
            except (TypeError, ValueError):
                lat, lng = 0.0, 0.0

            contact = (delivery.contact or "").strip() or str(
                (client_address or {}).get("representative") or ""
            ).strip()
            phone = (delivery.phone or "").strip() or str(
                (client_address or {}).get("phone1") or ""
            ).strip()

            if not db_address or lat == 0.0 or lng == 0.0 or not contact or not phone:
                await callback.answer(
                    "⚠️ У базі не вистачає адреси, координат або контакту. Відкрийте Mini App.",
                    show_alert=True,
                )
                return

            target_status = resolve_restored_delivery_status(delivery.previous_status)
            delivery.address = db_address
            delivery.latitude = lat
            delivery.longitude = lng
            delivery.contact = contact
            delivery.phone = phone
            delivery.comment = strip_pickup_comment_prefix(delivery.comment)
            delivery.status = target_status
            delivery.previous_status = None
            await delivery.save().run()

            actor_name = (
                (user.full_name_for_orders or "").strip()
                or f"{user.first_name or ''} {user.last_name or ''}".strip()
                or "Менеджер"
            )

            try:
                await record_delivery_system_event(
                    delivery_id=delivery.id,
                    event_type="status_changed",
                    message_text=(
                        f"Підтверджено дані доставки з бази (1 клік): {db_address}, "
                        f"{contact} ({phone}). Статус: «{target_status}»"
                    ),
                    actor_telegram_id=tg_id,
                    actor_name=actor_name,
                )
            except Exception as ev_err:
                logger.warning(f"Помилка запису системної події confirm_delivery_db: {ev_err}")

            try:
                await notify_delivery_details_filled(delivery=delivery, actor_name=actor_name)
            except Exception as notif_err:
                logger.warning(f"Помилка сповіщення логістів у confirm_delivery_db: {notif_err}")

            await ws_manager.broadcast({
                "type": "DELIVERY_UPDATED",
                "payload": {"id": delivery.id, "status": target_status},
            })

            confirmed_text = (
                f"✅ <b>Дані доставки №{delivery.id} підтверджено!</b>\n\n"
                f"👤 Клієнт: <b>{html.escape(delivery.client or '')}</b>\n"
                f"📍 Адреса: <b>{html.escape(db_address)}</b>\n"
                f"📞 Отримувач: <b>{html.escape(contact)} ({html.escape(phone)})</b>\n"
                f"🔄 Статус: <b>{html.escape(target_status)}</b>"
            )
            try:
                await callback.message.edit_text(confirmed_text, parse_mode="HTML")
            except Exception:
                pass

            await callback.answer("✅ Дані доставки підтверджено!")
        except Exception as e:
            logger.error(f"❌ Помилка в handle_confirm_delivery_db для #{delivery_id}: {e}")
            await callback.answer("❌ Помилка підтвердження", show_alert=True)

    @dp.callback_query(F.data.startswith("notif_optout:"))
    async def handle_notification_opt_out(callback: CallbackQuery):
        """Показує меню вибору терміну вимкнення сповіщень."""
        from .services.notification_preferences import (
            NOTIFICATION_TYPES,
            get_notification_type_label,
            build_mute_duration_keyboard,
        )

        notif_type = callback.data.split(":", 1)[1].strip()
        if notif_type not in NOTIFICATION_TYPES:
            await callback.answer("❌ Невідомий тип сповіщень", show_alert=True)
            return

        label = get_notification_type_label(notif_type)
        try:
            await callback.message.edit_reply_markup(
                reply_markup=build_mute_duration_keyboard(notif_type)
            )
            await callback.answer(f"На скільки вимкнути «{label}»?")
        except Exception as e:
            logger.error(f"❌ Помилка показу меню паузи {notif_type}: {e}")
            await callback.answer("❌ Помилка", show_alert=True)

    @dp.callback_query(F.data.startswith("notif_mute:"))
    async def handle_notification_mute_duration(callback: CallbackQuery):
        """Застосовує обраний термін паузи сповіщень або скасовує дію."""
        import pytz
        from .services.notification_preferences import (
            NOTIFICATION_TYPES,
            MUTE_DURATIONS,
            get_notification_type_label,
            set_user_notification_preference,
            build_opt_out_keyboard,
        )

        parts = callback.data.split(":", 2)
        if len(parts) != 3:
            await callback.answer("❌ Невірний формат команди", show_alert=True)
            return

        notif_type = parts[1].strip()
        duration_key = parts[2].strip()

        if notif_type not in NOTIFICATION_TYPES:
            await callback.answer("❌ Невідомий тип сповіщень", show_alert=True)
            return

        if duration_key == "cancel":
            try:
                await callback.message.edit_reply_markup(
                    reply_markup=build_opt_out_keyboard(notif_type)
                )
            except Exception:
                pass
            await callback.answer("Скасовано")
            return

        duration_meta = MUTE_DURATIONS.get(duration_key)
        if not duration_meta:
            await callback.answer("❌ Невідомий період", show_alert=True)
            return

        tg_id = callback.from_user.id
        label = get_notification_type_label(notif_type)
        delta = duration_meta["delta"]
        muted_until = (datetime.now(timezone.utc) + delta) if delta else None

        try:
            await set_user_notification_preference(
                tg_id,
                notif_type,
                is_enabled=False,
                muted_until=muted_until,
            )
            opt_in_kb = InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="🔔 Увімкнути назад",
                        callback_data=f"notif_optin:{notif_type}",
                    )
                ]
            ])
            try:
                await callback.message.edit_reply_markup(reply_markup=opt_in_kb)
            except Exception:
                pass

            if muted_until:
                kiev_tz = pytz.timezone("Europe/Kyiv")
                until_str = muted_until.astimezone(kiev_tz).strftime("%d.%m.%Y %H:%M")
                alert_text = f"🔕 «{label}» на паузі до {until_str}. Увімкнути раніше можна тут або на головній сторінці."
            else:
                alert_text = f"🔕 «{label}» вимкнено назавжди. Увімкнути можна тут або на головній сторінці."

            await callback.answer(alert_text, show_alert=True)
        except Exception as e:
            logger.error(f"❌ Помилка паузи сповіщення {notif_type} для {tg_id}: {e}")
            await callback.answer("❌ Помилка збереження налаштувань", show_alert=True)

    @dp.callback_query(F.data.startswith("notif_optin:"))
    async def handle_notification_opt_in(callback: CallbackQuery):
        """Знову вмикає обраний тип сповіщень персонально для користувача."""
        from .services.notification_preferences import (
            NOTIFICATION_TYPES,
            get_notification_type_label,
            set_user_notification_preference,
            build_opt_out_keyboard,
        )

        notif_type = callback.data.split(":", 1)[1].strip()
        if notif_type not in NOTIFICATION_TYPES:
            await callback.answer("❌ Невідомий тип сповіщень", show_alert=True)
            return

        tg_id = callback.from_user.id
        label = get_notification_type_label(notif_type)
        try:
            await set_user_notification_preference(
                tg_id,
                notif_type,
                is_enabled=True,
                muted_until=None,
            )
            try:
                await callback.message.edit_reply_markup(reply_markup=build_opt_out_keyboard(notif_type))
            except Exception:
                pass
            await callback.answer(f"🔔 Сповіщення «{label}» знову увімкнено!")
        except Exception as e:
            logger.error(f"❌ Помилка увімкнення сповіщення {notif_type} для {tg_id}: {e}")
            await callback.answer("❌ Помилка збереження налаштувань", show_alert=True)

    @dp.callback_query(F.data.startswith("acc_done:"))
    async def handle_accountant_client_done(callback: CallbackQuery):
        """
        Обробляє натискання кнопки '✅ Готово' бухгалтером у Telegram-картці клієнта:
        1. Оновлює статус у AccountantSheet (окремо по клієнту, і завершує всю відомість, коли готові всі).
        2. Прибирає кнопку та змінює повідомлення на '✅ Готово'.
        3. Сповіщає логістів, адмінів і менеджера клієнта.
        4. Пише системну подію у чат доставки.
        """
        import json as _json
        from datetime import datetime, timezone
        from zoneinfo import ZoneInfo
        from .tables import AccountantSheet
        from .services.accountant_service import (
            group_orders_by_client,
            notify_client_invoice_ready,
        )
        from .delivery_chat import record_delivery_system_event

        parts = callback.data.split(":", 2)
        if len(parts) != 3:
            await callback.answer("❌ Некоректні дані кнопки", show_alert=True)
            return

        _, sheet_token, c_idx_str = parts
        try:
            c_idx = int(c_idx_str)
        except ValueError:
            await callback.answer("❌ Некоректний індекс клієнта", show_alert=True)
            return

        try:
            sheet = await AccountantSheet.objects().where(AccountantSheet.token == sheet_token).first().run()
            if not sheet:
                await callback.answer("⚠️ Відомість не знайдено", show_alert=True)
                return

            def _to_list(val):
                if isinstance(val, list):
                    return val
                if isinstance(val, str):
                    try:
                        parsed = _json.loads(val)
                        return parsed if isinstance(parsed, list) else []
                    except Exception:
                        return []
                return []

            orders = _to_list(sheet.orders_snapshot)
            checked_keys = _to_list(sheet.checked_keys)
            delivery_ids = _to_list(sheet.delivery_ids)
            client_groups = group_orders_by_client(orders)

            if c_idx < 0 or c_idx >= len(client_groups):
                await callback.answer("⚠️ Клієнта не знайдено у відомості", show_alert=True)
                return

            grp = client_groups[c_idx]
            marker = f"__client_done__:{c_idx}"
            already_done = marker in checked_keys

            kiev_now = datetime.now(ZoneInfo("Europe/Kyiv")).strftime("%d.%m о %H:%M")

            # Оновлюємо повідомлення бухгалтера: прибираємо кнопку та додаємо відмітку "✅ Готово"
            try:
                old_html = callback.message.html_text or callback.message.text or ""
                if "✅ <b>Готово" not in old_html:
                    new_text = f"{old_html}\n\n✅ <b>Готово!</b> (виписано {kiev_now})"
                    await callback.message.edit_text(
                        text=new_text,
                        parse_mode="HTML",
                        reply_markup=None,
                    )
                else:
                    await callback.message.edit_reply_markup(reply_markup=None)
            except Exception as edit_err:
                logger.warning(f"Could not edit accountant card message: {edit_err}")

            if already_done:
                await callback.answer("ℹ️ Вже позначено як готово")
                return

            checked_keys.append(marker)
            sheet.checked_keys = checked_keys
            now_utc = datetime.now(timezone.utc)
            sheet.updated_at = now_utc

            all_clients_done = all(
                f"__client_done__:{i}" in checked_keys for i in range(len(client_groups))
            )
            if all_clients_done:
                sheet.status = "completed"
                sheet.completed_at = now_utc
            elif sheet.status == "sent":
                sheet.status = "in_progress"

            await sheet.save().run()

            sent_count = await notify_client_invoice_ready(
                client_name=grp["client"],
                order_refs=grp["order_refs"],
                accountant_name=sheet.accountant_name or callback.from_user.full_name or "Бухгалтер",
                delivery_ids=delivery_ids,
                manager_name=grp["manager"],
                ttn=sheet.ttn or "",
            )

            for d_id in delivery_ids:
                try:
                    refs_txt = ", ".join(f"#{r}" for r in grp["order_refs"]) if grp["order_refs"] else ""
                    event_msg = f"Бухгалтер ({sheet.accountant_name or 'Бухгалтерія'}) виписав накладну: {grp['client']}"
                    if refs_txt:
                        event_msg += f" ({refs_txt})"
                    await record_delivery_system_event(
                        delivery_id=int(d_id),
                        event_type="accountant_completed",
                        message_text=event_msg,
                        actor_name=sheet.accountant_name or "Бухгалтер",
                    )
                except Exception as ev_err:
                    logger.warning(f"Failed to record accountant_completed event for delivery {d_id}: {ev_err}")

            await callback.answer(f"✅ Готово! Сповіщено: {sent_count} ос.")
        except Exception as e:
            logger.error(f"❌ Помилка обробки acc_done для {sheet_token}:{c_idx}: {e}")
            await callback.answer("❌ Помилка при збереженні статусу", show_alert=True)



