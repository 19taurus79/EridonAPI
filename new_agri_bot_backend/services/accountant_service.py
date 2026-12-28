import asyncio
import email
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
import html
import logging
import smtplib
from urllib.parse import quote

from aiogram.types import BufferedInputFile, InlineKeyboardMarkup, InlineKeyboardButton
from ..config import (
    bot,
    SMTP_HOST,
    SMTP_PORT,
    SMTP_USER,
    SMTP_PASSWORD,
    SMTP_FROM,
    SMTP_USE_TLS,
    SMTP_USE_SSL,
    LOGISTICS_TELEGRAM_IDS,
    ADMINS_ID,
    SEND_NOTIFICATIONS,
)

logger = logging.getLogger("agri_bot")


def _normalize_orders_data(delivery_data: dict, orders: list = None, items: list = None) -> list:
    """
    Нормалізує вхідні дані замовлень/товарів у структуру:
    [
        {
            "order_ref": "ТЕ-00062984",
            "client": "Назва клієнта",
            "manager": "Менеджер",
            "address": "Адреса",
            "comment": "Примітка конкретної заявки",
            "items": [ ... ]
        }, ...
    ]
    Працює як з новою структурою (orders), так і з плоским списком товарів (items).
    """
    source_list = orders if orders is not None else (items or [])
    if not source_list:
        return []

    # Перевіряємо перший елемент: чи це вже згруповане замовлення (має ключ 'items')
    first = source_list[0]
    first_dict = first if isinstance(first, dict) else (first.dict() if hasattr(first, "dict") else {})

    if "items" in first_dict and isinstance(first_dict["items"], list):
        normalized = []
        for o in source_list:
            o_dict = o if isinstance(o, dict) else (o.dict() if hasattr(o, "dict") else {})
            items_list = []
            for it in o_dict.get("items", []):
                it_dict = it if isinstance(it, dict) else (it.dict() if hasattr(it, "dict") else {})
                items_list.append(it_dict)
            normalized.append({
                "order_ref": str(o_dict.get("order_ref") or "—").strip(),
                "client": str(o_dict.get("client") or delivery_data.get("client") or "Не вказано").strip(),
                "manager": str(o_dict.get("manager") or delivery_data.get("manager") or "").strip(),
                "address": str(o_dict.get("address") or delivery_data.get("address") or "").strip(),
                "comment": str(o_dict.get("comment") or "").strip(),
                "items": items_list
            })
        return normalized

    # Якщо передано плоский список позицій (fallback)
    grouped = {}
    for it in source_list:
        it_dict = it if isinstance(it, dict) else (it.dict() if hasattr(it, "dict") else {})
        o_ref = str(it_dict.get("order_ref") or it_dict.get("orderRef") or it_dict.get("order") or "—").strip()
        client = str(it_dict.get("client") or delivery_data.get("client") or "Не вказано").strip()
        manager = str(it_dict.get("manager") or delivery_data.get("manager") or "").strip()
        address = str(it_dict.get("address") or delivery_data.get("address") or "").strip()
        item_comment = str(it_dict.get("comment") or "").strip()

        key = (client, o_ref)
        if key not in grouped:
            grouped[key] = {
                "order_ref": o_ref,
                "client": client,
                "manager": manager,
                "address": address,
                "comment": item_comment,
                "items": []
            }
        elif not grouped[key]["comment"] and item_comment:
            grouped[key]["comment"] = item_comment

        grouped[key]["items"].append(it_dict)
    return list(grouped.values())


def format_delivery_subject(delivery_data: dict, orders: list = None) -> str:
    """Формує тему листа для бухгалтера з урахуванням клієнтів та доповнень"""
    orders_data = _normalize_orders_data(delivery_data, orders)
    
    unique_clients = []
    unique_order_refs = []
    managers = []
    
    for o in orders_data:
        c = o.get("client")
        if c and c != "Не вказано" and c not in unique_clients:
            unique_clients.append(c)
        ref = o.get("order_ref")
        if ref and ref != "—" and ref not in unique_order_refs:
            unique_order_refs.append(ref)
        mgr = o.get("manager")
        if mgr and mgr not in managers:
            managers.append(mgr)

    if not unique_clients and delivery_data.get("client"):
        unique_clients = [delivery_data.get("client")]

    ttn = str(delivery_data.get("ttn") or "").strip()
    is_np = bool(ttn and ttn != "Не вказано")
    date = str(delivery_data.get("delivery_date") or delivery_data.get("date") or "")

    client_part = ", ".join(unique_clients[:2])
    if len(unique_clients) > 2:
        client_part += f" (+{len(unique_clients) - 2})"

    order_part = ""
    if unique_order_refs:
        order_part = f" [Доп: {', '.join(unique_order_refs[:2])}{'...' if len(unique_order_refs) > 2 else ''}]"

    mgr_str = ", ".join(managers) if managers else str(delivery_data.get("manager") or "")
    mgr_part = f" | Менеджер: {mgr_str}" if mgr_str else ""

    if is_np:
        return f"[Нова Пошта] Відомість: {client_part}{order_part} | ТТН {ttn}{mgr_part}"
    return f"[Доставка] Відомість: {client_part}{order_part} | Дата: {date}{mgr_part}"


def generate_printable_html(
    delivery_data: dict,
    orders: list = None,
    custom_comment: str = None,
    items: list = None,
    sheet_url: str = None,
) -> str:
    """
    Генерує повністю автономний інтерактивний HTML-документ відомості відвантаження
    (без зовнішніх ресурсів та без інтернету):
    - чекбокси на кожній позиції та кожній складській партії з підсвіткою рядків;
    - копіювання партії, доповнення, клієнта, ТТН, товару та кількості у 1 клік;
    - прогрес-бар, фільтр 'Тільки неопрацьовані', кнопка 'Відмітити всі', друк;
    - збереження стану в localStorage.
    У тілі листа без підтримки JS коректно відображається як чиста таблиця.
    """
    orders_data = _normalize_orders_data(delivery_data, orders, items)

    raw_ttn = str(delivery_data.get("ttn") or "").strip()
    has_ttn = bool(raw_ttn and raw_ttn != "Не вказано")
    ttn = html.escape(raw_ttn if has_ttn else "Не вказано")
    title_suffix = f" (ТТН {ttn})" if has_ttn else ""
    date = html.escape(str(delivery_data.get("delivery_date") or delivery_data.get("date") or ""))
    additional_note = html.escape(str(custom_comment or ""))
    delivery_id_raw = str(delivery_data.get("id") or "delivery")
    storage_id = html.escape(f"vidomist_{raw_ttn if has_ttn else delivery_id_raw}_{len(orders_data)}")

    unique_clients = []
    unique_managers = []
    for o in orders_data:
        c = o.get("client")
        if c and c != "Не вказано" and c not in unique_clients:
            unique_clients.append(c)
        m = o.get("manager")
        if m and m not in unique_managers:
            unique_managers.append(m)

    if not unique_clients and delivery_data.get("client"):
        unique_clients = [delivery_data.get("client")]
    if not unique_managers and delivery_data.get("manager"):
        unique_managers = [delivery_data.get("manager")]

    clients_header_str = ", ".join([html.escape(c) for c in unique_clients]) if unique_clients else "Не вказано"
    managers_header_str = ", ".join([html.escape(m) for m in unique_managers]) if unique_managers else "Не вказано"

    orders_count = len(orders_data)
    total_items_count = 0
    total_qty = 0.0
    total_weight = 0.0
    sections_html = []

    for o_idx, order in enumerate(orders_data):
        order_ref_raw = str(order.get("order_ref") or "—")
        order_client_raw = str(order.get("client") or "Не вказано")
        order_ref = html.escape(order_ref_raw)
        order_client = html.escape(order_client_raw)
        order_manager = html.escape(str(order.get("manager") or ""))
        order_address = html.escape(str(order.get("address") or ""))
        order_comment = html.escape(str(order.get("comment") or ""))

        order_items = order.get("items") or []
        order_rows = []

        for item_idx, it in enumerate(order_items, 1):
            total_items_count += 1
            item_key = html.escape(f"o{o_idx}_i{item_idx}")
            prod_raw = str(it.get("nomenclature") or it.get("product") or "")
            prod = html.escape(prod_raw)
            qty = float(it.get("quantity") or 0)
            weight = float(it.get("weight") or 0)
            total_qty += qty
            total_weight += weight
            qty_str = f"{qty:g}"
            weight_html = f'<div class="item-sub">Вага: {weight:g} кг</div>' if weight > 0 else ""

            parties = it.get("parties") or []
            parties_html_list = []
            if isinstance(parties, list):
                for p_idx, p in enumerate(parties):
                    if isinstance(p, dict):
                        p_name_raw = str(p.get("party") or "")
                        p_name = html.escape(p_name_raw)
                        p_q = p.get("party_quantity")
                        if p_q is None or p_q == "":
                            p_q = p.get("moved_q") or 0
                        p_wh = html.escape(str(p.get("warehouse") or "").strip())
                        p_key = html.escape(f"{item_key}_p{p_idx}")
                        wh_markup = f'<span class="party-wh">· {p_wh}</span>' if p_wh else ""
                        parties_html_list.append(
                            f'<div class="party-row" data-party-row="{p_key}">'
                            f'<input type="checkbox" class="party-cb" data-parent="{item_key}" data-key="{p_key}" aria-label="Відмітити партію {p_name}">'
                            f'<button type="button" class="copy-chip party-code" data-copy="{p_name}" title="Натисніть, щоб скопіювати партію">{p_name}</button>'
                            f'<span class="party-qty">— {p_q} шт</span>{wh_markup}'
                            f'</div>'
                        )
                    elif isinstance(p, str):
                        p_esc = html.escape(p)
                        parties_html_list.append(
                            f'<div class="party-row"><button type="button" class="copy-chip party-code" data-copy="{p_esc}">{p_esc}</button></div>'
                        )
            parties_cell = "".join(parties_html_list) if parties_html_list else '<span class="no-party">⚠ Партія не призначена</span>'

            order_rows.append(f"""
                <tr class="item-row" data-item-key="{item_key}" data-order-group="g{o_idx}">
                    <td class="cb-cell">
                        <input type="checkbox" class="item-cb" data-key="{item_key}" aria-label="Відмітити позицію">
                    </td>
                    <td>
                        <button type="button" class="copy-plain prod-name" data-copy="{prod}" title="Копіювати назву товару">{prod}</button>
                        {weight_html}
                    </td>
                    <td class="qty-cell">
                        <button type="button" class="copy-plain qty-val" data-copy="{qty_str}" title="Копіювати кількість">{qty_str} шт</button>
                    </td>
                    <td>{parties_cell}</td>
                </tr>
            """)

        items_tbody = "\n".join(order_rows) if order_rows else """<tr><td colspan="4" style="text-align:center;color:#94a3b8;padding:12px;">(позиції відсутні)</td></tr>"""

        meta_parts = []
        if order_manager:
            meta_parts.append(f'<span><strong>Менеджер:</strong> {order_manager}</span>')
        if order_address:
            meta_parts.append(f'<span><strong>Адреса:</strong> {order_address}</span>')
        meta_html = " &nbsp;·&nbsp; ".join(meta_parts)
        note_html = f'<div class="order-note"><strong>Примітка заявки:</strong> {order_comment}</div>' if order_comment else ""

        sections_html.append(f"""
            <tr class="order-header-row" data-order-header="g{o_idx}">
                <td colspan="4">
                    <div class="order-header">
                        <div>
                            <button type="button" class="copy-plain client-name" data-copy="{order_client}" title="Копіювати клієнта">{order_client}</button>
                            {f'<div class="order-meta">{meta_html}</div>' if meta_html else ''}
                            {note_html}
                        </div>
                        <button type="button" class="copy-chip order-badge" data-copy="{order_ref}" title="Копіювати номер доповнення">#{order_ref}</button>
                    </div>
                </td>
            </tr>
            {items_tbody}
        """)

    table_body = "\n".join(sections_html)
    ttn_info_html = (
        f'<div class="info-row"><strong>Номер ТТН:</strong> <button type="button" class="copy-chip ttn-badge" data-copy="{ttn}" title="Копіювати ТТН">{ttn}</button></div>'
        if has_ttn
        else '<div class="info-row"><strong>Тип:</strong> Доставка / Відвантаження</div>'
    )
    comment_box_html = (
        f'<div class="comment-box"><strong>Коментар від логіста:</strong> {additional_note}</div>'
        if additional_note
        else ""
    )

    html_content = f"""<!DOCTYPE html>
<html lang="uk">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Відомість на відвантаження{title_suffix}</title>
    <style>
        * {{ box-sizing: border-box; }}
        body {{
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Arial, sans-serif;
            margin: 0;
            padding: 18px;
            color: #0f172a;
            background: #f1f5f9;
            font-size: 13px;
            line-height: 1.45;
        }}
        .wrap {{
            max-width: 1080px;
            margin: 0 auto;
        }}
        .topbar {{
            position: sticky;
            top: 0;
            z-index: 20;
            background: #ffffff;
            border: 1px solid #cbd5e1;
            border-radius: 10px;
            padding: 14px 16px;
            margin-bottom: 14px;
            box-shadow: 0 3px 12px rgba(15, 23, 42, 0.06);
        }}
        .topbar-row {{
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            justify-content: space-between;
            gap: 10px;
        }}
        h2 {{
            margin: 0;
            font-size: 19px;
            color: #0f172a;
        }}
        .meta {{
            font-size: 12px;
            color: #64748b;
            margin-top: 2px;
        }}
        .controls {{
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
        }}
        .btn {{
            border: 1px solid #cbd5e1;
            background: #ffffff;
            color: #1e293b;
            border-radius: 7px;
            padding: 7px 11px;
            font-size: 12px;
            font-weight: 600;
            cursor: pointer;
        }}
        .btn:hover {{ background: #f8fafc; border-color: #94a3b8; }}
        .btn.active {{ background: #eff6ff; border-color: #3b82f6; color: #1d4ed8; }}
        .progress-wrap {{
            display: flex;
            align-items: center;
            gap: 10px;
            margin-top: 10px;
        }}
        .progress-track {{
            flex: 1;
            height: 8px;
            border-radius: 999px;
            background: #e2e8f0;
            overflow: hidden;
        }}
        .progress-fill {{
            height: 100%;
            width: 0%;
            background: #10b981;
            transition: width 0.2s ease;
        }}
        .progress-text {{
            font-size: 12px;
            font-weight: 700;
            color: #334155;
            white-space: nowrap;
        }}
        .info-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
            gap: 8px 14px;
            background: #ffffff;
            padding: 12px 14px;
            border-radius: 10px;
            border: 1px solid #cbd5e1;
            margin-bottom: 12px;
            font-size: 13px;
        }}
        .comment-box {{
            background: #eff6ff;
            border: 1px solid #93c5fd;
            color: #1e3a8a;
            border-radius: 8px;
            padding: 10px 14px;
            margin-bottom: 12px;
        }}
        .table-card {{
            background: #ffffff;
            border: 1px solid #cbd5e1;
            border-radius: 10px;
            overflow: hidden;
        }}
        table {{
            width: 100%;
            border-collapse: collapse;
            font-size: 13px;
        }}
        th {{
            background: #0f172a;
            color: #ffffff;
            text-align: left;
            padding: 9px 12px;
            font-size: 12px;
            font-weight: 600;
        }}
        td {{
            border-bottom: 1px solid #e2e8f0;
            padding: 10px 12px;
            vertical-align: top;
        }}
        .order-header-row td {{
            background: #f8fafc;
            border-top: 2px solid #94a3b8;
            padding: 10px 12px;
        }}
        .order-header {{
            display: flex;
            flex-wrap: wrap;
            align-items: flex-start;
            justify-content: space-between;
            gap: 8px;
        }}
        .client-name {{
            font-size: 15px;
            font-weight: 700;
            color: #0f172a;
        }}
        .order-meta {{
            font-size: 12px;
            color: #475569;
            margin-top: 3px;
        }}
        .order-note {{
            margin-top: 5px;
            display: inline-block;
            background: #fef3c7;
            border: 1px solid #fcd34d;
            color: #92400e;
            border-radius: 5px;
            padding: 3px 8px;
            font-size: 12px;
        }}
        .cb-cell {{ width: 42px; text-align: center; }}
        .item-cb {{ width: 18px; height: 18px; accent-color: #10b981; cursor: pointer; }}
        .party-cb {{ width: 15px; height: 15px; accent-color: #059669; cursor: pointer; }}
        .item-row.checked {{
            background: #ecfdf5;
            box-shadow: inset 4px 0 0 #10b981;
        }}
        .item-row.checked .prod-name {{ color: #065f46; }}
        .item-row.hidden-row {{ display: none; }}
        .order-header-row.hidden-row {{ display: none; }}
        .prod-name {{ font-weight: 600; color: #0f172a; text-align: left; }}
        .item-sub {{ font-size: 11px; color: #64748b; margin-top: 3px; }}
        .qty-cell {{ width: 100px; white-space: nowrap; font-weight: 700; }}
        .party-row {{
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 7px;
            padding: 5px 8px;
            border: 1px solid #cbd5e1;
            border-radius: 7px;
            background: #f8fafc;
            margin-bottom: 5px;
        }}
        .party-row:last-child {{ margin-bottom: 0; }}
        .party-row.checked {{
            background: #d1fae5;
            border-color: #6ee7b7;
        }}
        .party-qty {{ font-weight: 700; color: #334155; }}
        .party-wh {{ font-size: 12px; color: #475569; }}
        .no-party {{
            display: inline-block;
            background: #fef3c7;
            border: 1px solid #fcd34d;
            color: #92400e;
            border-radius: 5px;
            padding: 3px 8px;
            font-size: 12px;
            font-weight: 600;
        }}
        .copy-plain {{
            background: transparent;
            border: 1px solid transparent;
            border-radius: 5px;
            padding: 2px 5px;
            margin: -2px -5px;
            font: inherit;
            color: inherit;
            cursor: pointer;
            text-align: left;
        }}
        .copy-plain:hover {{ background: #e0f2fe; border-color: #7dd3fc; color: #0369a1; }}
        .copy-chip {{
            font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
            font-size: 12px;
            font-weight: 700;
            border-radius: 5px;
            padding: 2px 8px;
            border: 1px solid #cbd5e1;
            background: #ffffff;
            color: #0f172a;
            cursor: pointer;
        }}
        .copy-chip:hover {{ background: #e0f2fe; border-color: #38bdf8; color: #0369a1; }}
        .ttn-badge {{ background: #e0f2fe; border-color: #7dd3fc; color: #0369a1; }}
        .order-badge {{ background: #e2e8f0; }}
        .copied {{ background: #dcfce7 !important; border-color: #86efac !important; color: #15803d !important; }}
        .toast {{
            position: fixed;
            bottom: 18px;
            right: 18px;
            background: #0f172a;
            color: #ffffff;
            padding: 9px 14px;
            border-radius: 8px;
            font-size: 13px;
            font-weight: 600;
            opacity: 0;
            pointer-events: none;
            transition: opacity 0.2s ease;
            z-index: 100;
        }}
        .toast.show {{ opacity: 1; }}
        @media print {{
            body {{ background: #fff; padding: 0; font-size: 12px; }}
            .topbar {{ position: static; box-shadow: none; border: none; border-bottom: 2px solid #0f172a; border-radius: 0; padding: 0 0 10px 0; }}
            .controls, .progress-wrap, .cb-cell, .party-cb, .toast {{ display: none !important; }}
            .item-row.hidden-row, .order-header-row.hidden-row {{ display: table-row !important; }}
            .table-card {{ border: 1px solid #475569; }}
            th {{ background: #333 !important; color: #fff !important; -webkit-print-color-adjust: exact; }}
            .item-row.checked {{ background: #f1f5f9 !important; box-shadow: none; }}
        }}
    </style>
</head>
<body>
<div class="wrap">
    <div class="topbar">
        <div class="topbar-row">
            <div>
                <h2>Відомість на відвантаження{title_suffix}</h2>
                <div class="meta">Дата: {date} &nbsp;·&nbsp; Автономний режим (клік по партії / коду — копіює в буфер)</div>
            </div>
            <div class="controls">
                <button type="button" class="btn" id="btnFilter">Тільки неопрацьовані</button>
                <button type="button" class="btn" id="btnMarkAll">Відмітити всі</button>
                <button type="button" class="btn" id="btnPrint">Друк</button>
            </div>
        </div>
        <div class="progress-wrap">
            <div class="progress-track"><div class="progress-fill" id="progressFill"></div></div>
            <div class="progress-text" id="progressText">Опрацьовано: 0 з {total_items_count}</div>
        </div>
    </div>

    <div class="info-grid">
        <div class="info-row"><strong>{"Клієнт" if len(unique_clients) <= 1 else "Клієнти"}:</strong> {clients_header_str}</div>
        {ttn_info_html}
        <div class="info-row"><strong>Менеджер:</strong> {managers_header_str}</div>
        <div class="info-row"><strong>Заявок / позицій:</strong> {orders_count} / {total_items_count}</div>
        <div class="info-row"><strong>Загальна к-сть:</strong> {total_qty:g} шт</div>
        <div class="info-row"><strong>Загальна вага:</strong> {total_weight:g} кг</div>
    </div>

    {comment_box_html}

    <div class="table-card">
        <table>
            <thead>
                <tr>
                    <th class="cb-cell">✓</th>
                    <th>Товар / Номенклатура</th>
                    <th style="width:100px;">К-сть</th>
                    <th>Складські партії (клік — копіювати партію)</th>
                </tr>
            </thead>
            <tbody>
                {table_body}
            </tbody>
        </table>
    </div>
    <div style="margin-top:14px;padding:12px 14px;background:#ecfdf5;border:1px solid #6ee7b7;border-radius:8px;color:#065f46;font-size:13px;text-align:center;">
        <strong>Після виписки документів, будь ласка, натисніть кнопку «✅ Готово» у Telegram-боті</strong> — логісти та менеджер одразу отримають сповіщення.
    </div>
</div>
<div class="toast" id="toast"></div>
<script>
(function() {{
    var STORAGE_KEY = "{storage_id}";
    var filterOnlyUnchecked = false;
    var toastTimer = null;
    var checked = {{}};

    try {{
        var saved = localStorage.getItem(STORAGE_KEY);
        if (saved) checked = JSON.parse(saved) || {{}};
    }} catch (e) {{}}

    function saveState() {{
        try {{ localStorage.setItem(STORAGE_KEY, JSON.stringify(checked)); }} catch (e) {{}}
    }}

    function showToast(msg) {{
        var el = document.getElementById("toast");
        if (!el) return;
        el.textContent = msg;
        el.classList.add("show");
        if (toastTimer) clearTimeout(toastTimer);
        toastTimer = setTimeout(function() {{ el.classList.remove("show"); }}, 1600);
    }}

    function copyText(text, btn) {{
        function done() {{
            if (btn) {{
                btn.classList.add("copied");
                setTimeout(function() {{ btn.classList.remove("copied"); }}, 1200);
            }}
            showToast("Скопійовано: " + text);
        }}
        if (navigator.clipboard && navigator.clipboard.writeText) {{
            navigator.clipboard.writeText(text).then(done).catch(fallback);
        }} else {{
            fallback();
        }}
        function fallback() {{
            try {{
                var ta = document.createElement("textarea");
                ta.value = text;
                ta.setAttribute("readonly", "");
                ta.style.position = "fixed";
                ta.style.top = "-9999px";
                document.body.appendChild(ta);
                ta.select();
                document.execCommand("copy");
                document.body.removeChild(ta);
                done();
            }} catch (e) {{
                showToast("Не вдалося скопіювати");
            }}
        }}
    }}

    function syncUI() {{
        var itemRows = document.querySelectorAll(".item-row");
        var total = itemRows.length;
        var doneCount = 0;
        var groupVisible = {{}};

        itemRows.forEach(function(row) {{
            var key = row.getAttribute("data-item-key");
            var grp = row.getAttribute("data-order-group");
            var isDone = !!checked[key];
            var cb = row.querySelector(".item-cb");
            if (cb) cb.checked = isDone;
            row.classList.toggle("checked", isDone);
            if (isDone) doneCount++;

            var partyCbs = row.querySelectorAll(".party-cb");
            partyCbs.forEach(function(pcb) {{
                var pKey = pcb.getAttribute("data-key");
                var pDone = isDone || !!checked[pKey];
                pcb.checked = pDone;
                var prow = pcb.closest(".party-row");
                if (prow) prow.classList.toggle("checked", pDone);
            }});

            var shouldHide = filterOnlyUnchecked && isDone;
            row.classList.toggle("hidden-row", shouldHide);
            if (!shouldHide) groupVisible[grp] = true;
        }});

        document.querySelectorAll(".order-header-row").forEach(function(h) {{
            var grp = h.getAttribute("data-order-header");
            h.classList.toggle("hidden-row", filterOnlyUnchecked && !groupVisible[grp]);
        }});

        var pct = total > 0 ? Math.round((doneCount / total) * 100) : 0;
        var fill = document.getElementById("progressFill");
        var text = document.getElementById("progressText");
        if (fill) fill.style.width = pct + "%";
        if (text) text.textContent = "Опрацьовано: " + doneCount + " з " + total + " (" + pct + "%)";
    }}

    document.querySelectorAll(".item-cb").forEach(function(cb) {{
        cb.addEventListener("change", function() {{
            var key = cb.getAttribute("data-key");
            var row = cb.closest(".item-row");
            if (cb.checked) {{
                checked[key] = true;
                if (row) row.querySelectorAll(".party-cb").forEach(function(p) {{ checked[p.getAttribute("data-key")] = true; }});
            }} else {{
                delete checked[key];
                if (row) row.querySelectorAll(".party-cb").forEach(function(p) {{ delete checked[p.getAttribute("data-key")]; }});
            }}
            saveState();
            syncUI();
        }});
    }});

    document.querySelectorAll(".party-cb").forEach(function(pcb) {{
        pcb.addEventListener("change", function() {{
            var pKey = pcb.getAttribute("data-key");
            var parentKey = pcb.getAttribute("data-parent");
            var row = pcb.closest(".item-row");
            if (pcb.checked) checked[pKey] = true;
            else delete checked[pKey];

            if (row) {{
                var allParties = row.querySelectorAll(".party-cb");
                var allDone = allParties.length > 0;
                allParties.forEach(function(el) {{ if (!checked[el.getAttribute("data-key")]) allDone = false; }});
                if (allDone) checked[parentKey] = true;
                else delete checked[parentKey];
            }}
            saveState();
            syncUI();
        }});
    }});

    document.querySelectorAll("[data-copy]").forEach(function(btn) {{
        btn.addEventListener("click", function() {{
            copyText(btn.getAttribute("data-copy") || "", btn);
        }});
    }});

    var btnFilter = document.getElementById("btnFilter");
    if (btnFilter) {{
        btnFilter.addEventListener("click", function() {{
            filterOnlyUnchecked = !filterOnlyUnchecked;
            btnFilter.classList.toggle("active", filterOnlyUnchecked);
            btnFilter.textContent = filterOnlyUnchecked ? "Показати всі" : "Тільки неопрацьовані";
            syncUI();
        }});
    }}

    var btnMarkAll = document.getElementById("btnMarkAll");
    if (btnMarkAll) {{
        btnMarkAll.addEventListener("click", function() {{
            document.querySelectorAll(".item-cb, .party-cb").forEach(function(cb) {{
                checked[cb.getAttribute("data-key")] = true;
            }});
            saveState();
            syncUI();
            showToast("Усі позиції відмічено");
        }});
    }}

    var btnPrint = document.getElementById("btnPrint");
    if (btnPrint) {{
        btnPrint.addEventListener("click", function() {{ window.print(); }});
    }}

    syncUI();
}})();
</script>
</body>
</html>
"""
    return html_content


def generate_mailto_url(
    accountant_email: str,
    delivery_data: dict,
    orders: list = None,
    custom_comment: str = None,
    items: list = None,
    sheet_url: str = None,
) -> str:
    """
    Формує посилання mailto для відкриття поштової програми (Outlook, Thunderbird тощо)
    зі структурованим групуванням по доповненнях і клієнтах.
    """
    orders_data = _normalize_orders_data(delivery_data, orders, items)
    subject = format_delivery_subject(delivery_data, orders_data)

    ttn = (delivery_data.get("ttn") or "").strip()
    date = delivery_data.get("delivery_date") or delivery_data.get("date") or ""
    is_np = bool(ttn and ttn != "Не вказано")
    delivery_type_str = "Нова Пошта" if is_np else "Доставка / Самовивіз"
    ttn_line = f"- ТТН Нова Пошта: {ttn}\n" if is_np else ""

    order_blocks = []

    for order in orders_data:
        o_ref = order.get("order_ref") or "—"
        o_client = order.get("client") or "Не вказано"
        o_manager = order.get("manager") or ""
        o_address = order.get("address") or ""
        o_comment = order.get("comment") or ""

        items_lines = []
        for it in order.get("items", []):
            prod = it.get("nomenclature") or it.get("product") or ""
            qty = float(it.get("quantity") or 0)

            parties = it.get("parties") or []
            p_strs = []
            for p in parties:
                if isinstance(p, dict):
                    p_name = p.get("party") or ""
                    p_q = p.get("party_quantity")
                    if p_q is None or p_q == "":
                        p_q = p.get("moved_q") or 0
                    p_wh = (p.get("warehouse") or "").strip()
                    if p_wh:
                        p_strs.append(f"{p_name} — {p_q} шт (склад: {p_wh})")
                    else:
                        p_strs.append(f"{p_name}: {p_q}")
                elif isinstance(p, str):
                    p_strs.append(p)
            parties_part = f" [Партії: {', '.join(p_strs)}]" if p_strs else ""
            items_lines.append(f"  • {prod} — {qty:g} шт{parties_part}")

        items_text = "\n".join(items_lines) if items_lines else "  (товари не вказані)"

        mgr_line = f"- Менеджер: {o_manager}\n" if o_manager else ""
        addr_line = f"- Адреса: {o_address}\n" if o_address else ""
        comment_line = f"- Примітка заявки: {o_comment}\n" if o_comment else ""

        block = f"""━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
🏢 Клієнт: {o_client}
📄 Доповнення: #{o_ref}
{mgr_line}{addr_line}{comment_line}Товари та складські партії:
{items_text}"""
        order_blocks.append(block)

    all_orders_text = "\n\n".join(order_blocks) if order_blocks else "(замовлення відсутні)"

    body = f"""Доброго дня!

Інформація щодо відвантаження ({delivery_type_str}):
{ttn_line}- Дата: {date}
- Кількість заявок / доповнень: {len(orders_data)}

{all_orders_text}
"""
    if custom_comment:
        body += f"\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\nКоментар для бухгалтера: {custom_comment}\n"

    body += "\n---\n⚠️ Після виписки документів, будь ласка, натисніть кнопку «✅ Готово» у Telegram-боті.\nЗгенеровано з додатку логістики"

    return f"mailto:{accountant_email}?subject={quote(subject)}&body={quote(body)}"


def group_orders_by_client(orders_data: list) -> list:
    """
    Групує замовлення по клієнтах у стабільному порядку:
    [{"client": str, "manager": str, "order_refs": list[str], "items_count": int}, ...]
    """
    groups = []
    index_by_client = {}
    for o in (orders_data or []):
        if not isinstance(o, dict):
            continue
        client_name = str(o.get("client") or "Не вказано").strip()
        if client_name not in index_by_client:
            index_by_client[client_name] = len(groups)
            groups.append({
                "client": client_name,
                "manager": str(o.get("manager") or "").strip(),
                "order_refs": [],
                "items_count": 0,
            })
        grp = groups[index_by_client[client_name]]
        if not grp["manager"] and o.get("manager"):
            grp["manager"] = str(o.get("manager")).strip()
        ref = str(o.get("order_ref") or "").strip()
        if ref and ref != "—" and ref not in grp["order_refs"]:
            grp["order_refs"].append(ref)
        grp["items_count"] += len(o.get("items") or [])
    return groups


async def send_accountant_telegram(
    telegram_id: int,
    delivery_data: dict,
    orders: list = None,
    printable_html: str = "",
    custom_comment: str = None,
    items: list = None,
    sheet_url: str = None,
    sheet_token: str = None,
) -> dict:
    """
    Надсилає бухгалтеру в Telegram компактні картки по кожному клієнту
    з інлайн-кнопкою '✅ Готово' + вкладення офлайн-HTML відомості.
    """
    if not telegram_id or int(telegram_id) == 0:
        return {"success": False, "error": "Telegram ID бухгалтера не вказано"}

    orders_data = _normalize_orders_data(delivery_data, orders, items)
    client_groups = group_orders_by_client(orders_data)

    ttn = (delivery_data.get("ttn") or "").strip()
    date = html.escape(str(delivery_data.get("delivery_date") or delivery_data.get("date") or ""))
    is_np = bool(ttn and ttn != "Не вказано")

    header_title = "📦 <b>Нова Пошта — виписка</b>" if is_np else "🚚 <b>Доставка — виписка</b>"
    ttn_line = f"📦 <b>ТТН:</b> <code>{html.escape(ttn)}</code>\n" if is_np else ""
    date_line = f"📅 <b>Дата:</b> {date}\n" if date else ""
    comment_line = f"💬 <b>Коментар:</b> {html.escape(custom_comment)}\n" if custom_comment else ""

    try:
        # 1. Компактна картка по кожному клієнту з кнопкою "✅ Готово"
        for c_idx, grp in enumerate(client_groups):
            c_name = html.escape(grp["client"])
            refs_str = ", ".join(f"<code>#{html.escape(r)}</code>" for r in grp["order_refs"]) if grp["order_refs"] else "—"
            mgr_line = f"👨‍💼 <b>Менеджер:</b> {html.escape(grp['manager'])}\n" if grp["manager"] else ""
            card_text = (
                f"{header_title}\n\n"
                f"🏢 <b>Клієнт:</b> {c_name}\n"
                f"📄 <b>Доповнення:</b> {refs_str}\n"
                f"📋 <b>Позицій:</b> {grp['items_count']}\n"
                f"{mgr_line}"
                f"{ttn_line}"
                f"{date_line}"
                f"{comment_line}"
                f"\n<i>Натисніть «Готово» після виписки накладної.</i>"
            )

            reply_markup = None
            if sheet_token:
                cb_data = f"acc_done:{sheet_token}:{c_idx}"
                if len(cb_data.encode("utf-8")) <= 64:
                    reply_markup = InlineKeyboardMarkup(
                        inline_keyboard=[
                            [InlineKeyboardButton(text="✅ Готово", callback_data=cb_data)]
                        ]
                    )

            await bot.send_message(
                chat_id=telegram_id,
                text=card_text,
                parse_mode="HTML",
                disable_web_page_preview=True,
                reply_markup=reply_markup,
            )

        # Fallback, якщо список клієнтів порожній
        if not client_groups:
            fallback_text = (
                f"{header_title}\n\n"
                f"{ttn_line}{date_line}{comment_line}"
                f"<i>Повний перелік у прикріпленому файлі відомості.</i>"
            )
            await bot.send_message(
                chat_id=telegram_id,
                text=fallback_text,
                parse_mode="HTML",
                disable_web_page_preview=True,
            )

        # 2. Вкладення автономного інтерактивного HTML-файлу
        if printable_html:
            html_bytes = printable_html.encode("utf-8")
            file_tag = ttn if is_np else str(delivery_data.get('id') or 'delivery')
            doc_file = BufferedInputFile(
                file=html_bytes,
                filename=f"Vidomist_{file_tag}.html"
            )
            first_client = client_groups[0]["client"] if client_groups else (delivery_data.get("client") or "")
            doc_caption = f"📄 Відомість ({'ТТН: ' + ttn if is_np else first_client})"
            await bot.send_document(
                chat_id=telegram_id,
                document=doc_file,
                caption=doc_caption
            )
        return {"success": True}
    except Exception as e:
        logger.error(f"Error sending delivery to accountant in Telegram ({telegram_id}): {e}")
        return {"success": False, "error": str(e)}


def _send_email_sync(to_email: str, subject: str, html_body: str, attachment_content: str, filename: str):
    msg = MIMEMultipart("mixed")
    msg["From"] = SMTP_FROM or SMTP_USER
    msg["To"] = to_email
    msg["Subject"] = subject

    # Альтернативна частина з HTML
    msg_alt = MIMEMultipart("alternative")
    part_html = MIMEText(html_body, "html", "utf-8")
    msg_alt.attach(part_html)
    msg.attach(msg_alt)

    # Вкладення печаткової форми
    att = MIMEApplication(attachment_content.encode("utf-8"), _subtype="html")
    att.add_header("Content-Disposition", "attachment", filename=filename)
    msg.attach(att)

    # Надсилання через SMTP
    if SMTP_USE_SSL:
        server = smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=15)
    else:
        server = smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15)
        if SMTP_USE_TLS:
            server.starttls()

    try:
        if SMTP_USER and SMTP_PASSWORD:
            server.login(SMTP_USER, SMTP_PASSWORD)
        server.send_message(msg)
    finally:
        server.quit()


async def send_accountant_email(
    to_email: str,
    delivery_data: dict,
    orders: list = None,
    printable_html: str = "",
    custom_comment: str = None,
    items: list = None,
    sheet_url: str = None,
) -> dict:
    """
    Надсилає лист на пошту бухгалтера з таблицею та вкладенням HTML печаткової форми
    """
    if not to_email:
        return {"success": False, "error": "Email бухгалтера не вказано"}

    if not SMTP_HOST:
        logger.info("SMTP_HOST не налаштовано в .env. Пропускаємо автоматичну відправку Email.")
        return {
            "success": False, 
            "error": "SMTP сервер не налаштовано в .env (SMTP_HOST)",
            "skipped": True
        }

    ttn = (delivery_data.get("ttn") or "").strip()
    is_np = bool(ttn and ttn != "Не вказано")
    subject = format_delivery_subject(delivery_data, orders or items)
    file_tag = ttn if is_np else str(delivery_data.get('id') or 'delivery')
    filename = f"Vidomist_{file_tag}.html"

    try:
        await asyncio.to_thread(
            _send_email_sync,
            to_email=to_email,
            subject=subject,
            html_body=printable_html,
            attachment_content=printable_html,
            filename=filename
        )
        return {"success": True}
    except Exception as e:
        logger.error(f"Error sending email to {to_email}: {e}")
        return {"success": False, "error": str(e)}


async def notify_logisticians_sheet_event(
    sheet_data: dict,
    event_type: str,
    note: str = None,
    sheet_url: str = None,
) -> bool:
    """
    Надсилає Telegram-сповіщення логістам (та адмінам), коли бухгалтер
    позначив відомість як 'Готово / Виписано' або надіслав питання.
    """
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). Пропускаємо notify_logisticians_sheet_event.")
        return False

    recipients = list(set(list(LOGISTICS_TELEGRAM_IDS or []) + list(ADMINS_ID or [])))
    if not recipients:
        return False

    delivery_ids = sheet_data.get("delivery_ids") or []
    ids_str = ", ".join(f"#{d_id}" for d_id in delivery_ids) if delivery_ids else "—"
    acc_name = html.escape(str(sheet_data.get("accountant_name") or "Бухгалтер"))
    ttn = str(sheet_data.get("ttn") or "").strip()
    ttn_line = f"📦 <b>ТТН:</b> <code>{html.escape(ttn)}</code>\n" if ttn else ""

    if event_type == "completed":
        header = "✅ <b>Бухгалтер виписав документи!</b>"
        note_line = f"💬 <b>Коментар:</b> {html.escape(note)}\n" if note else ""
    else:
        header = "❓ <b>Питання від бухгалтера по відомості!</b>"
        note_line = f"💬 <b>Питання:</b> {html.escape(note or '—')}\n"

    text = (
        f"{header}\n\n"
        f"🚚 <b>Доставки:</b> {ids_str}\n"
        f"👩‍💼 <b>Бухгалтер:</b> {acc_name}\n"
        f"{ttn_line}"
        f"{note_line}"
    )

    reply_markup = None
    if sheet_url and sheet_url.startswith("https://"):
        reply_markup = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📋 Відкрити відомість", url=sheet_url)]
            ]
        )

    sent_any = False
    for chat_id in recipients:
        try:
            await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode="HTML",
                disable_web_page_preview=True,
                reply_markup=reply_markup,
            )
            sent_any = True
        except Exception as e:
            logger.warning(f"Failed to notify logistician {chat_id} about accountant sheet {event_type}: {e}")

    return sent_any


async def notify_client_invoice_ready(
    client_name: str,
    order_refs: list,
    accountant_name: str,
    delivery_ids: list,
    manager_name: str = "",
    ttn: str = "",
) -> int:
    """
    Сповіщає логістів, адмінів та менеджера клієнта про те,
    що бухгалтер натиснув '✅ Готово' по накладній клієнта.
    Повертає кількість успішно надісланих повідомлень.
    """
    if not SEND_NOTIFICATIONS:
        logger.info("🔇 Сповіщення вимкнено (SEND_NOTIFICATIONS=false). Пропускаємо notify_client_invoice_ready.")
        return 0

    from ..tables import Users, Deliveries

    recipients = set(list(LOGISTICS_TELEGRAM_IDS or []) + list(ADMINS_ID or []))

    # Шукаємо менеджера по імені або username
    mgr_clean = (manager_name or "").strip()
    if mgr_clean:
        try:
            mgr_user = None
            if mgr_clean.isdigit():
                mgr_user = await Users.objects().where(Users.telegram_id == int(mgr_clean)).first().run()
            if not mgr_user:
                mgr_user = await Users.objects().where(
                    (Users.full_name_for_orders.ilike(mgr_clean))
                    | (Users.username.ilike(mgr_clean.lstrip("@")))
                ).first().run()
            if mgr_user and mgr_user.telegram_id:
                recipients.add(int(mgr_user.telegram_id))
        except Exception as e:
            logger.warning(f"Failed to resolve manager '{mgr_clean}' for accountant ready alert: {e}")

    # Також додаємо created_by із доставок (якщо не збігається з уже доданими)
    for d_id in (delivery_ids or []):
        try:
            deliv = await Deliveries.objects().where(Deliveries.id == int(d_id)).first().run()
            if deliv and deliv.created_by:
                recipients.add(int(deliv.created_by))
        except Exception:
            pass

    if not recipients:
        return 0

    ids_str = ", ".join(f"#{d_id}" for d_id in (delivery_ids or [])) or "—"
    refs_str = ", ".join(f"<code>#{html.escape(str(r))}</code>" for r in (order_refs or [])) or "—"
    ttn_line = f"📦 <b>ТТН:</b> <code>{html.escape(ttn)}</code>\n" if (ttn and ttn != "Не вказано") else ""
    mgr_line = f"👨‍💼 <b>Менеджер:</b> {html.escape(mgr_clean)}\n" if mgr_clean else ""

    text = (
        f"✅ <b>Накладна готова!</b>\n\n"
        f"🏢 <b>Клієнт:</b> {html.escape(client_name or 'Не вказано')}\n"
        f"📄 <b>Доповнення:</b> {refs_str}\n"
        f"🚚 <b>Доставки:</b> {ids_str}\n"
        f"👩‍💼 <b>Бухгалтер:</b> {html.escape(accountant_name or 'Бухгалтерія')}\n"
        f"{mgr_line}"
        f"{ttn_line}"
    )

    sent_count = 0
    for chat_id in recipients:
        try:
            await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode="HTML",
                disable_web_page_preview=True,
            )
            sent_count += 1
        except Exception as e:
            logger.warning(f"Failed to send invoice-ready notification to {chat_id}: {e}")

    return sent_count
