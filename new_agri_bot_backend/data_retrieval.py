# app/data_retrieval.py
from datetime import datetime, timezone, timedelta
from typing import Optional, List
from collections import defaultdict
import io
from .cache import cached_endpoint

import pandas as pd
import requests
from fastapi import APIRouter, Query, HTTPException, status, Depends, Path, Body
from fastapi.responses import StreamingResponse
from piccolo.columns.defaults.timestamptz import TimestamptzNow
from piccolo.query import Sum
from pydantic import BaseModel, Field

from .google_calendar import (
    changed_color_calendar_events_by_id,
    changed_date_calendar_events_by_id,
    get_calendar_event_by_id,
    get_calendar_events,
)
from .config import bot, logger, SEND_NOTIFICATIONS, valid_line_of_business

# from .main import get_calendar_events

# Імпортуйте ваші моделі Piccolo ORM
from .tables import (
    Remains,
    ProductGuide,
    Users,
    ClientManagerGuide,
    ClientAddress,
    ProductOnWarehouse,
    Submissions,
    AvailableStock,
    AvStockProd,
    MovedData,
    ProductsForOrders,
    DetailsForOrders,
    Tasks,
    Events,
    Payment,
    Deliveries,
    DeliveryItems,
    FreeStock,
    ValidWarehouseAdmin,
)
from .telegram_auth import get_current_telegram_user, check_not_guest
from .tasks_handler import (
    get_all_tasks,
    create_task,
    get_task_by_id,
    complete_task,
    in_progress_task,
)
from .utils import extract_order_ref, format_delivery_final_data
from pydantic import BaseModel
from datetime import date


class ChangeDateRequest(BaseModel):
    new_date: date


router = APIRouter(
    prefix="/data",  # Всі едпоінти в цьому роутері починатимуться з /data
    tags=["Отримання даних"],  # Тег для Swagger UI
    # dependencies=[Depends(get_current_telegram_user)],
)


@router.get(
    "/remains",
    tags=["01. Залишки та Вільний Товар (Stock)"],
    summary="Всі бухгалтерські залишки (повний невідфільтрований дамп)",
    description="Повертає повний список усіх записів із таблиці бухобліку (remains) без фільтрації та пагінації. Увага: фронтенд та бот цей ендпоінт не викликають через великий обсяг даних; для роботи використовуйте /data/remains/{product_id} або /data/remains_by_product.",
)
@cached_endpoint()
async def get_remains():
    """
    Повертає всі записи про залишки на складі з бази даних.
    """
    remains = await Remains.select().run()
    return remains


@router.get(
    "/geocode",
    tags=["02. Склади та Географія"],
    summary="Геокодування адреси доставки (OpenStreetMap Nominatim)",
    description="Проксі-запит до геосервісу OpenStreetMap Nominatim для визначення координат (lat, lon) за текстовою адресою. Використовується модулем карти у фронтенді (MapModule) для відображення точок доставки та візуалізації рейсів.",
)
def geocode(
    address: str = Query(..., description="Текстова адреса або назва населеного пункту для пошуку координат"),
):
    url = "https://nominatim.openstreetmap.org/search"
    params = {"q": address, "format": "json", "addressdetails": "1", "layer": "address"}
    headers = {"User-Agent": "MyGeocodeApp/1.0"}  # укажи свой
    response = requests.get(url, params=params, headers=headers)
    return response.json()


@router.get(
    "/remains/warehouses",
    tags=["02. Склади та Географія"],
    summary="Склади з ненульовими бухгалтерськими залишками (buh > 0)",
    description="Повертає список унікальних складів компанії з таблиці remains, на яких наразі є ненульові бухгалтерські залишки (buh > 0). Використовується у фільтрах залишків товарів у фронтенді та довіднику складів MCP.",
    dependencies=[Depends(get_current_telegram_user)],
)
@cached_endpoint()
async def get_remains_warehouses():
    """
    Повертає список унікальних непустих назв складів з таблиці залишків, 
    де є бухгалтерський залишок (buh > 0).
    """
    query = """
        SELECT DISTINCT warehouse 
        FROM remains 
        WHERE warehouse IS NOT NULL AND warehouse != '' AND buh > 0 
        ORDER BY warehouse
    """
    result = await Remains.raw(query)
    return [row["warehouse"] for row in result]


@router.get(
    "/delivery/warehouses",
    tags=["02. Склади та Географія"],
    summary="Склади відвантаження та доставки (Харківський підрозділ)",
    description="Повертає список активних оперативних складів Харківського підрозділу з таблиці valid_warehouse_admin (is_active=True). Використовується логістичним модулем фронтенду для вибору складу завантаження/відправки замовлення та AI-шлюзом MCP.",
    dependencies=[Depends(get_current_telegram_user)],
)
@cached_endpoint()
async def get_delivery_warehouses():
    """
    Повертає список активних складів компанії з таблиці ValidWarehouseAdmin (is_active == True).
    """
    warehouses = await ValidWarehouseAdmin.select(
        ValidWarehouseAdmin.name
    ).where(
        ValidWarehouseAdmin.is_active == True
    ).order_by(ValidWarehouseAdmin.name).run()
    return [w["name"] for w in warehouses if w.get("name")]


@router.get(
    "/remains/{product_id:path}",
    tags=["01. Залишки та Вільний Товар (Stock)"],
    summary="Залишки товару за ID (склади Харківського підрозділу)",
    description="Повертає деталізовані бухгалтерські (buh) та фізичні (skl) залишки обраного товару по складах Харківського підрозділу (Коротич, Балаклія, Супрунівка) за його UUID.\n\n"
                "**Структура полів у відповіді:**\n"
                "- `warehouse`: назва складу зберігання\n"
                "- `buh`: бухгалтерський залишок (облік 1С)\n"
                "- `skl`: складський фактичний залишок\n"
                "- `nomenclature_series`: серія або номер партії виробника\n"
                "- `crop_year`: рік врожаю (для насіння)\n"
                "- `germination`: схожість насіння (%)\n"
                "- `mtn`: маса 1000 насінин (МТС/МТН у грамах)\n"
                "- `active_substance`: діюча речовина (для ЗЗР)\n"
                "- `certificate`: номер сертифіката якості\n"
                "- `certificate_start_date` / `certificate_end_date`: термін дії сертифіката\n"
                "- `party_sign`: ознака партії\n"
                "- `origin_country`: країна походження\n"
                "- `weight`: вага одиниці\n"
                "- `quantity_per_pallet`: кількість на піддоні\n\n"
                "Використовується фронтендом у картці товару та AI-шлюзом MCP. Для залишків по інших РУ України використовуйте `/data/av_stock/{product_id}`.",
)
@cached_endpoint()
async def get_remains_by_product_id(
    product_id: str = Path(
        ...,
        description="UUID товару з довідника номенклатури (поле 'product' у залишках або 'id' у /data/products). НЕ плутати з полем 'id' рядка партії!",
    ),
):  # Використовуємо product_id для ясності
    """
    Повертає записи про залишки на складі для зазначеного продукту.
    Використовує `product_id` для фільтрації за полем `product`.
    Якщо залишків немає, повертає порожній список.
    """
    remains = await Remains.select().where(Remains.product == product_id).run()
    return remains or []


@router.get(
    "/remains_by_product",
    tags=["01. Залишки та Вільний Товар (Stock)"],
    summary="Залишки товару за точною назвою (склади Харківського підрозділу)",
    description="Пошук залишків товару по складах Харківського підрозділу за точним текстовим найменуванням номенклатури. Важливо: вимагає точного збігу рядка назви з довідником product_guide (без нечіткого пошуку). Використовується фронтендом для швидкого запиту за назвою.",
)
@cached_endpoint()
async def get_remains_by_product_name(
    product: str = Query(..., description="Точна повна назва номенклатури зі справочника product_guide"),
):
    product_records = (
        await ProductGuide.select(ProductGuide.id)
        .where(ProductGuide.product == product)
        .run()
    )
    if not product_records:
        return []

    remains = await Remains.select().where(Remains.product == product_records[0]["id"]).run()
    return remains or []


@router.get(
    "/remains_group/{product_id}",
    tags=["01. Залишки та Вільний Товар (Stock)"],
    summary="Сумарний бухгалтерський залишок товару (SUM buh)",
    description="Повертає загальну суму бухгалтерського залишку обраного товару по всіх складах Харківського підрозділу (агрегація SUM(buh) за UUID товару). Увага: попри стару назву remains_group, групування за партіями тут немає — повертається єдина агрегована цифра залишку. У клієнтському коді фронтенду оголошено в lib/api.ts, але наразі в UI активних викликів немає.",
)
@cached_endpoint()
async def get_group_remains_by_product(
    product_id: str = Path(
        ...,
        description="UUID товару з довідника номенклатури (поле 'product' у залишках або 'id' у /data/products)",
    ),
):
    remains = (
        await Remains.select(
            Remains.product.as_alias("product_id"), Sum(Remains.buh).as_alias("remains")
        )
        .where(Remains.product == product_id)
        .group_by(Remains.product)
        .run()
    )
    return remains or []


@router.get(
    "/av_stock/{product_id:path}",
    tags=["01. Залишки та Вільний Товар (Stock)"],
    summary="Вільні залишки товару по Регіональних Управліннях (РУ України)",
    description="Повертає доступну вільну кількість товару (AvailableStock та FreeStock) у розрізі Регіональних Управлінь компанії по всій Україні (Київське, Дніпровське, Полтавське РУ тощо) з деталізацією по конкретних майданчиках зберігання. Критичний ендпоінт для міжрегіонального переміщення та перевірки наявності товару по всій компанії.",
)
@cached_endpoint()
async def get_av_remains_by_product(
    product_id: str = Path(
        ...,
        description="UUID товару з довідника номенклатури (поле 'product' або 'id' у /data/products)",
    ),
):  # Використовуємо product_id для ясності
    """
    Повертає записи про залишки на складі для зазначеного продукту.
    Використовує `product_id` для фільтрації за полем `product`.
    """
    remains = (
        await AvailableStock.select().where(AvailableStock.product == product_id).run()
    )
    if not remains:
        return []
    
    # Отримуємо детальні залишки по складах з FreeStock
    free_stocks = await FreeStock.select().where(FreeStock.product == product_id).run()
    
    # Групуємо склади по підрозділах
    free_map = defaultdict(list)
    for fs in free_stocks:
        if fs["free_qty"] > 0:
            free_map[fs["division"]].append({
                "warehouse": fs["warehouse"],
                "available": fs["free_qty"]
            })
            
    # Додаємо інформацію про склади до кожного підрозділу
    for r in remains:
        div = r["division"]
        if div in free_map:
            r["warehouses"] = free_map[div]
        else:
            r["warehouses"] = [{
                "warehouse": r["division"],
                "available": r["available"]
            }]
            
    return remains


@router.get(
    "/products",
    tags=["03. Номенклатура та Каталог Товарів"],
    summary="Товари з доступними залишками по РУ (пошук за назвою та категорією)",
    description="Повертає список товарів із таблиці AvStockProd, які мають зареєстровані вільні залишки по Регіональних Управліннях (РУ) компанії по всій Україні. Підтримує фільтрацію за бізнес-напрямком (category) та нечутливий до регістру пошук за частиною назви (name_part). Використовується на фронтенді на сторінці вільних залишків (av_stock) для вибору номенклатури перед перевіркою розподілу по регіонах.",
)
@cached_endpoint()
async def get_products(
    category: Optional[str] = Query(None, description="Бізнес-напрямок (наприклад: 'Засоби захисту рослин', 'Насіння', 'Добрива')"),
    name_part: Optional[str] = Query(None, description="Частина назви товару для нечіткого пошуку (без урахування регістру, ILIKE)"),
):
    """
    Повертає список всіх продуктів.
    Можна використовувати параметр `query` для пошуку продуктів за частиною назви (без урахування регістру).
    """
    query = AvStockProd.select()

    if category:
        query = query.where(AvStockProd.line_of_business == category)

    if name_part:
        # Використовуємо .ilike() для регістронезалежного пошуку по частині рядка
        # Якщо ваша ORM/БД не підтримує .ilike(), можливо, знадобиться інший підхід
        query = query.where(AvStockProd.product.ilike(f"%{name_part}%"))

    product = await query.run()
    return product


@router.get(
    "/all_products",
    tags=["03. Номенклатура та Каталог Товарів"],
    summary="Повний генеральний довідник номенклатури (ProductGuide)",
    description="Повертає список усіх номенклатурних одиниць компанії з генерального довідника ProductGuide із сортуванням за алфавітом. Підтримує фільтрацію за напрямком (category), підгрупою (parent_category) та пошук за фрагментом назви (name_part). На відміну від /data/products, повертає всю номенклатуру компанії незалежно від наявності поточних залишків на складах. Використовується фронтендом для пошуку товарів та автодоповнення.",
)
@cached_endpoint()
async def get_all_product_by_guide(
    category: Optional[str] = Query(None, description="Бізнес-напрямок (line_of_business)"), 
    parent_category: Optional[str] = Query(None, description="Батьківська підгрупа номенклатури (parent_element)"),
    name_part: Optional[str] = Query(None, description="Фрагмент назви для пошуку (ILIKE %name_part%)"),
):
    query = ProductGuide.select()

    if category:
        query = query.where(ProductGuide.line_of_business == category)
        
    if parent_category:
        query = query.where(ProductGuide.parent_element == parent_category)

    if name_part:
        # Використовуємо .ilike() для регістронезалежного пошуку по частині рядка
        # Якщо ваша ORM/БД не підтримує .ilike(), можливо, знадобиться інший підхід
        query = query.where(ProductGuide.product.ilike(f"%{name_part}%"))

    product = await query.order_by(ProductGuide.product).run()
    return product


@router.get(
    "/categories_tree",
    tags=["03. Номенклатура та Каталог Товарів"],
    summary="Дерево категорій та бізнес-напрямків номенклатури",
    description="Повертає повний список унікальних пар 'бізнес-напрямок' (line_of_business) та 'батьківська підгрупа' (parent_element) з довідника ProductGuide. Використовується фронтендом для формування каскадних фільтрів та навігаційного дерева категорій на сторінках залишків та каталогу.",
)
@cached_endpoint()
async def get_categories_tree():
    """
    Повертає унікальні комбінації бізнес-напрямку та батьківського елемента (підгрупи)
    для побудови дерева фільтрів.
    """
    data = await ProductGuide.select(
        ProductGuide.line_of_business, 
        ProductGuide.parent_element
    ).distinct().run()
    return data


@router.get(
    "/lines_of_business",
    tags=["03. Номенклатура та Каталог Товарів"],
    summary="Повний довідник допустимих видів діяльності (Lines of Business)",
    description="Повертає повний нормативний перелік допустимих видів діяльності (LOB) компанії з конфігурації EridonAPI.",
)
async def get_lines_of_business():
    """
    Повертає повний канонічний список допустимих видів діяльності.
    """
    return list(valid_line_of_business)


@router.get(
    "/product/{product_id}",
    tags=["03. Номенклатура та Каталог Товарів"],
    summary="Картка номенклатурної одиниці за UUID (ProductGuide)",
    description="Повертає повні паспортні реквізити номенклатури з таблиці ProductGuide за її унікальним ідентифікатором (UUID товару 1C). Якщо товар не знайдено, повертає помилку 404 Not Found. Використовується фронтендом для відображення заголовка та реквізитів товару при фільтрації замовлень та переході за прямим посиланням.",
)
@cached_endpoint()
async def get_product_by_id(
    product_id: str = Path(..., description="Унікальний UUID товару в довіднику ProductGuide"),
):  # Припускаємо, що product_id є цілочисельним первинним ключем
    """
    Повертає інформацію про продукт за його унікальним ID.
    """
    product = (
        await ProductGuide.objects().where(ProductGuide.id == product_id).first().run()
    )
    if not product:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Продукт з ID '{product_id}' не знайдено.",
        )
    return product


@router.get(
    "/managers",
    tags=["07. Клієнти, Менеджери та Адреси (CRM)"],
    summary="Список торгових представників та менеджерів",
    description="Повертає повний список унікальних імен менеджерів із проведених заявок (Submissions) для фільтрації на карті та у логістичному календарі.",
)
@cached_endpoint()
async def get_managers():
    managers = (
        await Submissions.select(Submissions.manager)
        .distinct()
        .order_by(Submissions.manager)
        .run()
    )
    # Очищаем от пустых значений и пробелов
    unique_managers = sorted({r["manager"].strip() for r in managers if r.get("manager") and r["manager"].strip()})
    return [{"manager": m} for m in unique_managers]


@router.get(
    "/clients",
    tags=["07. Клієнти, Менеджери та Адреси (CRM)"],
    summary="Список закріплених клієнтів менеджера (CRM)",
    description="Повертає перелік контрагентів, закріплених за авторизованим менеджером (або всіх клієнтів компанії, якщо запит виконує адміністратор). Підтримує регістронезалежний пошук за фрагментом назви клієнта.",
    dependencies=[Depends(get_current_telegram_user)],
)
@cached_endpoint()
async def get_clients(
    manager: dict = Depends(get_current_telegram_user),
    name_part: Optional[str] = Query(None, description="Фрагмент назви компанії або господарства клієнта для пошуку"),
):
    if manager["is_admin"]:
        query = ClientManagerGuide.select()
    else:
        query = ClientManagerGuide.select().where(
            ClientManagerGuide.manager == manager["full_name_for_orders"]
        )
    if name_part:
        query = query.where(ClientManagerGuide.client.ilike(f"%{name_part}%"))
    clients = await query.run()
    return clients


@router.get(
    "/product_on_warehouse",
    tags=["02. Склади та Географія"],
    summary="Каталог товарів у наявності з фільтром по складах",
    description="Основний робочий реєстр наявності товарів з детальною фільтрацією за бізнес-напрямком, підгрупою, назвою (name_part), ознакою вільного залишку (free_only) та списком конкретних складів (warehouses). Ядро вітрини залишків фронтенду та інструменту пошуку товарів AI-шлюзу MCP.",
    dependencies=[Depends(get_current_telegram_user)],
)
@cached_endpoint()
async def get_product_on_warehouse(
    category: Optional[str] = None, 
    parent_category: Optional[str] = Query(None),
    name_part: Optional[str] = None,
    free_only: bool = Query(False),
    warehouses: Optional[str] = Query(None)
):
    """
    Повертає записи про товари, по яким є залишки на складі, з бази даних.
    Опціональні фільтри:
    - `category`: Фільтрувати за назвою категории (повна відповідність).
    - `name_part`: Фільтрувати за частиною найменування товару (нечутливий до регістру).
    - `free_only`: Фільтрувати тільки товари з вільним залишком.
    - `warehouses`: Кома-сепарований список складів для фільтрації.
    """
    query = ProductOnWarehouse.select()

    if warehouses:
        wh_list = [w.strip() for w in warehouses.split(',') if w.strip()]
        if wh_list:
            wh_placeholders = ', '.join([f"'{w}'" for w in wh_list])
            warehouse_ids_query = f"""
                SELECT DISTINCT pg.id
                FROM remains r
                JOIN product_guide pg ON r.product = pg.id
                WHERE r.warehouse IN ({wh_placeholders}) AND r.buh > 0
            """
            raw_result = await ProductOnWarehouse.raw(warehouse_ids_query)
            w_ids = [row["id"] for row in raw_result]
            query = query.where(ProductOnWarehouse.id.is_in(w_ids))

    if category:
        clean_cat = category.strip()
        if clean_cat.replace("і", "i").replace("І", "I") == "Позакореневi добрива":
            clean_cat = "Позакореневi добрива"
        query = query.where(ProductOnWarehouse.line_of_business == clean_cat)

    if parent_category:
        query = query.where(ProductOnWarehouse.parent_element == parent_category)

    if name_part:
        # Використовуємо .ilike() для регістронезалежного пошуку по частині рядка
        # Якщо ваша ORM/БД не підтримує .ilike(), можливо, знадобиться інший підхід
        query = query.where(ProductOnWarehouse.product.ilike(f"%{name_part}%"))

    if free_only:
        free_ids_query = """
            SELECT pg.id
            FROM remains r
            JOIN product_guide pg ON r.product = pg.id
            LEFT JOIN (
                SELECT product, 
                       COALESCE(SUM(CASE WHEN document_status = 'затверджено' THEN different ELSE 0 END), 0) as orders_q,
                       COALESCE(SUM(CASE WHEN document_status IN ('затверджено', 'продукція затверджена') THEN different ELSE 0 END), 0) as total_orders
                FROM submissions
                WHERE different > 0
                GROUP BY product
            ) o ON o.product = pg.id
            GROUP BY pg.id, o.orders_q, o.total_orders
            HAVING SUM(r.buh) > 0 AND ((SUM(r.buh) - COALESCE(o.orders_q, 0) > 0) OR (COALESCE(o.total_orders, 0) = 0))
        """
        raw_result = await ProductOnWarehouse.raw(free_ids_query)
        free_ids = [row["id"] for row in raw_result]
        query = query.where(ProductOnWarehouse.id.is_in(free_ids))

    product = await query.order_by(ProductOnWarehouse.product).run()
    return product


@router.get(
    "/product_on_warehouse/export",
    tags=["02. Склади та Географія"],
    summary="Експорт залишків по складах у файл Excel (.xlsx)",
    description="Генерує та віддає у вигляді бінарного потоку (StreamingResponse) файл Excel (.xlsx) з відфільтрованою таблицею залишків по обраних складах. Використовується кнопкою експорту у веб-інтерфейсі менеджера.",
    dependencies=[Depends(get_current_telegram_user)],
)
async def export_product_on_warehouse(
    category: Optional[str] = None, 
    parent_category: Optional[str] = Query(None),
    name_part: Optional[str] = None,
    free_only: bool = Query(False),
    columns: Optional[str] = Query(None),
    warehouses: Optional[str] = Query(None)
):
    """
    Формує та повертає Excel-файл з поточними зашликами та вільними залишками товарів,
    враховуючи всі застосовані фільтри та обрані стовпці.
    """
    query = ProductOnWarehouse.select()

    wh_list = []
    if warehouses:
        wh_list = [w.strip() for w in warehouses.split(',') if w.strip()]
        if wh_list:
            wh_placeholders = ', '.join([f"'{w}'" for w in wh_list])
            warehouse_ids_query = f"""
                SELECT DISTINCT pg.id
                FROM remains r
                JOIN product_guide pg ON r.product = pg.id
                WHERE r.warehouse IN ({wh_placeholders}) AND r.buh > 0
            """
            raw_result = await ProductOnWarehouse.raw(warehouse_ids_query)
            w_ids = [row["id"] for row in raw_result]
            query = query.where(ProductOnWarehouse.id.is_in(w_ids))

    if category:
        clean_cat = category.strip()
        if clean_cat.replace("і", "i").replace("І", "I") == "Позакореневi добрива":
            clean_cat = "Позакореневi добрива"
        query = query.where(ProductOnWarehouse.line_of_business == clean_cat)

    if parent_category:
        query = query.where(ProductOnWarehouse.parent_element == parent_category)

    if name_part:
        query = query.where(ProductOnWarehouse.product.ilike(f"%{name_part}%"))

    if free_only:
        free_ids_query = """
            SELECT pg.id
            FROM remains r
            JOIN product_guide pg ON r.product = pg.id
            LEFT JOIN (
                SELECT product, 
                       COALESCE(SUM(CASE WHEN document_status = 'затверджено' THEN different ELSE 0 END), 0) as orders_q,
                       COALESCE(SUM(CASE WHEN document_status IN ('затверджено', 'продукція затверджена') THEN different ELSE 0 END), 0) as total_orders
                FROM submissions
                WHERE different > 0
                GROUP BY product
            ) o ON o.product = pg.id
            GROUP BY pg.id, o.orders_q, o.total_orders
            HAVING SUM(r.buh) > 0 AND ((SUM(r.buh) - COALESCE(o.orders_q, 0) > 0) OR (COALESCE(o.total_orders, 0) = 0))
        """
        raw_result = await ProductOnWarehouse.raw(free_ids_query)
        free_ids = [row["id"] for row in raw_result]
        query = query.where(ProductOnWarehouse.id.is_in(free_ids))

    products = await query.order_by(ProductOnWarehouse.product).run()

    warehouse_filter_sql = ""
    if warehouses and wh_list:
        warehouse_filter_sql = f" AND r.warehouse IN ({wh_placeholders})"

    if not products:
        df = pd.DataFrame(columns=[
            "Товар", 
            "Напрямок діяльності", 
            "Підгрупа", 
            "Партія",
            "Склад",
            "Бухгалтерський залишок", 
            "Складський залишок", 
            "На збереганні", 
            "Заявки (всього по товару)", 
            "Вільний залишок (всього по товару)",
            "Рік врожаю",
            "Схожість",
            "МТН",
            "Країна походження",
            "Активна речовина",
            "Сертифікат"
        ])
    else:
        product_ids_str = ", ".join([f"'{p['id']}'" for p in products])
        sql = f"""
            SELECT 
                pg.product AS "Товар",
                r.line_of_business AS "Напрямок діяльності",
                r.parent_element AS "Підгрупа",
                r.nomenclature_series AS "Партія",
                r.warehouse AS "Склад",
                SUM(r.buh) AS "Бухгалтерський залишок",
                SUM(r.skl) AS "Складський залишок",
                SUM(r.storage) AS "На збереганні",
                COALESCE(o.orders_q, 0) AS "Заявки (всього по товару)",
                (p_tot.total_buh - COALESCE(o.orders_q, 0)) AS "Вільний залишок (всього по товару)",
                MAX(r.crop_year) AS "Рік врожаю",
                MAX(r.germination) AS "Схожість",
                MAX(r.mtn) AS "МТН",
                MAX(r.origin_country) AS "Країна походження",
                MAX(r.active_substance) AS "Активна речовина",
                MAX(r.certificate) AS "Сертифікат"
            FROM remains r
            JOIN product_guide pg ON r.product = pg.id
            JOIN (
                SELECT product, SUM(buh) as total_buh
                FROM remains
                GROUP BY product
            ) p_tot ON p_tot.product = pg.id
            LEFT JOIN (
                SELECT product, 
                       COALESCE(SUM(CASE WHEN document_status = 'затверджено' THEN different ELSE 0 END), 0) as orders_q
                FROM submissions
                WHERE different > 0
                GROUP BY product
            ) o ON o.product = pg.id
            WHERE pg.id IN ({product_ids_str}){warehouse_filter_sql}
            GROUP BY pg.product, r.line_of_business, r.parent_element, r.nomenclature_series, r.warehouse, o.orders_q, p_tot.total_buh
            ORDER BY pg.product, r.nomenclature_series, r.warehouse
        """
        raw_results = await Remains.raw(sql)
        df = pd.DataFrame(raw_results)

    if columns:
        cols_to_keep = [c.strip() for c in columns.split(",") if c.strip()]
        valid_cols = [c for c in cols_to_keep if c in df.columns]
        if valid_cols:
            df = df[valid_cols]

    output = io.BytesIO()
    with pd.ExcelWriter(output, engine='openpyxl') as writer:
        df.to_excel(writer, index=False, sheet_name="Залишки")
    
    output.seek(0)
    
    headers = {
        'Content-Disposition': 'attachment; filename="remains.xlsx"'
    }
    
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers
    )


@router.get(
    "/orders",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Невідвантажені замовлення клієнта (different > 0)",
    description="Повертає список відкритих замовлень конкретного клієнта з таблиці Submissions, за якими є невідвантажений залишок товару (different > 0). Дозволяє менеджеру бачити поточну оперативну потребу клієнта для планування відвантажень та доставок.",
)
@cached_endpoint()
async def get_orders(client: str = Query(..., description="Точна текстова назва контрагента (Submissions.client)")) :
    orders = (
        await Submissions.select()
        .where((Submissions.client == client) & (Submissions.different > 0))
        .run()
    )
    return orders


@router.get(
    "/contracts",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Реєстр договорів клієнта з сумами та оплатами",
    description="Повертає згрупований перелік діючих договорів обраного контрагента за його ID з довідника ClientManagerGuide. Розраховує для кожного договору суму контракту (contract_amount), суму фактичних оплат (paid_amount) та фінансовий залишок заборгованості (different_amount). Критичний ендпоінт для фінансового контролю: використовується у картці клієнта на фронтенді та бізнес-інструменті get_client_orders_summary AI-шлюзу MCP.",
)
@cached_endpoint()
async def get_contracts(client: str = Query(..., description="ID контрагента з довідника ClientManagerGuide")) :
    client_from_guide = await ClientManagerGuide.select(
        ClientManagerGuide.client
    ).where(ClientManagerGuide.id == int(client))
    
    if not client_from_guide:
        return []

    contracts = (
        await Submissions.select(
            Submissions.contract_supplement,
            Submissions.line_of_business,
            Submissions.document_status,
            Submissions.delivery_status,
            Submissions.shipping_warehouse,
            Submissions.manager,
        )
        .where(
            (Submissions.different > 0)
            & (Submissions.client == client_from_guide[0]["client"])
        )
        .group_by(
            Submissions.contract_supplement,
            Submissions.line_of_business,
            Submissions.document_status,
            Submissions.delivery_status,
            Submissions.shipping_warehouse,
            Submissions.manager,
        )
        .order_by(Submissions.contract_supplement)
        .run()
    )

    if contracts:
        # Збираємо номери доповнень
        contract_ids = [item["contract_supplement"] for item in contracts if item.get("contract_supplement")]
        
        if contract_ids:
            # Отримуємо дані про оплату
            payments = await Payment.select(
                Payment.contract_supplement,
                Payment.contract_type,
                Payment.loan_percentage,
                Payment.planned_amount,
                Payment.actual_payment_amount
            ).where(Payment.contract_supplement.is_in(contract_ids)).run()
            
            payment_map = {p["contract_supplement"]: p for p in payments}
            
            # Збагачуємо дані контрактів
            for item in contracts:
                cs = item.get("contract_supplement")
                p_info = payment_map.get(cs)
                if p_info:
                    item["contract_type"] = p_info["contract_type"]
                    item["loan_percentage"] = p_info["loan_percentage"]
                    item["planned_amount"] = p_info["planned_amount"]
                    item["actual_payment_amount"] = p_info["actual_payment_amount"]
                else:
                    item["contract_type"] = None
                    item["loan_percentage"] = None
                    item["planned_amount"] = None
                    item["actual_payment_amount"] = None

    return contracts


@router.get(
    "/all_contracts",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Загальний реєстр усіх договорів компанії з підсумками",
    description="Повертає глобальний реєстр усіх договорів із таблиці Submissions зі зведеними статусами документів (document_status), доставки (delivery_status), складами відвантаження, закріпленими менеджерами та контрагентами. Для кожного договору автоматично агрегуються фінансові суми та стан виконання. Використовується фронтендом для загальних реєстрів і фільтрів.",
)
@cached_endpoint()
async def get_all_contracts(
    line_of_business: Optional[str] = Query(None, description="Фільтр за видом діяльності / бізнес-напрямком"),
    manager: Optional[str] = Query(None, description="Фільтр за менеджером (ILIKE)"),
    client: Optional[str] = Query(None, description="Фільтр за клієнтом (ILIKE)"),
    warehouse: Optional[str] = Query(None, description="Фільтр за складом відвантаження (ILIKE)"),
    document_status: Optional[str] = Query(None, description="Фільтр за статусом документа (ILIKE)"),
):
    query = Submissions.select(
        Submissions.contract_supplement,
        Submissions.line_of_business,
        Submissions.document_status,
        Submissions.delivery_status,
        Submissions.shipping_warehouse,
        Submissions.manager,
        Submissions.client,
    ).where(Submissions.different > 0)

    if line_of_business and line_of_business.strip():
        # Exact match or case-insensitive exact to isolate 'Насіння' and 'Власне виробництво насіння'
        clean_lob = line_of_business.strip()
        query = query.where(Submissions.line_of_business.ilike(clean_lob))

    if manager and manager.strip():
        query = query.where(Submissions.manager.ilike(f"%{manager.strip()}%"))

    if client and client.strip():
        query = query.where(Submissions.client.ilike(f"%{client.strip()}%"))

    if warehouse and warehouse.strip():
        query = query.where(Submissions.shipping_warehouse.ilike(f"%{warehouse.strip()}%"))

    if document_status and document_status.strip():
        query = query.where(Submissions.document_status.ilike(f"%{document_status.strip()}%"))

    contracts = await query.group_by(
        Submissions.contract_supplement,
        Submissions.line_of_business,
        Submissions.document_status,
        Submissions.delivery_status,
        Submissions.shipping_warehouse,
        Submissions.manager,
        Submissions.client,
    ).order_by(Submissions.contract_supplement).run()

    if contracts:
        contract_ids = [item["contract_supplement"] for item in contracts if item.get("contract_supplement")]
        if contract_ids:
            payments = await Payment.select(
                Payment.contract_supplement,
                Payment.contract_type,
                Payment.loan_percentage,
                Payment.planned_amount,
                Payment.actual_payment_amount
            ).where(Payment.contract_supplement.is_in(contract_ids)).run()
            
            payment_map = {p["contract_supplement"]: p for p in payments}
            for item in contracts:
                cs = item.get("contract_supplement")
                p_info = payment_map.get(cs)
                if p_info:
                    item["contract_type"] = p_info["contract_type"]
                    item["loan_percentage"] = p_info["loan_percentage"]
                    item["planned_amount"] = p_info["planned_amount"]
                    item["actual_payment_amount"] = p_info["actual_payment_amount"]

    return contracts


@router.get(
    "/contract_detail/{contract:path}",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Специфікація та товарні позиції договору (Submissions)",
    description="Повертає детальну специфікацію обраного договору: перелік замовлених номенклатурних позицій, ознаки партій, сезони закупівлі, невідвантажені залишки (different), закріплений склад відвантаження та суми оплат/заборгованості. Використовується на фронтенді при розгортанні деталей договору та в AI-шлюзі MCP для перевірки виконання зобов'язань.",
)
@cached_endpoint()
async def get_contract_detail(contract: str = Path(..., description="Номер або найменування договору/специфікації")) :
    detail = (
        await Submissions.select(
            Submissions.nomenclature,
            Submissions.party_sign,
            Submissions.buying_season,
            Submissions.different,
            Submissions.client,
            Submissions.contract_supplement,
            Submissions.manager,
            Submissions.product,
        )
        .where(
            (Submissions.contract_supplement == contract) & (Submissions.different > 0)
        )
        .run()
    )
    return detail


@router.get(
    "/sum_order_by_product",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Сумарна потреба замовлень по товару (SUM different)",
    description="Повертає загальну сумарну кількість замовленого, але ще не відвантаженого товару (SUM(different)) по всій компанії за проведеними та непроведеними замовленнями. Дозволяє миттєво зіставити поточні складські залишки із загальним обсягом зобов'язань перед клієнтами.",
)
@cached_endpoint()
async def get_sum_order_products(product: str = Query(..., description="UUID товару з довідника ProductGuide")) :
    total_sum = (
        await Submissions.select(
            Submissions.product.as_alias("product_id"),
            Sum(Submissions.different).as_alias("total_orders"),
        )
        .where(
            (Submissions.product == product)
            & (Submissions.different > 0)
            & (Submissions.document_status == "затверджено")
        )
        .group_by(Submissions.product)
        .run()
    )
    if total_sum == []:
        total_sum = [{"product_id": product, "total_orders": 0}]
    return total_sum


@router.get(
    "/sum_orders_tiers_by_product",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Дворівнева пріоритизована потреба по товару (Tiers 1 & 2)",
    description="Розраховує пріоритизовану потребу замовлень по товару у розрізі двох рівнів: Tier 1 (orders_q — документи зі статусом 'Проведено') та Tier 2 (orders_q_product_confirmed — статус 'Проведено' з додатковим підтвердженням наявності товару 'Підтверджено'), а також їх загальну суму. Використовується аналітичним модулем фронтенду для точного планування черги відвантажень.",
)
@cached_endpoint()
async def get_sum_orders_tiers_by_product(product: str = Query(..., description="UUID товару з довідника ProductGuide")) :
    """
    Повертає сумарну потребу по товару у двох рівнях:
    - Tier 1 (orders_q):                   статус 'затверджено'
    - Tier 2 (orders_q_product_confirmed): статус 'продукція затверджена'
    - orders_q_total:                      сума обох рівнів
    """
    # Tier 1
    t1 = (
        await Submissions.select(Sum(Submissions.different).as_alias("q"))
        .where(
            (Submissions.product == product)
            & (Submissions.different > 0)
            & (Submissions.document_status == "затверджено")
        )
        .run()
    )
    # Tier 2
    t2 = (
        await Submissions.select(Sum(Submissions.different).as_alias("q"))
        .where(
            (Submissions.product == product)
            & (Submissions.different > 0)
            & (Submissions.document_status == "продукція затверджена")
        )
        .run()
    )
    orders_q = float(t1[0]["q"] or 0) if t1 else 0.0
    orders_q_product_confirmed = float(t2[0]["q"] or 0) if t2 else 0.0
    return {
        "product_id": product,
        "orders_q": orders_q,
        "orders_q_product_confirmed": orders_q_product_confirmed,
        "orders_q_total": orders_q + orders_q_product_confirmed,
    }


@router.get(
    "/order_by_product",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Замовлення клієнтів на обраний товар (черга потреби)",
    description="Повертає деталізований список активних замовлень клієнтів із Submissions, в яких замовлено обраний товар та є невідвантажений залишок (different > 0). Відсортовано за плановою датою відвантаження. Використовується фронтендом у вікні аналізу потреби товару для перегляду черги клієнтів, які очікують відвантаження.",
)
@cached_endpoint()
async def get_orders_by_product(product: str = Query(..., description="UUID товару з довідника ProductGuide")) :
    data = (
        await Submissions.select()
        .where(
            (Submissions.product == product)
            & (Submissions.different > 0)
            & (Submissions.document_status.is_in(["затверджено", "продукція затверджена"]))
        )
        .run()
    )
    
    if not data:
        return []

    # Збираємо номери доповнень
    contract_ids = [item["contract_supplement"] for item in data if item.get("contract_supplement")]
    
    if contract_ids:
        # Отримуємо дані про оплату
        payments = await Payment.select(
            Payment.contract_supplement,
            Payment.contract_type,
            Payment.loan_percentage,
            Payment.planned_amount,
            Payment.actual_payment_amount
        ).where(Payment.contract_supplement.is_in(contract_ids)).run()
        
        payment_map = {p["contract_supplement"]: p for p in payments}
        
        # Збагачуємо дані замовлень
        for item in data:
            cs = item.get("contract_supplement")
            p_info = payment_map.get(cs)
            if p_info:
                item["contract_type"] = p_info["contract_type"]
                item["loan_percentage"] = p_info["loan_percentage"]
                item["planned_amount"] = p_info["planned_amount"]
                item["actual_payment_amount"] = p_info["actual_payment_amount"]
            else:
                item["contract_type"] = None
                item["loan_percentage"] = None
                item["planned_amount"] = None
                item["actual_payment_amount"] = None

    return data


@router.get(
    "/moved_products_for_order/{order:path}",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Активні переміщення товару під конкретний договір (MovedData)",
    description="Повертає список активних міжскладських переміщень (MovedData.is_active = True), оформлених для забезпечення конкретного договору/специфікації замовлення. Допоміжний ендпоінт для аудиту логістичного ланцюжка окремої заявки.",
)
@cached_endpoint()
async def get_moved_products_for_order(order: str = Path(..., description="Номер договору/специфікації (MovedData.contract)")) :
    data = await MovedData.select().where(
        (MovedData.contract == order) & (MovedData.is_active == True)
    )
    return data


@router.get(
    "/products_for_all_orders",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Повний реєстр зв'язків товарів та замовлень (ProductsForOrders)",
    description="Повертає повний реєстр зв'язків товарів і замовлень із системної таблиці ProductsForOrders. Допоміжний службовий дамп для аналітики та аудиту відповідності номенклатур у замовленнях.",
)
@cached_endpoint()
async def get_products_for_all_orders():
    data = await ProductsForOrders.select().run()
    return data


@router.get(
    "/party_data",
    tags=["01. Залишки та Вільний Товар (Stock)"],
    summary="Агрономічний паспорт партії (схожість, МТС, рік, вага)",
    description="Повертає якісні показники конкретної партії товару (рік врожаю, схожість у %, масу 1000 насінин, країну походження та вагу) за ID рядка залишку (Remains.id) або номером серії (nomenclature_series). Використовується фронтендом при переході в картку партії з таблиці специфікації договору.",
)
@cached_endpoint()
async def get_party_data(
    id: Optional[str] = Query(
        None,
        description="UUID рядка залишку в таблиці remains (поле 'id' з /data/remains)",
    ),
    party: Optional[str] = Query(
        None,
        description="Номер серії або партії номенклатури (поле 'nomenclature_series')",
    ),
):
    """
    Отримує дані по партії. Пошук можливий або по ID, або по номеру партії.
    Якщо вказано обидва параметри, пріоритет надається ID.
    """
    if not id and not party:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Необхідно вказати або 'id', або 'party' для пошуку.",
        )

    query = Remains.select(
        Remains.crop_year,
        Remains.germination,
        Remains.mtn,
        Remains.origin_country,
        Remains.weight,
    )

    if id:
        query = query.where(Remains.id == id)
    elif party:
        query = query.where(Remains.nomenclature_series == party)

    data = await query.run()
    if not data:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Дані по партії не знайдено."
        )
    return data


@router.get(
    "/id_in_remains",
    tags=["01. Залишки та Вільний Товар (Stock)"],
    summary="Пошук ID рядка залишку за номером партії (резолвер)",
    description="Службовий резолвер для фронтенду: знаходить UUID рядка в таблиці remains за номером серії/партії (nomenclature_series). Використовується в деталях договору для подальшого переходу в картку агрономічного паспорта партії.",
)
@cached_endpoint()
async def get_id_in_remains(
    party: str = Query(..., description="Номер серії або партії номенклатури (nomenclature_series)"),
):
    data = (
        await Remains.select(Remains.id)
        .where(Remains.nomenclature_series == party)
        .run()
    )
    return data


def group_products_with_parties(items):
    grouped = {}

    for item in items:
        product_uuid = item["product"]
        contract_supplement = item.get("contract_supplement")
        
        # Ключ групування: товар + доповнення (замовлення)
        # Це важливо при пакетному запиті декількох замовлень
        group_key = (product_uuid, contract_supplement)

        if group_key not in grouped:
            grouped[group_key] = {
                "id": str(item.get("id")) if item.get("id") else None,
                "nomenclature": item.get("nomenclature"),
                "party_sign": item.get("party_sign"),
                "buying_season": item.get("buying_season"),
                "different": float(item.get("different") or 0.0), # Беремо один раз
                "client": item.get("client"),
                "contract_supplement": contract_supplement,
                "manager": item.get("manager"),
                "shipping_warehouse": item.get("shipping_warehouse"),
                "product": str(product_uuid),
                "orders_q": 0.0,
                "buh": 0.0,
                "skl": 0.0,
                "qok": str(item.get("qok")),
                "parties": [],
            }

        group = grouped[group_key]

        # Сумуємо тільки вільні та бухоблікові показники (вони потім перезаписуються, але для чистоти)
        # А головне - ми НЕ сумуємо 'different' тут!
        ord_val = item.get("orders_q")
        buh_val = item.get("buh")
        skl_val = item.get("skl")
        
        group["orders_q"] += float(ord_val) if ord_val is not None else 0.0
        group["buh"] += float(buh_val) if buh_val is not None else 0.0
        group["skl"] += float(skl_val) if skl_val is not None else 0.0

        # Додаємо партію
        party_data = {
            "moved_q": (
                float(item.get("moved_q")) if item.get("moved_q") is not None else 0
            ),
            "party": item.get("party"),
        }
        group["parties"].append(party_data)

    return list(grouped.values())


@router.post(
    "/details_for_orders/batch",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Пакетне отримання деталей замовлень (POST batch)",
    description="Пакетна версія отримання товарних рядків із DetailsForOrders через HTTP POST. Приймає JSON-масив номерів замовлень (додатків до договорів) у тілі запиту, що запобігає перевищенню ліміту довжини URL (HTTP 414) при масовому виборі замовлень у таблиці логістики.",
)
@cached_endpoint()
async def get_details_for_orders_batch(order_list: List[str]):
    """
    Пакетне отримання деталей замовлень через POST (для обходу лімітів URL).
    """
    if not order_list:
        return []

    data = await DetailsForOrders.select().where(
        DetailsForOrders.contract_supplement.is_in(order_list)
    )
    result = group_products_with_parties(data)
    
    # Решта логіки така ж, як у GET версії
    return await _process_details_result(result)


async def _process_details_result(result):
    product_ids = [item["product"] for item in result if item.get("product")]
    if not product_ids:
        return result

    # 1. Оновлюємо бухоблікові залишки (сума по всім складам і партіям)
    remains_totals = (
        await Remains.select(
            Remains.product.as_alias("product_id"),
            Sum(Remains.buh).as_alias("total_buh"),
            Sum(Remains.skl).as_alias("total_skl"),
        )
        .where(Remains.product.is_in(product_ids))
        .group_by(Remains.product)
        .run()
    )
    totals_map = {str(r["product_id"]): r for r in remains_totals}

    # 2. TIER 1: Потреба по статусу "затверджено" — основний попит
    zatverdzeno_data = (
        await Submissions.select(
            Submissions.product.as_alias("product_id"),
            Sum(Submissions.different).as_alias("total_demand")
        )
        .where(
            (Submissions.product.is_in(product_ids)) &
            (Submissions.document_status == "затверджено") &
            (Submissions.different > 0)
        )
        .group_by(Submissions.product)
        .run()
    )
    zatverdzeno_map = {
        str(s["product_id"]): float(s["total_demand"] or 0)
        for s in zatverdzeno_data
    }

    # 3. TIER 2: Потреба по статусу "продукція затверджена" — додатковий попит
    product_confirmed_data = (
        await Submissions.select(
            Submissions.product.as_alias("product_id"),
            Sum(Submissions.different).as_alias("total_demand")
        )
        .where(
            (Submissions.product.is_in(product_ids)) &
            (Submissions.document_status == "продукція затверджена") &
            (Submissions.different > 0)
        )
        .group_by(Submissions.product)
        .run()
    )
    product_confirmed_map = {
        str(s["product_id"]): float(s["total_demand"] or 0)
        for s in product_confirmed_data
    }

    # 4. Перевіряємо наявність чернеток: "створено менеджером", "до розгляду", "розглядається"
    draft_statuses = ["створено менеджером", "до розгляду", "розглядається"]
    drafts_data = (
        await Submissions.select(
            Submissions.product.as_alias("product_id"),
            Submissions.contract_supplement.as_alias("contract")
        )
        .where(
            (Submissions.product.is_in(product_ids)) &
            (Submissions.document_status.is_in(draft_statuses)) &
            (Submissions.different > 0)
        )
        .run()
    )
    draft_pairs = {
        (str(d["contract"]), str(d["product_id"]))
        for d in drafts_data
    }

    # 5. Отримуємо дані про оплату для всіх доповнень у списку
    contract_ids = list(set(item["contract_supplement"] for item in result if item.get("contract_supplement")))
    payment_map = {}
    status_map = {}
    if contract_ids:
        # Отримуємо дані про оплату
        payments = await Payment.select(
            Payment.contract_supplement,
            Payment.contract_type,
            Payment.loan_percentage,
            Payment.planned_amount,
            Payment.actual_payment_amount
        ).where(Payment.contract_supplement.is_in(contract_ids)).run()
        payment_map = {p["contract_supplement"]: p for p in payments}

        # Отримуємо статуси з таблиці Submissions
        status_data = await Submissions.select(
            Submissions.contract_supplement,
            Submissions.document_status,
            Submissions.delivery_status
        ).where(Submissions.contract_supplement.is_in(contract_ids)).distinct().run()
        status_map = {s["contract_supplement"]: s for s in status_data}

    # 6. Перезаписуємо значення в результаті
    for item in result:
        pid = str(item.get("product", ""))
        contract = str(item.get("contract_supplement", ""))

        if pid in totals_map:
            item["buh"] = float(totals_map[pid]["total_buh"] or 0)
            item["skl"] = float(totals_map[pid]["total_skl"] or 0)

        # Tier 1: "затверджено" — основний попит
        item["orders_q"] = zatverdzeno_map.get(pid, 0.0)

        # Tier 2: "продукція затверджена" — додатковий попит
        item["orders_q_product_confirmed"] = product_confirmed_map.get(pid, 0.0)

        # Додаємо інформацію про оплату
        p_info = payment_map.get(item.get("contract_supplement"))
        if p_info:
            item["contract_type"] = p_info["contract_type"]
            item["loan_percentage"] = p_info["loan_percentage"]
            item["planned_amount"] = p_info["planned_amount"]
            item["actual_payment_amount"] = p_info["actual_payment_amount"]
        else:
            item["contract_type"] = None
            item["loan_percentage"] = None
            item["planned_amount"] = None
            item["actual_payment_amount"] = None

        item["has_draft"] = (contract, pid) in draft_pairs
        
        # Додаємо статуси з мапи
        s_info = status_map.get(item.get("contract_supplement"))
        if s_info:
            item["document_status"] = s_info["document_status"]
            item["delivery_status"] = s_info["delivery_status"]
        else:
            item["document_status"] = None
            item["delivery_status"] = None
        
        # Загальна потреба (зручно для quick-check)
        item["orders_q_total"] = item["orders_q"] + item["orders_q_product_confirmed"]

        # Чи є чернетки по цій заявці (для індикатора)
        item["has_draft"] = (contract, pid) in draft_pairs

    return result



@router.get(
    "/details_for_orders/{order:path}",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Товарні рядки та деталі замовлень (DetailsForOrders)",
    description="Повертає деталізовані рядки товарних позицій із таблиці DetailsForOrders для одного або декількох замовлень (підтримує передачу списку номерів через кому). Кожна позиція збагачується даними про поточний статус доставки (в чернетці, заплановано, відвантажено) з DeliveryItems. Використовується фронтендом при формуванні доставок.",
)
@cached_endpoint()
async def get_details_for_order(order: str = Path(..., description="Номер замовлення/договору або список номерів через кому")) :
    # Підтримка списку замовлень через кому: "ID1,ID2,ID3"
    order_list = [o.strip() for o in order.split(",") if o.strip()]
    
    if not order_list:
        return []

    data = await DetailsForOrders.select().where(
        DetailsForOrders.contract_supplement.is_in(order_list)
    )
    result = group_products_with_parties(data)

    return await _process_details_result(result)


def clean_df_encoding(df: pd.DataFrame) -> pd.DataFrame:
    """
    Проходится по всем текстовым колонкам DataFrame и исправляет ошибки кодировки,
    которые могут вызывать UnicodeDecodeError при сериализации в JSON.
    """
    # Создаем копию, чтобы избежать предупреждения SettingWithCopyWarning
    df_copy = df.copy()
    # Выбираем только колонки с текстовыми данными
    for col in df_copy.select_dtypes(include=["object"]).columns:
        # Применяем "магическую" формулу для исправления кодировки
        df_copy[col] = df_copy[col].apply(
            lambda x: (
                x.encode("latin1", "ignore").decode("utf-8", "ignore")
                if isinstance(x, str)
                else x
            )
        )
    return df_copy


@router.get(
    "/moved_products",
    tags=["03. Номенклатура та Каталог Товарів"],
    summary="Внутрішні переміщення товару під активні замовлення (MovedData)",
    description="Повертає реєстр внутрішніх переміщень товару між складами (MovedData), які оформлені під невиконані специфікації замовлень клієнтів (Submissions із different > 0). Дозволяє менеджеру бачити, які обсяги дефіцитного товару вже знаходяться в дорозі (логістичному переміщенні) для покриття поточних замовлень. Використовується в модальних вікнах деталей замовлень у фронтенді.",
)
@cached_endpoint()
async def get_moved_products(
    product_id: str = Query(..., description="UUID товару з довідника ProductGuide для пошуку активних переміщень"),
):
    orders = (
        await Submissions.select()
        .where((Submissions.product == product_id) & (Submissions.different > 0))
        .run()
    )
    valid_sub = []
    for order in orders:
        valid_sub.append(order["contract_supplement"])
    if valid_sub:
        moved = (
            await MovedData.select()
            .where(
                (MovedData.product_id == product_id)
                & (MovedData.contract.is_in(valid_sub))
                & (MovedData.is_active == True)
            )
            .run()
        )
    else:
        return []
    if moved:
        orders_df = pd.DataFrame(orders)
        moved_df = pd.DataFrame(moved)
        moved_df["qt_moved"] = moved_df["qt_moved"].astype(float)
        grouped_moved_df = (
            moved_df.groupby(["contract", "product", "party_sign"])["qt_moved"]
            .sum()
            .reset_index()
        )
        response_df = pd.merge(
            orders_df,
            grouped_moved_df,
            left_on="contract_supplement",
            right_on="contract",
        )
        # cleaned_df = clean_df_encoding(response_df)
        df_col = [
            "manager",
            "client",
            "contract",
            "party_sign_y",
            "product_y",
            "qt_moved",
            "different",
        ]
        # json_output = response_df[df_col].to_json(
        #     orient="records", indent=4, force_ascii=False
        # )
        dict_df = response_df[df_col].to_dict(orient="records")
        return dict_df
    else:
        return []


@router.get(
    "/calendar_events",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Події логістичного Google Календаря за період",
    description="Повертає список подій корпоративного логістичного календаря Google Calendar (графік рейсів, відвантажень) за заданий діапазон дат (start, end). Використовується віджетом календаря у фронтенді.",
)
def get_events_route(start: Optional[str] = Query(None, description="Початкова дата діапазону (ISO YYYY-MM-DD)"), end: Optional[str] = Query(None, description="Кінцева дата діапазону (ISO YYYY-MM-DD)")):
    data = get_calendar_events(start_date=start, end_date=end)
    return data


@router.get(
    "/calendar_event_by_id",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Отримання події календаря Google за event_id",
    description="Повертає повні дані події корпоративного календаря Google за її унікальним event_id (назва рейсу, опис, час подачі авто, учасники).",
)
async def get_calendar_event_by_id_route(id: str = Query(..., description="Унікальний ідентифікатор події Google Calendar")):
    data = get_calendar_event_by_id(id)
    return data


@router.get(
    "/calendar_events_by_user",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Події логістичного календаря, закріплені за користувачем",
    description="Повертає список логістичних подій та рейсів із таблиці Events, в яких поточний авторизований користувач вказаний як відповідальний логіст або менеджер.",
)
async def get_events_by_user(user=Depends(get_current_telegram_user)):
    three_days_ago = datetime.now() - timedelta(days=3)
    if user.is_admin:
        data = (
            await Events.select()
            .where((Events.start_event >= three_days_ago) | (Events.event_status != 2))
            .order_by(Events.start_event)
        )
    else:
        data = (
            await Events.select()
            .where(
                (Events.event_creator == user.telegram_id)
                & ((Events.start_event >= three_days_ago) | (Events.event_status != 2))
            )
            .order_by(Events.start_event)
        )
    return data


@router.get(
    "/get_all_tasks",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Реєстр завдань логістичної служби (Tasks)",
    description="Повертає повний список активних та виконаних завдань логіста з таблиці Tasks та сервісу Google Tasks. Дозволяє диспетчеру/логісту контролювати чергу обробки заявок на доставку.",
)
async def get_tasks(user=Depends(get_current_telegram_user)):
    data = await get_all_tasks(user)
    return data


class TaskCreate(BaseModel):
    date: Optional[datetime] = Field(default_factory=lambda: datetime.utcnow())
    title: str
    note: str
    idempotency_key: Optional[str] = None


@router.post(
    "/add_task",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Створення завдання логісту (Google Tasks)",
    description="Створює нове завдання для логістичної служби (таблиця Tasks та Google Tasks API) за заявкою на відвантаження. Використовується менеджером або диспетчером у фронтенді для постановки завдання логісту на організацію доставки.",
    dependencies=[Depends(check_not_guest)],
)
async def add_task(task_data: TaskCreate, user=Depends(get_current_telegram_user)):
    date_iso = (
        task_data.date.astimezone(timezone.utc).isoformat()
        if task_data.date
        else datetime.now(timezone.utc).isoformat()
    )
    task = await create_task(
        date=date_iso,
        note=task_data.note,
        title=task_data.title,
        user=user,
        idempotency_key=task_data.idempotency_key,
    )
    return task


@router.get(
    "/get_task",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Картка завдання логіста за ID",
    description="Повертає детальну інформацію про конкретне завдання логіста (опис, терміни, статус, прив'язана доставка) за ідентифікатором task_id.",
)
def get_task(task_id: str = Query(..., description="Ідентифікатор завдання task_id")):
    task = get_task_by_id(task_id)
    return task


@router.get(
    "/get_delivery_by_task",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Пошук заявки на доставку за ID завдання логіста",
    description="Знаходить відповідну заявку на відвантаження (Deliveries) за ідентифікатором завдання логіста task_id для швидкого переходу до накладної та специфікації.",
)
async def get_delivery_by_task(task_id: str = Query(..., description="Ідентифікатор завдання task_id")):
    logger.info(f"🔍 get_delivery_by_task called with task_id: {task_id}")
    task = get_task_by_id(task_id)
    if not task:
        logger.warning(f"❌ Task {task_id} not found in Google Tasks")
        return {"found": False, "message": "Task not found in Google Tasks"}
    
    title = task.get("title", "")
    notes = task.get("notes", "")
    logger.info(f"📝 Task details fetched. Title: {title}, Notes length: {len(notes) if notes else 0}")
    
    order_ref = extract_order_ref(title) or extract_order_ref(notes)
    logger.info(f"🔎 Extracted order_ref: {order_ref}")
    if not order_ref:
        return {"found": False, "message": "No order reference found in task", "order_ref": None}
    
    # Query DeliveryItems by order_ref
    items = await DeliveryItems.select().where(DeliveryItems.order_ref == order_ref).run()
    logger.info(f"📦 Found {len(items)} DeliveryItems matching {order_ref}")
    if not items:
        return {"found": False, "message": f"No delivery items found for order {order_ref}", "order_ref": order_ref}
    
    delivery_id = items[0]["delivery"]
    logger.info(f"🚚 Associated delivery ID: {delivery_id}")
    
    # Fetch the full delivery details
    delivery = await Deliveries.objects().where(Deliveries.id == delivery_id).first().run()
    if not delivery:
        logger.warning(f"❌ Delivery {delivery_id} not found in DB")
        return {"found": False, "message": "Delivery not found", "order_ref": order_ref}
        
    # Fetch all items belonging to this delivery
    all_delivery_items = await DeliveryItems.select().where(DeliveryItems.delivery == delivery_id).run()
    logger.info(f"✅ Success! Returning delivery details and {len(all_delivery_items)} items")
    
    return {
        "found": True,
        "order_ref": order_ref,
        "delivery": {
            "id": delivery.id,
            "client": delivery.client,
            "manager": delivery.manager,
            "address": delivery.address,
            "contact": delivery.contact,
            "phone": delivery.phone,
            "delivery_date": str(delivery.delivery_date) if delivery.delivery_date else None,
            "comment": delivery.comment,
            "total_weight": delivery.total_weight,
            "status": delivery.status,
        },
        "items": all_delivery_items
    }


@router.get(
    "/get_delivery_by_event",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Пошук заявки на доставку за event_id календаря",
    description="Знаходить відповідну заявку на відвантаження (Deliveries) за ідентифікатором події Google Календаря. Використовується при кліку на подію в інтерактивному календарі.",
)
async def get_delivery_by_event(event_id: str = Query(..., description="Ідентифікатор події Google Calendar")):
    logger.info(f"🔍 get_delivery_by_event called with event_id: {event_id}")
    delivery = await Deliveries.objects().where(Deliveries.calendar_id == event_id).first().run()
    if not delivery:
        logger.warning(f"❌ No delivery found for event_id {event_id}")
        return {"found": False, "message": "Delivery not found"}
        
    # Fetch all items belonging to this delivery
    all_delivery_items = await DeliveryItems.select().where(DeliveryItems.delivery == delivery.id).run()
    logger.info(f"✅ Success! Returning delivery details and {len(all_delivery_items)} items for event {event_id}")
    
    return {
        "found": True,
        "delivery": {
            "id": delivery.id,
            "client": delivery.client,
            "manager": delivery.manager,
            "address": delivery.address,
            "contact": delivery.contact,
            "phone": delivery.phone,
            "delivery_date": str(delivery.delivery_date) if delivery.delivery_date else None,
            "comment": delivery.comment,
            "total_weight": delivery.total_weight,
            "status": delivery.status,
        },
        "items": all_delivery_items
    }


@router.patch(
    "/task_in_progress",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Взяття завдання в роботу логістом (В процесі)",
    description="Переводить завдання у статус 'В процесі', оновлює кольоровий індикатор у корпоративному календарі та інформує ініціатора заявки в Telegram про початок опрацювання логістом.",
    dependencies=[Depends(check_not_guest)],
)
async def task_in_progress(task_id: str = Query(..., description="Ідентифікатор завдання task_id"), user=Depends(get_current_telegram_user)):
    await Tasks.update(
        {
            Tasks.task_status: 1,
            Tasks.task_who_changed_id: user.telegram_id,
            Tasks.task_who_changed_name: user.full_name_for_orders,
        },
        force=True,
    ).where(Tasks.task_id == task_id).run()
    in_progress_task(task_id, user)

    # Відправляємо сповіщення автору задачі про взяття в роботу
    try:
        task_data = await Tasks.select().where(Tasks.task_id == task_id).run()
        if task_data:
            creator_id = task_data[0]["task_creator"]
            task_title = task_data[0]["task"]
            
            # Спробуємо підтягнути фактичні дані по доставці
            task_details = get_task_by_id(task_id)
            final_data_text = ""
            if task_details:
                notes = task_details.get("notes", "")
                order_ref = extract_order_ref(task_title) or extract_order_ref(notes)
                if order_ref:
                    items = await DeliveryItems.select().where(DeliveryItems.order_ref == order_ref).run()
                    if items:
                        delivery_id = items[0]["delivery"]
                        final_data_text = "\n\n" + await format_delivery_final_data(delivery_id)
            
            notification_text = (
                f"🔄 <b>Завдання взято в роботу</b>\n\n"
                f"📋 <b>Задача:</b> {task_title}\n"
                f"👷 <b>Виконавець:</b> {user.full_name_for_orders}"
                f"{final_data_text}"
            )
            if SEND_NOTIFICATIONS:
                await bot.send_message(
                    chat_id=creator_id,
                    text=notification_text,
                    parse_mode="HTML",
                )
            else:
                logger.info(f"🔇 Сповіщення вимкнено. Не надсилаємо старт задачі {task_id} автору {creator_id}")
    except Exception as e:
        logger.error(f"Помилка відправки сповіщення про взяття задачі в роботу: {e}")


class TaskComplete(BaseModel):
    tasks_status: int
    solution: str


@router.patch(
    "/task_completed",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Завершення виконання завдання логістом (Виконано)",
    description="Фіксує успішне завершення виконання завдання логістичною службою, зберігає фінальний коментар логіста, синхронізує статус у Google Tasks та Google Calendar.",
    dependencies=[Depends(check_not_guest)],
)
async def task_completed(task_id: str = Query(..., description="Ідентифікатор завдання task_id"), body: TaskComplete = Body(...), user=Depends(get_current_telegram_user)):
    await Tasks.update(
        {
            Tasks.task_status: 2,
            Tasks.task_who_changed_id: user.telegram_id,
            Tasks.task_who_changed_name: user.full_name_for_orders,
        },
        force=True,
    ).where(Tasks.task_id == task_id).run()
    complete_task(task_id, user)

    # Відправляємо сповіщення автору задачі
    try:
        task_data = await Tasks.select().where(Tasks.task_id == task_id).run()
        if task_data:
            creator_id = task_data[0]["task_creator"]
            task_title = task_data[0]["task"]
            notification_text = (
                f"✅ <b>Завдання виконано!</b>\n\n"
                f"📋 <b>Задача:</b> {task_title}\n"
                f"👷 <b>Виконавець:</b> {user.full_name_for_orders}\n"
                f"💬 <b>Рішення:</b> {body.solution}"
            )
            if SEND_NOTIFICATIONS:
                await bot.send_message(
                    chat_id=creator_id,
                    text=notification_text,
                    parse_mode="HTML",
                )
            else:
                logger.info(f"🔇 Сповіщення вимкнено. Не надсилаємо задачу {task_id} автору {creator_id}")
    except Exception as e:
        print(f"Помилка відправки сповіщення: {e}")


@router.patch(
    "/event_in_progress",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Старт виконання рейсу за подією календаря",
    description="Змінює статус рейсу за event_id та фарбує подію в Google Календарі на жовтий колір ('В дорозі').",
    dependencies=[Depends(check_not_guest)],
)
async def event_in_progress(event_id: str = Query(..., description="Ідентифікатор події Google Calendar"), user=Depends(get_current_telegram_user)):
    await Events.update(
        {
            Events.event_status: 1,
            Events.event_who_changed_id: user.telegram_id,
            Events.event_who_changed_name: user.full_name_for_orders,
        }
    ).where(Events.event_id == event_id).run()
    changed_color_calendar_events_by_id(event_id, 1)
    telegram_data = await Events.select().where(Events.event_id == event_id)
    
    # Спробуємо підтягнути фактичні дані по доставці для події календаря
    final_data_text = ""
    try:
        delivery = await Deliveries.objects().where(Deliveries.calendar_id == event_id).first().run()
        if delivery:
            final_data_text = "\n\n" + await format_delivery_final_data(delivery.id)
    except Exception as e:
        logger.error(f"Error fetching delivery details for event in progress: {e}")

    if SEND_NOTIFICATIONS:
        await bot.send_message(
            chat_id=telegram_data[0]["event_creator"],
            text=f"Вашу доставку для {telegram_data[0]['event']} взято в роботу. Виконавець {telegram_data[0]['event_who_changed_name']}{final_data_text}",
            parse_mode="HTML",
        )
    else:
        logger.info(f"🔇 Сповіщення вимкнено. Подія {event_id} взята в роботу.")


@router.patch(
    "/event_completed",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Успішне завершення рейсу за подією календаря",
    description="Фіксує завершення доставки за event_id, змінює колір у Google Календарі на зелений ('Доставлено').",
    dependencies=[Depends(check_not_guest)],
)
async def event_completed(event_id: str = Query(..., description="Ідентифікатор події Google Calendar"), user=Depends(get_current_telegram_user)):
    await Events.update(
        {
            Events.event_status: 2,
            Events.event_who_changed_id: user.telegram_id,
            Events.event_who_changed_name: user.full_name_for_orders,
        },
        force=True,
    ).where(Events.event_id == event_id).run()
    changed_color_calendar_events_by_id(event_id, 2)
    telegram_data = await Events.select().where(Events.event_id == event_id)
    if SEND_NOTIFICATIONS:
        await bot.send_message(
            chat_id=telegram_data[0]["event_creator"],
            text=f"Ваша доставка для {telegram_data[0]['event']} передана для підготовки документів, та для комплектації. Виконавець {telegram_data[0]['event_who_changed_name']}",
        )
    else:
        logger.info(f"🔇 Сповіщення вимкнено. Подія {event_id} завершена.")


@router.patch(
    "/event_changed_date",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Перенесення дати рейсу в Google Календарі",
    description="Змінює дату запланованого рейсу в Google Календарі та таблиці Events на нову дату new_date. Використовується логістом при перенесенні доставки.",
    dependencies=[Depends(check_not_guest)],
)
async def event_changed_date(
    event_id: str, new_date: ChangeDateRequest, user=Depends(get_current_telegram_user)
):
    await Events.update(
        {
            Events.start_event: new_date.new_date,
            Events.event_who_changed_id: user.telegram_id,
            Events.event_who_changed_name: user.full_name_for_orders,
        }
    ).where(Events.event_id == event_id).run()
    changed_date_calendar_events_by_id(event_id=event_id, new_date=new_date.new_date)
    telegram_data = await Events.select().where(Events.event_id == event_id)
    if SEND_NOTIFICATIONS:
        await bot.send_message(
            chat_id=telegram_data[0]["event_creator"],
            text=f"Для доставки {telegram_data[0]['event']} змінена дата доставки, на {new_date.new_date.day}.{new_date.new_date.month}.{new_date.new_date.year}. Виконавець {telegram_data[0]['event_who_changed_name']}",
        )
    else:
        logger.info(f"🔇 Сповіщення вимкнено. У події {event_id} змінена дата.")


@router.get(
    "/get_task_status",
    tags=["05. Доставка та Логістичний Календар"],
    summary="Перевірка поточного статусу завдання логіста",
    description="Швидка перевірка поточного статусу обробки заявки логістом (new, in_progress, completed) за його task_id.",
)
async def get_task_status(task_id: str = Query(..., description="Ідентифікатор завдання task_id")):
    try:
        data = await Tasks.objects().where(Tasks.task_id == task_id).run()
        return data[0] if data else None
    except Exception as e:
        logger.error(e)
        return None


@router.get(
    "/orders_search",
    tags=["04. Замовлення та Контракти (CRM)"],
    summary="Швидкий адресний пошук відкритих заявок клієнтів (Submissions)",
    description="Пошук активних замовлень (different > 0) з комбінованою фільтрацією за назвою номенклатури, менеджером, клієнтом або складом відвантаження. Автоматично збагачує замовлення даними про оплату та умови договору (Payment). Використовується AI-шлюзом MCP.",
    dependencies=[Depends(get_current_telegram_user)],
)
@cached_endpoint()
async def search_orders(
    product: Optional[str] = Query(None, description="Частина назви номенклатури (ILIKE %product%)"),
    manager: Optional[str] = Query(None, description="ПІБ або прізвище менеджера (ILIKE %manager%)"),
    client: Optional[str] = Query(None, description="Назва контрагента (ILIKE %client%)"),
    warehouse: Optional[str] = Query(None, description="Склад відвантаження (ILIKE %warehouse%)"),
    document_status: Optional[str] = Query(None, description="Статус документа (наприклад: 'затверджено')"),
    line_of_business: Optional[str] = Query(None, description="Вид діяльності / бізнес-напрямок"),
    limit: int = Query(25, description="Максимальна кількість заявок (1-100)"),
    offset: int = Query(0, ge=0, description="Зсув для пагінації"),
):
    query = Submissions.select().where(Submissions.different > 0)

    if product and product.strip():
        query = query.where(Submissions.nomenclature.ilike(f"%{product.strip()}%"))

    if manager and manager.strip():
        query = query.where(Submissions.manager.ilike(f"%{manager.strip()}%"))

    if client and client.strip():
        query = query.where(Submissions.client.ilike(f"%{client.strip()}%"))

    if warehouse and warehouse.strip():
        query = query.where(Submissions.shipping_warehouse.ilike(f"%{warehouse.strip()}%"))

    if document_status and document_status.strip():
        query = query.where(Submissions.document_status.ilike(f"%{document_status.strip()}%"))

    if line_of_business and line_of_business.strip():
        query = query.where(Submissions.line_of_business.ilike(line_of_business.strip()))

    safe_limit = max(1, min(limit, 100))
    orders = await query.order_by(Submissions.different, ascending=False).limit(safe_limit).offset(offset).run()

    if not orders:
        return []

    # Збагачуємо даними про оплату з таблиці Payment
    contract_ids = [item["contract_supplement"] for item in orders if item.get("contract_supplement")]
    if contract_ids:
        payments = await Payment.select(
            Payment.contract_supplement,
            Payment.contract_type,
            Payment.loan_percentage,
            Payment.planned_amount,
            Payment.actual_payment_amount,
        ).where(Payment.contract_supplement.is_in(contract_ids)).run()

        payment_map = {p["contract_supplement"]: p for p in payments}
        for item in orders:
            cs = item.get("contract_supplement")
            p_info = payment_map.get(cs)
            if p_info:
                item["contract_type"] = p_info.get("contract_type")
                item["loan_percentage"] = p_info.get("loan_percentage")
                item["planned_amount"] = p_info.get("planned_amount")
                item["actual_payment_amount"] = p_info.get("actual_payment_amount")
            else:
                item["contract_type"] = None
                item["loan_percentage"] = None
                item["planned_amount"] = None
                item["actual_payment_amount"] = None

    return orders


@router.get(
    "/national_stock_search",
    tags=["01. Залишки та Вільний Товар (Stock)"],
    summary="Пошук залишків товарів по всіх регіонах та складах України (Remains + FreeStock)",
    description="Комплексний пошук наявності товару по всіх Регіональних Управліннях (РУ) та складах України: об'єднує локальні бухгалтерські залишки (Remains) та міжрегіональний вільний товар (FreeStock). Використовується AI-шлюзом MCP.",
    dependencies=[Depends(get_current_telegram_user)],
)
@cached_endpoint()
async def search_national_stock(
    query: Optional[str] = Query(None, description="Частина назви товару (ILIKE)"),
    division: Optional[str] = Query(None, description="Фільтр за підрозділом / РУ (наприклад: 'Дніпровський', 'Київський', 'Вінницький', 'Харківський')"),
    warehouse: Optional[str] = Query(None, description="Фільтр за конкретним складом або населеним пунктом"),
    free_only: bool = Query(True, description="Показувати тільки товари з позитивним вільним залишком"),
    limit: int = Query(15, description="Максимальна кількість товарів (1-50)"),
):
    safe_limit = max(1, min(limit, 50))
    clean_query = query.strip() if query else None
    clean_div = division.strip() if division else None
    clean_wh = warehouse.strip() if warehouse else None

    # 1. Знаходимо підходящі товари в ProductGuide
    prod_query = ProductGuide.select()
    if clean_query:
        prod_query = prod_query.where(ProductGuide.product.ilike(f"%{clean_query}%"))
    products = await prod_query.limit(safe_limit * 3).run()
    if not products:
        return []

    product_ids = [p["id"] for p in products]

    # 2. Отримуємо локальні залишки з Remains
    rem_query = Remains.select().where(Remains.product.is_in(product_ids) & (Remains.buh > 0))
    remains_all = await rem_query.run()

    # 3. Отримуємо міжрегіональні залишки з FreeStock
    fs_query = FreeStock.select().where(FreeStock.product.is_in(product_ids) & (FreeStock.free_qty > 0))
    if clean_div:
        fs_query = fs_query.where(FreeStock.division.ilike(f"%{clean_div}%"))
    if clean_wh:
        fs_query = fs_query.where(FreeStock.warehouse.ilike(f"%{clean_wh}%"))
    free_stocks_all = await fs_query.run()

    # 4. Резерви підтверджених заявок (Tier 1 'затверджено')
    orders_reserves = await Submissions.select(
        Submissions.product.as_alias("product_id"),
        Sum(Submissions.different).as_alias("orders_q")
    ).where(
        Submissions.product.is_in(product_ids)
        & (Submissions.different > 0)
        & (Submissions.document_status == "затверджено")
    ).group_by(Submissions.product).run()
    orders_q_map = {r["product_id"]: float(r["orders_q"] or 0.0) for r in orders_reserves}

    # Групуємо локальні залишки по товарах
    rem_by_prod = defaultdict(list)
    for r in remains_all:
        wh_name = r.get("warehouse") or ""
        if clean_wh and clean_wh.lower() not in wh_name.lower():
            continue
        if clean_div and clean_div.lower() not in wh_name.lower():
            continue
        rem_by_prod[r["product"]].append(r)

    # Групуємо вільні залишки FreeStock по товарах
    fs_by_prod = defaultdict(list)
    for fs in free_stocks_all:
        fs_by_prod[fs["product"]].append(fs)

    results = []
    for p in products:
        p_id = p["id"]
        local_batches = rem_by_prod.get(p_id, [])
        regional_entries = fs_by_prod.get(p_id, [])

        local_buh = sum(float(b.get("buh") or 0.0) for b in local_batches)
        local_skl = sum(float(b.get("skl") or 0.0) for b in local_batches)
        orders_q = orders_q_map.get(p_id, 0.0)
        local_free = max(0.0, local_buh - orders_q)

        regional_free = sum(float(fs.get("free_qty") or 0.0) for fs in regional_entries)
        total_national_free = local_free + regional_free

        # Якщо фільтр по складу/підрозділу вказано і немає залишків — пропускаємо
        if (clean_div or clean_wh) and not local_batches and not regional_entries:
            continue

        if free_only and total_national_free <= 0.0:
            continue

        # Регіональне розбиття по підрозділах
        div_breakdown = defaultdict(list)
        for fs in regional_entries:
            d_name = fs.get("division") or "Інші підрозділи"
            div_breakdown[d_name].append({
                "warehouse": fs.get("warehouse"),
                "free_qty": round(float(fs.get("free_qty") or 0.0), 3),
            })

        regional_list = [
            {
                "division": d_name,
                "total_available": round(sum(w["free_qty"] for w in wh_list), 3),
                "warehouses": wh_list,
            }
            for d_name, wh_list in sorted(div_breakdown.items(), key=lambda x: x[0])
        ]

        # Локальні партії з розподіленим вільним залишком
        rem_alloc = local_free
        mapped_batches = []
        for b in local_batches:
            b_buh = float(b.get("buh") or 0.0)
            alloc_for_b = min(b_buh, rem_alloc)
            rem_alloc = max(0.0, rem_alloc - alloc_for_b)
            mapped_batches.append({
                "warehouse": b.get("warehouse"),
                "accounting_stock": round(b_buh, 3),
                "warehouse_stock": round(float(b.get("skl") or 0.0), 3),
                "free_stock": round(alloc_for_b, 3),
                "party_sign": b.get("party_sign"),
                "crop_year": b.get("crop_year"),
                "origin_country": b.get("origin_country"),
                "series": b.get("nomenclature_series"),
                "germination": b.get("germination"),
                "mtn": b.get("mtn"),
                "active_substance": b.get("active_substance"),
                "certificate": b.get("certificate"),
                "certificate_valid_until": b.get("certificate_end_date"),
                "weight": b.get("weight"),
            })

        results.append({
            "id": p_id,
            "product": p["product"],
            "line_of_business": p.get("line_of_business"),
            "parent_element": p.get("parent_element"),
            "total_local_accounting_stock": round(local_buh, 3),
            "total_local_warehouse_stock": round(local_skl, 3),
            "total_local_free_stock": round(local_free, 3),
            "total_reserved_orders": round(orders_q, 3),
            "total_regional_free_stock": round(regional_free, 3),
            "total_national_free_stock": round(total_national_free, 3),
            "local_batches": mapped_batches,
            "regional_stock": regional_list,
        })

        if len(results) >= safe_limit:
            break

    return results
