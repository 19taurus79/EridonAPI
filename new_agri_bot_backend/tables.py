from datetime import datetime

from piccolo.columns.defaults import TimestampNow
from piccolo.columns.defaults.timestamptz import TimestamptzNow
from piccolo.columns.readable import Readable
from piccolo.table import Table
from piccolo.columns import (
    Varchar,
    UUID,
    ForeignKey,
    Date,
    DoublePrecision,
    BigInt,
    Boolean,
    Timestamptz,
    Numeric,
    Integer,
    Timestamp,
    Text,
    Real,
    JSONB,
    OnDelete,
)


class ProductGuide(Table):
    id = UUID(primary_key=True)
    product = Varchar(null=False)
    line_of_business = Varchar(null=True)
    active_substance = Varchar(null=True)
    parent_element = Varchar(null=True)


#


class Remains(Table):
    id = UUID(primary_key=True)
    line_of_business = Varchar(null=False)
    warehouse = Varchar(null=True)
    parent_element = Varchar(null=True)
    nomenclature = Varchar(null=True)
    party_sign = Varchar(null=True)
    buying_season = Varchar(null=True)
    nomenclature_series = Varchar(null=True)
    mtn = Varchar(null=True)
    origin_country = Varchar(null=True)
    germination = Varchar(null=True)
    crop_year = Varchar(null=True)
    quantity_per_pallet = Varchar(null=True)
    active_substance = Varchar(null=True)
    certificate = Varchar(null=True)
    certificate_start_date = Varchar(null=True)
    certificate_end_date = Varchar(null=True)
    buh = DoublePrecision()
    skl = DoublePrecision()
    weight = Varchar(null=True)
    storage = DoublePrecision()
    product = ForeignKey(references=ProductGuide, index=True)


class Submissions(Table):
    id = UUID(primary_key=True)
    division = Varchar(null=True)
    manager = Varchar(null=True)
    company_group = Varchar(null=True)
    client = Varchar(null=True, index=True)
    contract_supplement = Varchar(null=True, index=True)
    parent_element = Varchar(null=True)
    manufacturer = Varchar(null=True)
    active_ingredient = Varchar(null=True)
    nomenclature = Varchar(null=True)
    party_sign = Varchar(null=True)
    buying_season = Varchar(null=True)
    line_of_business = Varchar(null=True)
    period = Varchar(null=True)
    shipping_warehouse = Varchar(null=True)
    document_status = Varchar(null=True)
    delivery_status = Varchar(null=True)
    shipping_address = Varchar(null=True)
    transport = Varchar(null=True)
    plan = DoublePrecision()
    fact = DoublePrecision()
    different = DoublePrecision()
    product = ForeignKey(references=ProductGuide, index=True)


class AvailableStock(Table):
    id = UUID(primary_key=True)
    nomenclature = Varchar(null=True)
    party_sign = Varchar(null=True)
    buying_season = Varchar(null=True)
    division = Varchar(null=True)
    line_of_business = Varchar(null=True)
    available = DoublePrecision()
    product = ForeignKey(references=ProductGuide, index=True)


class ProductUnderSubmissions(Table):
    id = UUID(primary_key=True)
    product = ForeignKey(references=ProductGuide, index=True)
    quantity = DoublePrecision()


class MovedData(Table):
    id = UUID(primary_key=True)
    product = Varchar()
    contract = Varchar(null=True)
    date = Date()
    line_of_business = Varchar()
    qt_order = DoublePrecision()
    qt_moved = DoublePrecision()
    party_sign = Varchar()
    period = Varchar()
    order = Varchar()
    product_id = Varchar(index=True)
    is_active = Boolean(default=True)


class MovedNot(Table):
    id = UUID(primary_key=True)
    product = Varchar()
    quantity = Varchar()
    contract = Varchar()
    note = Varchar()


class Payment(Table):
    id = UUID(primary_key=True)
    contract_supplement = Varchar()
    client = Varchar()
    contract_type = Varchar()
    order_status = Varchar()
    prepayment_amount = DoublePrecision()
    amount_of_credit = DoublePrecision()
    prepayment_percentage = DoublePrecision()
    loan_percentage = DoublePrecision()
    planned_amount = DoublePrecision()
    planned_amount_excluding_vat = DoublePrecision()
    actual_sale_amount = DoublePrecision()
    actual_payment_amount = DoublePrecision()


class Users(Table):
    telegram_id = BigInt(primary_key=True)
    username = Varchar()
    first_name = Varchar()
    last_name = Varchar()
    is_allowed = Boolean(default=False)
    is_guest = Boolean(default=False)
    registration_date = Timestamptz()
    last_activity_date = Timestamptz()
    is_admin = Boolean(default=False)
    full_name_for_orders = Varchar()
    status_message_id = Integer(null=True)

    @classmethod
    def get_readable(cls):
        return Readable(template="%s", columns=[cls.full_name_for_orders])


class ClientManagerGuide(Table):
    id = BigInt(primary_key=True)
    client = Varchar(required=True)
    manager = Varchar(required=True)

    class Meta:
        tablename = "client_manager_guide"


class ProductOnWarehouse(Table):
    id = UUID(primary_key=True)
    product = Varchar()
    line_of_business = Varchar()
    parent_element = Varchar(null=True)

    class Meta:
        tablename = "product_on_warehouse"
        managed = False


class AvStockProd(Table):
    id = BigInt(primary_key=True)
    product = Varchar()
    line_of_business = Varchar()

    class Meta:
        tablename = "av_stock_prod"
        managed = False


class ProductsForOrders(Table):
    id = BigInt(primary_key=True)
    product = Varchar()
    order_q = DoublePrecision()
    remain_q = DoublePrecision()
    enough = Boolean(default=False)

    class Meta:
        tablename = "products_for_orders"
        managed = False


class DetailsForOrders(Table):
    nomenclature = Varchar(null=True)
    party_sign = Varchar(null=True)
    buying_season = Varchar(null=True)
    different = DoublePrecision()
    client = Varchar(null=True)
    contract_supplement = Varchar(null=True)
    manager = Varchar(null=True)
    product = UUID(required=True)
    orders_q = Numeric()
    moved_q = Numeric()
    party = Varchar()
    buh = Numeric()
    skl = Numeric()
    shipping_warehouse = Varchar(null=True)
    id = UUID(required=True)
    qok = Varchar(length=2)

    class Meta:
        tablename = "details_for_orders"
        managed = False

class ValidFreeStock(Table):
    product = Varchar()
    division = Varchar()
    warehouse = Varchar()
    free_qty = DoublePrecision()
    buh_qty = DoublePrecision()
    skl_qty = DoublePrecision()

    class Meta:
        tablename = "valid_free_stock"
        managed = False



class Events(Table):
    id = UUID(primary_key=True)
    event_id = Varchar()
    event_creator = BigInt()
    event_creator_name = Varchar()
    event_status = Integer()
    event_who_changed_id = BigInt()
    event_who_changed_name = Varchar()
    start_event = Date()
    event = Varchar()
    created_at = Timestamptz(default=TimestamptzNow())
    updated_at = Timestamp(auto_update=datetime.now)


class Tasks(Table):
    id = UUID(primary_key=True)
    task_id = Varchar()
    task_creator = BigInt()
    task_creator_name = Varchar()
    task_status = Integer()
    task_who_changed_id = BigInt()
    task_who_changed_name = Varchar()
    task = Varchar()
    chat_id = BigInt()
    message_id = BigInt()
    created_at = Timestamptz(default=TimestamptzNow())
    updated_at = Timestamp(auto_update=datetime.now)


class FreeStock(Table):
    id = UUID(primary_key=True)
    product = ForeignKey(references=ProductGuide, index=True)
    division = Varchar()
    warehouse = Varchar()
    date_in_co = Varchar()
    line_of_business = Varchar()
    free_qty = DoublePrecision()
    buh_qty = DoublePrecision()
    skl_qty = DoublePrecision()


class AddressGuide(Table):
    id = Varchar(primary_key=True)
    level_1_id = ForeignKey(references="self", null=True)  # Область
    level_2_id = ForeignKey(references="self", null=True)  # Район
    level_3_id = ForeignKey(references="self", null=True)  # Громада
    level_4_id = ForeignKey(references="self", null=True)  # Населенный пункт
    level_5_id = ForeignKey(references="self", null=True)  # Район города
    category = Varchar()  # O, K, P, H, M, X, C, B
    name = Varchar()


class ClientAddress(Table):
    manager = Varchar()
    client = Varchar()
    region = Varchar()
    area = Varchar()
    commune = Varchar()
    city = Varchar()
    latitude = DoublePrecision()
    longitude = DoublePrecision()
    representative = Varchar()
    phone1 = Varchar()
    phone2 = Varchar()
    # Дані авто та водія за замовчуванням для самовивозу (забирає клієнт)
    default_car_make = Varchar(null=True)       # Марка авто (напр. MAN, DAF)
    default_car_number = Varchar(null=True)     # Держ. номер авто (напр. AX1234HP)
    default_trailer_number = Varchar(null=True) # Номер причепа (опціонально)
    default_driver = Varchar(null=True)         # ПІБ водія
    # Весогабаритные характеристики авто по умолчанию
    default_car_max_weight = Integer(null=True)     # Полная масса авто (кг)
    default_car_own_weight = Integer(null=True)     # Масса без нагрузки (кг)
    default_car_length = DoublePrecision(null=True) # Длина авто (м)
    default_car_width = DoublePrecision(null=True)  # Ширина авто (м)
    default_car_height = DoublePrecision(null=True) # Высота авто (м)
    default_np_data = JSONB(null=True)              # Дані Нової Пошти за замовчуванням


# Таблица доставок
class Deliveries(Table):
    client = Varchar(length=255)
    manager = Varchar(length=255, null=True)
    address = Text(null=True)
    contact = Varchar(length=255, null=True)
    phone = Varchar(length=50, null=True)
    delivery_date = Date(null=True)
    comment = Text(null=True)
    total_weight = Real(null=True)
    is_custom_address = Boolean(default=False)
    latitude = Real(null=True)
    longitude = Real(null=True)
    created_by = BigInt(null=True)
    status = Varchar(length=50, default="Створено")
    previous_status = Varchar(length=50, null=True)
    created_at = Timestamp(default=TimestampNow())
    calendar_id = Varchar(null=True)
    ttn = Varchar(length=255, null=True)
    is_received = Boolean(default=False, index=True)
    received_at = Timestamp(null=True)
    np_status = Varchar(length=255, null=True)
    np_status_code = Varchar(length=10, null=True)
    target_warehouse = Varchar(length=255, null=True)
    is_accountant_sent = Boolean(default=False)
    accountant_sent_at = Timestamp(null=True)
    accountant_name = Varchar(length=255, null=True)


# Таблица товаров в доставке
class DeliveryItems(Table):
    delivery = ForeignKey(references=Deliveries, on_delete=OnDelete.cascade, index=True)
    order_ref = Varchar(length=255, null=True)
    product = Varchar(length=255)
    quantity = Real()
    party = Varchar(length=255, null=True)
    party_quantity = Real(null=True)
    warehouse = Varchar(length=255, null=True)
    line_of_business = Varchar(length=255, null=True)


class OrderComments(Table):
    comment_type = Varchar(length=10)
    order_ref = Varchar(length=255, index=True)
    product_id = UUID()
    product_name = Varchar(length=255)
    comment_text = Text()
    created_by = BigInt()
    created_by_name = Varchar(length=100)
    created_at = Timestamp(default=TimestampNow())
    updated_at = Timestamp(auto_update=datetime.now)


class OrderChatMessage(Table):
    """Повідомлення чату для заявок"""

    id = UUID(primary_key=True)
    order_ref = Varchar(length=50, required=True, index=True)
    user_id = BigInt(required=True, index=True)
    user_name = Varchar(length=255, required=True)
    message_text = Text(required=True)
    created_at = Timestamptz(auto_now_add=True)
    updated_at = Timestamptz(auto_now=True)
    is_edited = Boolean(default=False)
    reply_to_message_id = ForeignKey(references="self", on_delete=OnDelete.set_null, null=True)

    @classmethod
    def get_readable(cls):
        return Readable(template="%s", columns=[cls.message_text])

class DeliveryNotifications(Table):
    """Таблиця для відстеження повідомлень в Telegram для видалення"""
    delivery_id = BigInt(index=True)
    telegram_id = BigInt()
    message_id = BigInt()
    event_type = Varchar(length=50) # 'created', 'in_work', etc.
    created_at = Timestamp(default=TimestampNow())
class ScheduledDeletions(Table):
    """Таблиця для запланованого видалення будь-яких повідомлень"""
    chat_id = BigInt()
    message_id = BigInt()
    delete_at = Timestamp()
    created_at = Timestamp(default=TimestampNow())


class DeliveryReminders(Table):
    """Таблиця для нагадувань по доставках (наприклад, перевірка переміщень Нової Пошти)"""
    delivery_id = BigInt(index=True)
    telegram_id = BigInt(index=True)
    reminder_type = Varchar(length=50, default="np_movement_check")
    remind_at = Timestamp()
    message_id = BigInt(null=True)
    status = Varchar(length=20, default="pending")  # 'pending', 'sent', 'done', 'cancelled'
    created_at = Timestamp(default=TimestampNow())
    updated_at = Timestamp(auto_update=datetime.now)


class ValidWarehouseAdmin(Table):
    """Таблиця для валідних складів (Налаштування)"""
    id = UUID(primary_key=True)
    name = Varchar(length=255, unique=True, required=True)
    is_active = Boolean(default=True)

    @classmethod
    def get_readable(cls):
        return Readable(template="%s", columns=[cls.name])


class Accountants(Table):
    """Таблиця бухгалтерів"""
    id = UUID(primary_key=True)
    name = Varchar(length=255, required=True)
    email = Varchar(length=255, null=True)
    telegram_id = BigInt(null=True)
    telegram_username = Varchar(length=100, null=True)
    phone = Varchar(length=50, null=True)
    is_active = Boolean(default=True)
    is_default = Boolean(default=False)

    @classmethod
    def get_readable(cls):
        return Readable(template="%s", columns=[cls.name])


class ManagerAccountantGuide(Table):
    """Таблиця прив'язки менеджерів до бухгалтерів"""
    id = UUID(primary_key=True)
    manager = ForeignKey(references=Users, on_delete=OnDelete.cascade)
    accountant = ForeignKey(references=Accountants, on_delete=OnDelete.cascade)

    @classmethod
    def get_readable(cls):
        return Readable(template="%s -> %s", columns=[cls.manager.full_name_for_orders, cls.accountant.name])



class UserOAuthLink(Table):
    """Таблиця зв'язування зовнішньої OAuth-ідентичності (ChatGPT / MCP) з користувачем Eridon."""
    id = UUID(primary_key=True)
    telegram_id = BigInt(index=True, required=True)
    oauth_sub = Varchar(length=255, index=True, required=True)
    issuer = Varchar(length=255, required=True)
    created_at = Timestamptz(default=TimestamptzNow())
    revoked_at = Timestamptz(null=True)
    is_active = Boolean(default=True)

    class Meta:
        tablename = "user_oauth_links"

    @classmethod
    def get_readable(cls):
        return Readable(template="%s <-> %s", columns=[cls.telegram_id, cls.oauth_sub])


class DeliveryChatMessage(Table):
    """Повідомлення чату та системні події у контексті заявки на доставку"""

    id = UUID(primary_key=True)
    delivery = ForeignKey(references=Deliveries, on_delete=OnDelete.cascade, index=True)
    event_type = Varchar(length=30, default="message")
    source = Varchar(length=20, default="web")
    author_telegram_id = BigInt(null=True, index=True)
    author_name = Varchar(length=255, required=True)
    author_role = Varchar(length=50, default="Користувач")
    message_text = Text(required=True)
    reply_to_message_id = ForeignKey(references="self", on_delete=OnDelete.set_null, null=True)
    telegram_delivery_status = Varchar(length=20, default="saved")
    telegram_error = Text(null=True)
    is_edited = Boolean(default=False)
    created_at = Timestamptz(default=TimestamptzNow())
    updated_at = Timestamptz(default=TimestamptzNow())

    @classmethod
    def get_readable(cls):
        return Readable(template="%s", columns=[cls.message_text])


class DeliveryTelegramLink(Table):
    """Зв'язок Telegram message_id із заявкою на доставку для маршрутизації Reply"""

    id = UUID(primary_key=True)
    delivery = ForeignKey(references=Deliveries, on_delete=OnDelete.cascade, index=True)
    chat_message = ForeignKey(references=DeliveryChatMessage, on_delete=OnDelete.cascade, null=True)
    tg_chat_id = BigInt(index=True, required=True)
    tg_message_id = BigInt(index=True, required=True)
    created_at = Timestamptz(default=TimestamptzNow())


class DeliveryChatRead(Table):
    """Час останнього прочитання чату доставки конкретним користувачем"""

    id = UUID(primary_key=True)
    delivery = ForeignKey(references=Deliveries, on_delete=OnDelete.cascade, index=True)
    user_telegram_id = BigInt(index=True, required=True)
    last_read_at = Timestamptz(default=TimestamptzNow())


class TelegramReplySession(Table):
    """Активна сесія відповіді менеджера або логіста у Telegram-боті для конкретної доставки"""

    telegram_id = BigInt(primary_key=True)
    delivery = ForeignKey(references=Deliveries, on_delete=OnDelete.cascade)
    reply_to_message_id = UUID(null=True)
    expires_at = Timestamptz(required=True)
    updated_at = Timestamptz(default=TimestamptzNow())


class SchedulerJobConfig(Table):
    """Гнучка конфігурація завдань планувальника сповіщень (редагується в Piccolo Admin)."""

    id = UUID(primary_key=True)
    job_key = Varchar(length=100, unique=True, required=True, index=True)
    name = Varchar(length=255, required=True)
    description = Text(default="", null=True)
    is_enabled = Boolean(default=True)
    trigger_type = Varchar(length=20, default="cron", required=True)
    days_of_week = Varchar(length=50, default="mon-fri", null=True)
    hour = Varchar(length=50, default="", null=True)
    minute = Varchar(length=50, default="0", null=True)
    interval_minutes = Integer(null=True)
    recipients_mode = Varchar(length=30, default="default", null=True)
    custom_recipient_ids = JSONB(default=[], null=True)
    extra_params = JSONB(default={}, null=True)
    paused_until = Timestamptz(null=True)
    updated_at = Timestamptz(default=TimestamptzNow())

    class Meta:
        tablename = "scheduler_job_config"

    @classmethod
    def get_readable(cls):
        return Readable(template="%s", columns=[cls.name])


class UserNotificationPreference(Table):
    """Персональні налаштування сповіщень користувача (відключення окремих типів)."""

    id = UUID(primary_key=True)
    telegram_id = BigInt(index=True, required=True)
    notification_type = Varchar(length=60, index=True, required=True)
    is_enabled = Boolean(default=True)
    muted_until = Timestamptz(null=True)
    updated_at = Timestamptz(default=TimestamptzNow())

    class Meta:
        tablename = "user_notification_preference"

    @classmethod
    def get_readable(cls):
        return Readable(template="%s (%s)", columns=[cls.telegram_id, cls.notification_type])


class AccountantSheet(Table):
    """Інтерактивна відомість для бухгалтера з унікальним токеном доступу."""

    id = UUID(primary_key=True)
    token = Varchar(length=64, unique=True, required=True, index=True)
    delivery_ids = JSONB(default=[])
    status = Varchar(length=30, default="sent")
    delivery_type = Varchar(length=100, default="", null=True)
    delivery_date = Varchar(length=50, default="", null=True)
    ttn = Varchar(length=255, default="", null=True)
    accountant_name = Varchar(length=255, default="", null=True)
    comment = Text(default="", null=True)
    question_text = Text(default="", null=True)
    orders_snapshot = JSONB(default=[])
    checked_keys = JSONB(default=[])
    updated_after_sent = Boolean(default=False)
    sent_at = Timestamptz(default=TimestamptzNow())
    updated_at = Timestamptz(default=TimestamptzNow())
    completed_at = Timestamptz(null=True)

    class Meta:
        tablename = "accountant_sheet"

    @classmethod
    def get_readable(cls):
        return Readable(template="%s (%s)", columns=[cls.token, cls.status])


