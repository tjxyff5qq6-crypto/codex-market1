
import os
import logging
import asyncio
import asyncpg
import aiohttp
import re
from html import unescape
import time
from datetime import datetime, timezone, timedelta
import json
import resource
import hmac
import hashlib
import secrets
import base64
from cryptography.fernet import Fernet, InvalidToken
from urllib.parse import parse_qsl, quote


from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart, Command
from aiogram.exceptions import TelegramBadRequest
from aiogram.dispatcher.event.bases import SkipHandler

from aiogram.types import (
    Message, CallbackQuery, Update, WebAppInfo, MenuButtonWebApp, ChatMemberUpdated,
    InlineKeyboardMarkup, InlineKeyboardButton,
    LabeledPrice, PreCheckoutQuery, BufferedInputFile
)


logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.environ["BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
_ADMIN_ID_VALUES = [x.strip() for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()]
OWNER_ADMIN_ID = int(_ADMIN_ID_VALUES[0]) if _ADMIN_ID_VALUES else None
ADMIN_IDS = {int(x) for x in _ADMIN_ID_VALUES}
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
PUBLIC_URL = os.environ["PUBLIC_URL"].rstrip("/")
PR_CHANNEL_ID = os.getenv("PR_CHANNEL_ID", "@DIGITAL_AI77").strip() or "@DIGITAL_AI77"
PORT = int(os.getenv("PORT", "10000"))
TOPUP_CARD_NUMBER = os.getenv("TOPUP_CARD_NUMBER", "").strip()
TOPUP_RECIPIENT_NAME = os.getenv("TOPUP_RECIPIENT_NAME", "").strip()
TOPUP_BANK_NAME = os.getenv("TOPUP_BANK_NAME", "Альфа-Банк").strip() or "Альфа-Банк"
DB_POOL_MIN_SIZE = int(os.getenv("DB_POOL_MIN_SIZE", "1"))
DB_POOL_MAX_SIZE = int(os.getenv("DB_POOL_MAX_SIZE", "10"))
DB_COMMAND_TIMEOUT = float(os.getenv("DB_COMMAND_TIMEOUT", "30"))
if DB_POOL_MIN_SIZE < 1 or DB_POOL_MAX_SIZE < DB_POOL_MIN_SIZE:
    raise RuntimeError("Invalid DB pool size configuration")

bot = Bot(BOT_TOKEN)
dp = Dispatcher()
pool = None
BOT_USERNAME = None
broadcast_tasks = set()
PROCESS_STARTED_AT = time.time()
LAST_CPU_SAMPLE = None
EVENT_LOOP_LAG_MS = 0.0
PERFORMANCE_MONITOR_TASK = None
PR_SCHEDULER_TASK = None


def read_process_memory_mb():
    try:
        with open('/proc/self/status', 'r', encoding='utf-8') as status_file:
            for line in status_file:
                if line.startswith('VmRSS:'):
                    return round(int(line.split()[1]) / 1024, 1)
    except (OSError, ValueError, IndexError):
        pass
    return None


def read_system_memory():
    # Prefer the container's cgroup limit, which is more useful than host RAM on Render.
    for current_path, limit_path in (
        ('/sys/fs/cgroup/memory.current', '/sys/fs/cgroup/memory.max'),
        ('/sys/fs/cgroup/memory/memory.usage_in_bytes',
         '/sys/fs/cgroup/memory/memory.limit_in_bytes')
    ):
        try:
            with open(current_path, 'r', encoding='utf-8') as current_file:
                used = int(current_file.read().strip())
            with open(limit_path, 'r', encoding='utf-8') as limit_file:
                raw_limit = limit_file.read().strip()
            if raw_limit != 'max':
                total = int(raw_limit)
                if 0 < total < 10**15:
                    return {'total_mb': round(total / 1048576),
                            'used_mb': round(used / 1048576),
                            'used_percent': round(min(100, used / total * 100), 1)}
        except (OSError, ValueError):
            continue
    return None


async def monitor_event_loop():
    global EVENT_LOOP_LAG_MS
    loop = asyncio.get_running_loop()
    while True:
        expected = loop.time() + 1.0
        await asyncio.sleep(1.0)
        EVENT_LOOP_LAG_MS = round(max(0.0, loop.time() - expected) * 1000, 1)


def token_cipher():
    secret = os.getenv('TOKEN_ENCRYPTION_KEY', '')
    if not secret:
        raise RuntimeError('TOKEN_ENCRYPTION_KEY is not configured')
    derived = base64.urlsafe_b64encode(hashlib.sha256(secret.encode('utf-8')).digest())
    return Fernet(derived)


async def audit_admin_action(admin_id: int, action: str, details: str = ''):
    async with pool.acquire() as conn:
        await conn.execute(
            'INSERT INTO admin_audit_log (admin_id, action, details) VALUES ($1, $2, $3)',
            admin_id, action[:100], details[:1000]
        )


async def fulfill_paid_order(order_id: int):
    """Allocate stock or deliver the digital product exactly after payment."""
    async with pool.acquire() as conn:
        digital_order = await conn.fetchrow(
            "SELECT id,user_id,product_key,product_name,total_amount,paid_at,status FROM store_orders WHERE id=$1",
            order_id
        )
    if not digital_order or not digital_order["paid_at"]:
        return False
    if digital_order["product_key"] in DIGITAL_PRODUCTS:
        if digital_order["status"] == "done":
            return True
        async with pool.acquire() as conn:
            product_file_id = await conn.fetchval(
                "SELECT file_id FROM digital_product_files WHERE product_key=$1",
                digital_order["product_key"]
            )
        if not product_file_id:
            async with pool.acquire() as conn:
                await conn.execute("UPDATE store_orders SET status='processing',updated_at=NOW() WHERE id=$1", order_id)
            await notify_admins(f"⚠️ Для товара {digital_order['product_key']} не загружен PDF. Отправьте файл с подписью /setpdf {digital_order['product_key']}.")
            return False
        try:
            user_id = int(digital_order["user_id"])
            await bot.send_document(
                user_id, product_file_id,
                caption=f"✅ Оплата подтверждена!\n\n{digital_order['product_name']}\nЗаказ №{order_id}\n\nСпасибо за покупку DIGITAL AI."
            )
            async with pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute("UPDATE store_orders SET status='done',delivery_note='PDF автоматически отправлен в Telegram',updated_at=NOW() WHERE id=$1", order_id)
                    await conn.execute("INSERT INTO store_order_status_history(order_id,status) VALUES($1,'done')", order_id)
                    await reward_referrer(conn, user_id, order_id)
                    await award_loyalty_for_order(conn, user_id, order_id, int(digital_order["total_amount"] or 0))
                    await conn.execute("INSERT INTO user_notifications(user_id,title,body) VALUES($1,$2,$3)", user_id, "📘 Цифровой товар выдан", f"{digital_order['product_name']} отправлен в Telegram.")
            return True
        except Exception:
            logging.exception("Digital PDF delivery failed for order %s", order_id)
            await notify_admins(f"⚠️ Не удалось отправить PDF по заказу №{order_id}. Проверьте файл товара.")
            return False

    payload = None
    user_id = None
    shortage = False
    async with pool.acquire() as conn:
        async with conn.transaction():
            order = await conn.fetchrow(
                "SELECT id, user_id, product_key, product_name, quantity, total_amount, paid_at, status "
                "FROM store_orders WHERE id=$1 FOR UPDATE", order_id
            )
            if not order or not order['paid_at']:
                return False
            if order['product_key'] == 'vip_7d':
                await conn.execute(
                    "INSERT INTO user_profiles(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING",
                    int(order['user_id'])
                )
                activation = await conn.fetchval("""
                    INSERT INTO vip_order_activations(order_id, user_id, vip_until)
                    VALUES($1, $2, NOW() + INTERVAL '7 days')
                    ON CONFLICT(order_id) DO NOTHING
                    RETURNING order_id
                """, order_id, int(order['user_id']))
                if activation:
                    vip_until = await conn.fetchval("""
                        UPDATE user_profiles
                        SET vip_until=GREATEST(COALESCE(vip_until,NOW()),NOW()) + INTERVAL '7 days'
                        WHERE user_id=$1 RETURNING vip_until
                    """, int(order['user_id']))
                    await conn.execute(
                        "UPDATE vip_order_activations SET vip_until=$2 WHERE order_id=$1",
                        order_id, vip_until
                    )
                    await conn.execute("""
                        UPDATE store_orders SET status='done',
                            delivery_note='VIP-аккаунт активирован на 7 дней',
                            updated_at=NOW() WHERE id=$1
                    """, order_id)
                    await conn.execute("""
                        INSERT INTO store_order_status_history(order_id,status)
                        VALUES($1,'done')
                    """, order_id)
                    await conn.execute("""
                        INSERT INTO user_notifications(user_id,title,body)
                        VALUES($1,'👑 VIP-аккаунт активирован',$2)
                    """, int(order['user_id']),
                        f"VIP-аккаунт активирован до {vip_until:%d.%m.%Y %H:%M UTC}.")
                return True
            if order['product_key'] != 'codex':
                return False
            existing = await conn.fetchrow(
                "SELECT delivery_status FROM order_deliveries WHERE order_id=$1", order_id
            )
            if existing:
                return existing['delivery_status'] == 'sent'
            required = int(order['quantity'])
            # Reuse tokens reserved by an earlier interrupted attempt.
            reserved = await conn.fetch(
                "SELECT id, token_ciphertext FROM codex_tokens "
                "WHERE reserved_order_id=$1 AND status='delivered' ORDER BY id FOR UPDATE",
                order_id
            )
            remaining = max(0, required - len(reserved))
            available = []
            if remaining:
                available = await conn.fetch(
                    "SELECT id, token_ciphertext FROM codex_tokens "
                    "WHERE status='available' ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED",
                    remaining
                )
            tokens = list(reserved) + list(available)
            if len(tokens) < required:
                shortage = True
                await conn.execute(
                    "UPDATE store_orders SET status='processing', updated_at=NOW() WHERE id=$1",
                    order_id
                )
            else:
                tokens = tokens[:required]
                cipher = token_cipher()
                values = [cipher.decrypt(row['token_ciphertext'].encode()).decode() for row in tokens]
                payload = "\n".join(values)
                user_id = int(order['user_id'])
                if available:
                    await conn.execute(
                        "UPDATE codex_tokens SET status='delivered', reserved_order_id=$1, delivered_at=NOW() "
                        "WHERE id = ANY($2::bigint[]) AND status='available'",
                        order_id, [int(row['id']) for row in available[:remaining]]
                    )
                encrypted_payload = cipher.encrypt(payload.encode()).decode()
                await conn.execute(
                    "INSERT INTO order_deliveries (order_id, user_id, encrypted_payload, delivery_status) "
                    "VALUES ($1, $2, $3, 'sending')", order_id, user_id, encrypted_payload
                )
    if shortage:
        await notify_admins(
            f'⚠️ Недостаточно токенов для автовыдачи заказа №{order_id}. '
            'Заказ оплачен и ожидает пополнения склада.'
        )
        return False
    try:
        await bot.send_message(
            user_id,
            f'✅ Оплата подтверждена. Токены Codex для заказа №{order_id}:\n\n'
            f'<code>{payload}</code>',
            parse_mode='HTML'
        )
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "UPDATE order_deliveries SET delivery_status='sent', delivered_at=NOW() WHERE order_id=$1",
                    order_id
                )
                await conn.execute(
                    "UPDATE store_orders SET status='done', delivery_note='Автоматическая выдача выполнена', updated_at=NOW() WHERE id=$1",
                    order_id
                )
                await conn.execute(
                    "INSERT INTO store_order_status_history (order_id, status) VALUES ($1, 'done')",
                    order_id
                )
                await reward_referrer(conn, user_id, order_id)
                await award_loyalty_for_order(conn, user_id, order_id, int(order['total_amount'] or 0))
                await conn.execute(
                    "INSERT INTO user_notifications (user_id, title, body) VALUES ($1, $2, $3)",
                    user_id, '✅ Токены выданы', f'Токены по заказу №{order_id} отправлены в Telegram.'
                )
        return True
    except Exception:
        logging.exception('Codex auto-delivery failed for order %s', order_id)
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE order_deliveries SET delivery_status='failed' WHERE order_id=$1",
                order_id
            )
        await notify_admins(
            f'⚠️ Не удалось отправить токены по заказу №{order_id}. '
            'Выдача сохранена в зашифрованном виде; требуется проверка администратора.'
        )
        return False


async def safe_callback_answer(callback: CallbackQuery, *args, **kwargs):
    """Answer a callback without crashing the webhook if Telegram has expired it."""
    try:
        await callback.answer(*args, **kwargs)
    except TelegramBadRequest as exc:
        if "query is too old" in str(exc).lower() or "query id is invalid" in str(exc).lower():
            logging.warning("Expired callback query ignored: %s", exc)
            return
        raise


async def safe_edit_text(message: Message, *args, **kwargs):
    """Ignore Telegram's harmless error when the message already has this exact content."""
    try:
        return await message.edit_text(*args, **kwargs)
    except TelegramBadRequest as exc:
        if "message is not modified" in str(exc).lower():
            logging.info("Message edit skipped: content and markup are unchanged")
            return None
        raise




PRODUCTS = {
    "codex": {
        "name": "Codex GPT-6.2 • CODEX • API",
        "price": 150,
        "rub_price": 150,
        "min_quantity": 5,
        "image": "images/codex.png",
        "description": (
            "🚀 Доступ к Codex через API.\n\n"
            "💰 Цена: 150 ₽ за 1 штуку\n"
            "📦 Минимальный заказ: 5 штук\n"
            "🧾 Минимальная сумма: 750 ₽\n\n"
            "✨ Выберите необходимое количество."
        )
    }
}

 


DIGITAL_PASS_REWARDS = {
 "free": [
  {"type":"coins","amount":15,"icon":"🪙","label":"15 бонусных монет"},{"type":"promo","amount":5,"icon":"🎟️","label":"Промокод −5%"},{"type":"coins","amount":20,"icon":"🪙","label":"20 бонусных монет"},{"type":"rubles","amount":5,"icon":"💰","label":"5 ₽ на баланс"},{"type":"promo","amount":5,"icon":"🎟️","label":"Промокод −5%"},{"type":"coins","amount":25,"icon":"🪙","label":"25 бонусных монет"},{"type":"rubles","amount":10,"icon":"💰","label":"10 ₽ на баланс"},{"type":"promo","amount":10,"icon":"🎟️","label":"Промокод −10%"},{"type":"coins","amount":30,"icon":"🪙","label":"30 бонусных монет"},{"type":"product","product_key":"prompt_starter","icon":"📘","label":"PROMPT STARTER"},{"type":"coins","amount":35,"icon":"🪙","label":"35 бонусных монет"},{"type":"rubles","amount":10,"icon":"💰","label":"10 ₽ на баланс"},{"type":"promo","amount":10,"icon":"🎟️","label":"Промокод −10%"},{"type":"coins","amount":40,"icon":"🪙","label":"40 бонусных монет"},{"type":"rubles","amount":15,"icon":"💰","label":"15 ₽ на баланс"},{"type":"promo","amount":10,"icon":"🎟️","label":"Промокод −10%"},{"type":"coins","amount":45,"icon":"🪙","label":"45 бонусных монет"},{"type":"promo","amount":15,"icon":"🎟️","label":"Промокод −15%"},{"type":"rubles","amount":20,"icon":"💰","label":"20 ₽ на баланс"},{"type":"product","product_key":"codex_master","icon":"💻","label":"CODEX MASTER"},{"type":"coins","amount":50,"icon":"🪙","label":"50 бонусных монет"},{"type":"promo","amount":15,"icon":"🎟️","label":"Промокод −15%"},{"type":"rubles","amount":20,"icon":"💰","label":"20 ₽ на баланс"},{"type":"coins","amount":60,"icon":"🪙","label":"60 бонусных монет"},{"type":"promo","amount":15,"icon":"🎟️","label":"Промокод −15%"},{"type":"rubles","amount":25,"icon":"💰","label":"25 ₽ на баланс"},{"type":"coins","amount":75,"icon":"🪙","label":"75 бонусных монет"},{"type":"promo","amount":20,"icon":"🎟️","label":"Промокод −20%"},{"type":"rubles","amount":30,"icon":"💰","label":"30 ₽ на баланс"},{"type":"product","product_key":"ai_ultimate","icon":"✨","label":"AI ULTIMATE"}
 ],
 "premium": [
  {"type":"coins","amount":50,"icon":"🪙","label":"50 бонусных монет"},{"type":"promo","amount":15,"icon":"🎟️","label":"Промокод −15%"},{"type":"rubles","amount":20,"icon":"💰","label":"20 ₽ на баланс"},{"type":"coins","amount":75,"icon":"🪙","label":"75 бонусных монет"},{"type":"product","product_key":"prompt_starter","icon":"📘","label":"PROMPT STARTER"},{"type":"promo","amount":20,"icon":"🎟️","label":"Промокод −20%"},{"type":"rubles","amount":30,"icon":"💰","label":"30 ₽ на баланс"},{"type":"coins","amount":100,"icon":"🪙","label":"100 бонусных монет"},{"type":"promo","amount":20,"icon":"🎟️","label":"Промокод −20%"},{"type":"product","product_key":"codex_master","icon":"💻","label":"CODEX MASTER"},{"type":"rubles","amount":40,"icon":"💰","label":"40 ₽ на баланс"},{"type":"coins","amount":125,"icon":"🪙","label":"125 бонусных монет"},{"type":"promo","amount":25,"icon":"🎟️","label":"Промокод −25%"},{"type":"product","product_key":"prompt_starter","icon":"📘","label":"PROMPT STARTER"},{"type":"rubles","amount":50,"icon":"💰","label":"50 ₽ на баланс"},{"type":"coins","amount":150,"icon":"🪙","label":"150 бонусных монет"},{"type":"promo","amount":30,"icon":"🎟️","label":"Промокод −30%"},{"type":"product","product_key":"codex_master","icon":"💻","label":"CODEX MASTER"},{"type":"rubles","amount":60,"icon":"💰","label":"60 ₽ на баланс"},{"type":"product","product_key":"ai_ultimate","icon":"✨","label":"AI ULTIMATE"},{"type":"coins","amount":175,"icon":"🪙","label":"175 бонусных монет"},{"type":"promo","amount":35,"icon":"🎟️","label":"Промокод −35%"},{"type":"rubles","amount":75,"icon":"💰","label":"75 ₽ на баланс"},{"type":"product","product_key":"prompt_starter","icon":"📘","label":"PROMPT STARTER"},{"type":"coins","amount":200,"icon":"🪙","label":"200 бонусных монет"},{"type":"promo","amount":40,"icon":"🎟️","label":"Промокод −40%"},{"type":"rubles","amount":100,"icon":"💰","label":"100 ₽ на баланс"},{"type":"product","product_key":"codex_master","icon":"💻","label":"CODEX MASTER"},{"type":"promo","amount":50,"icon":"🎟️","label":"Промокод −50%"},{"type":"product","product_key":"ai_ultimate","icon":"✨","label":"AI ULTIMATE"}
 ]
}

DIGITAL_PRODUCTS = {
    "prompt_starter": {"name": "PROMPT STARTER — 30 промптов", "price": 99},
    "codex_master": {"name": "CODEX MASTER — 50 промптов", "price": 149},
    "ai_ultimate": {"name": "AI ULTIMATE — 100 промптов", "price": 199}
}


STATUSES = {

    "new": "Новый",
    "paid": "Оплачен",
    "processing": "В обработке",
    "ready": "Готов",
    "done": "Выполнен",
    "cancelled": "Отменён"
}




def main_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="🎄 Открыть DIGITAL AI",
            web_app=WebAppInfo(url=f"{PUBLIC_URL}/app")
        )],
        [InlineKeyboardButton(
            text="💬 Связаться с поддержкой",
            callback_data="support"
        )],
        [InlineKeyboardButton(
            text="ℹ️ Помощь",
            callback_data="help"
        )]
    ])



def back_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="⬅️ Главное меню",
            callback_data="home"
        )]
    ])


def catalog_keyboard():
    buttons = []

    for key, item in PRODUCTS.items():
        buttons.append([
            InlineKeyboardButton(
                text=item["name"],
                callback_data=f"product:{key}"
            )
        ])

    buttons.append([
        InlineKeyboardButton(
            text="⬅️ Назад",
            callback_data="home"
        )
    ])

    return InlineKeyboardMarkup(inline_keyboard=buttons)


def admin_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(
                text="🔄 Обновить статистику",
                callback_data="admin_refresh"
            )
        ],
        [
            InlineKeyboardButton(
                text="📦 Заказы",
                callback_data="admin_orders"
            ),
            InlineKeyboardButton(
                text="🆕 Новые",
                callback_data="admin_new_orders"
            )
        ],
        [
            InlineKeyboardButton(
                text="📋 Остальные",
                callback_data="admin_other_orders"
            ),
            InlineKeyboardButton(
                text="🧾 Чеки",
                callback_data="admin_receipts"
            )
        ],
        [
            InlineKeyboardButton(
                text="📊 Статистика",
                callback_data="admin_stats"
            ),
            InlineKeyboardButton(
                text="💰 Финансы",
                callback_data="admin_finance"
            )
        ],
        [
            InlineKeyboardButton(
                text="⭐ Отзывы",
                callback_data="admin_reviews"
            ),
            InlineKeyboardButton(
                text="⚙️ Настройки",
                callback_data="admin_settings"
            )
        ],
        [
            InlineKeyboardButton(
                text="💾 Резервные копии",
                callback_data="admin_backup"
            )
        ],
        [
            InlineKeyboardButton(
                text="🎟 Промокоды",
                callback_data="admin_promos"
            )
        ],
        [InlineKeyboardButton(text="📈 Аналитика PRO", callback_data="admin_analytics"), InlineKeyboardButton(text="📦 Остатки", callback_data="admin_inventory")],
        [InlineKeyboardButton(text="🔐 Загрузить токены", callback_data="admin_tokens_import")],
        [InlineKeyboardButton(text="🔔 Центр уведомлений", callback_data="admin_notifications")]
    ])



async def admin_dashboard_text():
    async with pool.acquire() as conn:
        stats = await conn.fetchrow("""
            SELECT
                (SELECT COUNT(*) FROM store_orders WHERE status='new') AS new_orders,
                (SELECT COUNT(*) FROM store_orders WHERE status='processing') AS processing_orders,
                (SELECT COUNT(*) FROM store_orders WHERE status='done') AS completed_orders,
                (SELECT COUNT(*) FROM store_orders) AS total_orders,
                (SELECT COALESCE(SUM(total_amount),0) FROM store_orders
                 WHERE paid_at IS NOT NULL) AS revenue,
                (SELECT COUNT(*) FROM store_orders
                 WHERE status='new' AND payment_method='bank'
                   AND receipt_file_id IS NOT NULL) AS pending_receipts,
                (SELECT COALESCE(SUM(total_amount),0) FROM store_orders
                 WHERE paid_at >= CURRENT_DATE) AS today_revenue
        """)
        new_orders = stats["new_orders"]
        processing_orders = stats["processing_orders"]
        completed_orders = stats["completed_orders"]
        total_orders = stats["total_orders"]
        revenue = stats["revenue"]
        pending_receipts = stats["pending_receipts"]
        today_revenue = stats["today_revenue"]

    revenue_text = f"{revenue:,.0f}".replace(",", " ")
    today_revenue_text = f"{int(today_revenue or 0):,}".replace(",", " ")

    return (
        "🚀 DIGITAL AI | АДМИН-ПАНЕЛЬ\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "📊 ТЕКУЩАЯ СТАТИСТИКА\n\n"
        f"🆕 Новые заказы: {new_orders}\n"
        f"⏳ В обработке: {processing_orders}\n"
        f"✅ Выполненные: {completed_orders}\n"
        f"📦 Всего заказов: {total_orders}\n"
        f"💰 Получено оплат: {revenue_text} ₽\n"
        f"🧾 Чеки ожидают проверки: {pending_receipts}\n"
        f"📅 Выручка сегодня: {today_revenue_text} ₽\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "Выберите нужный раздел:"
    )


async def init_db():
    global pool
    init_started = time.monotonic()

    stage_started = time.monotonic()
    pool = await asyncpg.create_pool(
        DATABASE_URL,
        min_size=DB_POOL_MIN_SIZE,
        max_size=DB_POOL_MAX_SIZE,
        command_timeout=DB_COMMAND_TIMEOUT,
        max_inactive_connection_lifetime=300
    )
    logging.info("DB_INIT: create_pool завершён за %.2f сек.",
                 time.monotonic() - stage_started)

    stage_started = time.monotonic()
    async with pool.acquire() as conn:
        logging.info("DB_INIT: получение соединения завершено за %.2f сек.",
                     time.monotonic() - stage_started)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)

        async with conn.transaction():
            # Защищаем миграцию от параллельного запуска нескольких экземпляров.
            await conn.execute("SELECT pg_advisory_xact_lock(731904261)")
            current_schema_version = await conn.fetchval(
                "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"
            )

            if current_schema_version < 1:
                schema_started = time.monotonic()
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS admin_users (
                        user_id BIGINT PRIMARY KEY,
                        role TEXT NOT NULL DEFAULT 'admin' CHECK (role IN ('owner','admin')),
                        added_by BIGINT,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS store_orders (
                        id BIGSERIAL PRIMARY KEY,
                        user_id BIGINT NOT NULL,
                        product_key TEXT NOT NULL,
                        product_name TEXT NOT NULL,
                        status TEXT NOT NULL DEFAULT 'new',
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        updated_at TIMESTAMPTZ DEFAULT NOW(),
                        delivery_note TEXT
                    )
                """)

                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS quantity INTEGER NOT NULL DEFAULT 1
                """)

                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS total_amount BIGINT NOT NULL DEFAULT 0
                """)

                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS payment_charge_id TEXT
                """)
                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS checkout_key TEXT
                """)
                await conn.execute("""
                    CREATE UNIQUE INDEX IF NOT EXISTS idx_store_orders_checkout_key
                    ON store_orders(checkout_key)
                    WHERE checkout_key IS NOT NULL
                """)

                await conn.execute("""
                    CREATE UNIQUE INDEX IF NOT EXISTS
                    idx_store_orders_payment_charge_id
                    ON store_orders(payment_charge_id)
                    WHERE payment_charge_id IS NOT NULL
                """)

                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS paid_at TIMESTAMPTZ
                """)

                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS payment_method TEXT
                """)

                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS receipt_file_id TEXT
                """)

                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS receipt_submitted_at TIMESTAMPTZ
                """)
                await conn.execute("""ALTER TABLE balance_transactions ADD COLUMN IF NOT EXISTS bonus_amount BIGINT NOT NULL DEFAULT 0""")
                await conn.execute("""ALTER TABLE balance_transactions ADD COLUMN IF NOT EXISTS credited_amount BIGINT""")
                await conn.execute("""ALTER TABLE balance_transactions ADD COLUMN IF NOT EXISTS bonus_multiplier NUMERIC(5,2) NOT NULL DEFAULT 1""")
                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS points_redeemed BIGINT NOT NULL DEFAULT 0
                """)

                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS store_settings (
                        setting_key TEXT PRIMARY KEY,
                        setting_value TEXT NOT NULL
                    )
                """)

                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS store_order_status_history (
                        id BIGSERIAL PRIMARY KEY,
                        order_id BIGINT NOT NULL
                            REFERENCES store_orders(id) ON DELETE CASCADE,
                        status TEXT NOT NULL,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)

                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS support_message_links (
                        admin_message_id BIGINT PRIMARY KEY,
                        user_id BIGINT NOT NULL,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)

                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS reviews (
                        id BIGSERIAL PRIMARY KEY,
                        order_id BIGINT UNIQUE NOT NULL
                            REFERENCES store_orders(id) ON DELETE CASCADE,
                        user_id BIGINT NOT NULL,
                        product_key TEXT NOT NULL,
                        product_name TEXT NOT NULL,
                        rating INTEGER NOT NULL
                            CHECK (rating BETWEEN 1 AND 5),
                        comment TEXT,
                        is_published BOOLEAN NOT NULL DEFAULT FALSE,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)

                # Speeds up the admin moderation queue (only unpublished reviews are queried).
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_reviews_pending_created
                    ON reviews(created_at ASC) WHERE is_published=FALSE
                """)

                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS user_balances (
                        user_id BIGINT PRIMARY KEY,
                        balance BIGINT NOT NULL DEFAULT 0
                            CHECK (balance >= 0),
                        updated_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)

                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS balance_transactions (
                        id BIGSERIAL PRIMARY KEY,
                        user_id BIGINT NOT NULL,
                        amount BIGINT NOT NULL,
                        transaction_type TEXT NOT NULL
                            CHECK (transaction_type IN ('deposit', 'purchase', 'refund')),
                        status TEXT NOT NULL DEFAULT 'pending'
                            CHECK (status IN ('pending', 'completed', 'rejected')),
                        description TEXT,
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        completed_at TIMESTAMPTZ
                    )
                """)
                # Normalize every legacy CHECK constraint that validates status.
                # Some existing databases retained the original constraint alongside the
                # versioned one, so drop all status checks before installing one canonical rule.
                await conn.execute("""
                    DO $migration$
                    DECLARE
                        check_row RECORD;
                    BEGIN
                        FOR check_row IN
                            SELECT conname
                            FROM pg_constraint
                            WHERE conrelid = 'balance_transactions'::regclass
                              AND contype = 'c'
                              AND pg_get_constraintdef(oid) ILIKE '%status%'
                        LOOP
                            EXECUTE format(
                                'ALTER TABLE balance_transactions DROP CONSTRAINT %I',
                                check_row.conname
                            );
                        END LOOP;

                        ALTER TABLE balance_transactions
                        ADD CONSTRAINT balance_transactions_status_check
                        CHECK (status IN ('pending', 'completed', 'rejected', 'cancelled'));
                    END
                    $migration$
                """)
                await conn.execute("""
                    ALTER TABLE balance_transactions
                    ADD COLUMN IF NOT EXISTS bonus_amount BIGINT NOT NULL DEFAULT 0
                """)
                await conn.execute("""
                    ALTER TABLE balance_transactions
                    ADD COLUMN IF NOT EXISTS credited_amount BIGINT
                """)
                await conn.execute("""
                    ALTER TABLE balance_transactions
                    ADD COLUMN IF NOT EXISTS bonus_multiplier NUMERIC(5,2) NOT NULL DEFAULT 1
                """)
                await conn.execute("""
                    ALTER TABLE balance_transactions
                    ADD COLUMN IF NOT EXISTS receipt_submitted_at TIMESTAMPTZ
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS admin_balance_adjustments (
                        id BIGSERIAL PRIMARY KEY,
                        operation_key TEXT NOT NULL UNIQUE,
                        admin_id BIGINT NOT NULL,
                        target_user_id BIGINT NOT NULL,
                        amount BIGINT NOT NULL CHECK (amount > 0),
                        description TEXT,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)

                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS bot_user_states (
                        user_id BIGINT PRIMARY KEY,
                        state_key TEXT NOT NULL,
                        state_value TEXT,
                        updated_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)

                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS subtotal_amount BIGINT NOT NULL DEFAULT 0
                """)
                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS discount_amount BIGINT NOT NULL DEFAULT 0
                """)
                await conn.execute("""
                    ALTER TABLE store_orders
                    ADD COLUMN IF NOT EXISTS promo_code TEXT
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS promo_codes (
                        code TEXT PRIMARY KEY,
                        discount_percent INTEGER NOT NULL CHECK (discount_percent BETWEEN 1 AND 90),
                        max_uses INTEGER NOT NULL CHECK (max_uses > 0),
                        uses_count INTEGER NOT NULL DEFAULT 0,
                        expires_at TIMESTAMPTZ,
                        is_active BOOLEAN NOT NULL DEFAULT TRUE,
                        owner_user_id BIGINT,
                        product_key TEXT,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("ALTER TABLE promo_codes ADD COLUMN IF NOT EXISTS owner_user_id BIGINT")
                await conn.execute("ALTER TABLE promo_codes ADD COLUMN IF NOT EXISTS product_key TEXT")
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS promo_redemptions (
                        id BIGSERIAL PRIMARY KEY,
                        promo_code TEXT NOT NULL REFERENCES promo_codes(code),
                        user_id BIGINT NOT NULL,
                        order_id BIGINT NOT NULL UNIQUE REFERENCES store_orders(id) ON DELETE CASCADE,
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        UNIQUE (promo_code, user_id)
                    )
                """)


                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS product_inventory (
                        product_key TEXT PRIMARY KEY,
                        stock INTEGER NOT NULL DEFAULT 10000 CHECK (stock >= 0),
                        updated_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS user_notifications (
                        id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL,
                        title TEXT NOT NULL, body TEXT NOT NULL,
                        is_read BOOLEAN NOT NULL DEFAULT FALSE,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS special_offers (
                        id BIGSERIAL PRIMARY KEY,
                        promo_code TEXT NOT NULL UNIQUE REFERENCES promo_codes(code) ON DELETE CASCADE,
                        badge TEXT NOT NULL CHECK (badge IN ('ВЫГОДНО', 'СКИДКА')),
                        title TEXT NOT NULL,
                        description TEXT NOT NULL,
                        is_active BOOLEAN NOT NULL DEFAULT TRUE,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS user_profiles (
                        user_id BIGINT PRIMARY KEY, referred_by BIGINT,
                        referral_rewarded BOOLEAN NOT NULL DEFAULT FALSE,
                        vip_until TIMESTAMPTZ,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("ALTER TABLE user_profiles ADD COLUMN IF NOT EXISTS vip_until TIMESTAMPTZ")
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS premium_case_claims (
                        user_id BIGINT PRIMARY KEY,
                        order_id BIGINT UNIQUE REFERENCES store_orders(id),
                        promo_code TEXT UNIQUE,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS loyalty_accounts (
                        user_id BIGINT PRIMARY KEY,
                        points BIGINT NOT NULL DEFAULT 0 CHECK (points >= 0),
                        lifetime_earned BIGINT NOT NULL DEFAULT 0,
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS loyalty_transactions (
                        id BIGSERIAL PRIMARY KEY,
                        user_id BIGINT NOT NULL,
                        points BIGINT NOT NULL,
                        transaction_type TEXT NOT NULL CHECK (transaction_type IN ('purchase','achievement','redeem','admin')),
                        description TEXT NOT NULL,
                        order_id BIGINT UNIQUE REFERENCES store_orders(id),
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS user_achievements (
                        user_id BIGINT NOT NULL,
                        achievement_key TEXT NOT NULL,
                        reward_points BIGINT NOT NULL DEFAULT 0,
                        unlocked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        PRIMARY KEY (user_id, achievement_key)
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS admin_broadcast_jobs (
                        id BIGSERIAL PRIMARY KEY,
                        admin_id BIGINT NOT NULL,
                        message TEXT NOT NULL,
                        status TEXT NOT NULL DEFAULT 'queued',
                        total INTEGER NOT NULL DEFAULT 0,
                        sent INTEGER NOT NULL DEFAULT 0,
                        failed INTEGER NOT NULL DEFAULT 0,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        finished_at TIMESTAMPTZ
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS telegram_users (
                        user_id BIGINT PRIMARY KEY,
                        username TEXT,
                        first_name TEXT,
                        last_name TEXT,
                        updated_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE UNIQUE INDEX IF NOT EXISTS idx_telegram_users_username_lower
                    ON telegram_users (LOWER(username)) WHERE username IS NOT NULL
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS support_tickets (
                        id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL,
                        message TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'open',
                        priority BOOLEAN NOT NULL DEFAULT FALSE,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("ALTER TABLE support_tickets ADD COLUMN IF NOT EXISTS priority BOOLEAN NOT NULL DEFAULT FALSE")
                await conn.execute("ALTER TABLE support_tickets ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW()")
                await conn.execute("ALTER TABLE support_message_links ADD COLUMN IF NOT EXISTS ticket_id BIGINT")
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS support_messages (
                        id BIGSERIAL PRIMARY KEY,
                        ticket_id BIGINT NOT NULL REFERENCES support_tickets(id) ON DELETE CASCADE,
                        sender_type TEXT NOT NULL CHECK (sender_type IN ('user','admin')),
                        sender_id BIGINT NOT NULL,
                        message TEXT NOT NULL CHECK (char_length(message) BETWEEN 1 AND 3000),
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_support_messages_ticket_id ON support_messages(ticket_id, id)")
                await conn.execute("""
                    INSERT INTO support_messages (ticket_id, sender_type, sender_id, message, created_at)
                    SELECT st.id, 'user', st.user_id, st.message, st.created_at
                    FROM support_tickets st
                    WHERE NOT EXISTS (
                        SELECT 1 FROM support_messages sm WHERE sm.ticket_id=st.id
                    )
                      AND st.message IS NOT NULL AND BTRIM(st.message) <> ''
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS codex_tokens (
                        id BIGSERIAL PRIMARY KEY,
                        token_ciphertext TEXT NOT NULL,
                        token_fingerprint TEXT NOT NULL UNIQUE,
                        status TEXT NOT NULL DEFAULT 'available'
                            CHECK (status IN ('available','delivered')),
                        reserved_order_id BIGINT UNIQUE REFERENCES store_orders(id),
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        delivered_at TIMESTAMPTZ
                    )
                """)
                # One order can contain multiple tokens; the old UNIQUE constraint was incorrect.
                await conn.execute("""
                    ALTER TABLE codex_tokens
                    DROP CONSTRAINT IF EXISTS codex_tokens_reserved_order_id_key
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_codex_tokens_reserved_order_id
                    ON codex_tokens(reserved_order_id)
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS order_deliveries (
                        order_id BIGINT PRIMARY KEY REFERENCES store_orders(id) ON DELETE CASCADE,
                        user_id BIGINT NOT NULL,
                        encrypted_payload TEXT NOT NULL,
                        delivery_status TEXT NOT NULL DEFAULT 'sending'
                            CHECK (delivery_status IN ('sending','sent','failed')),
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        delivered_at TIMESTAMPTZ
                    )
                """)
                await conn.execute("""
                    UPDATE product_inventory SET stock=0
                    WHERE product_key='codex' AND stock=10000
                      AND NOT EXISTS (SELECT 1 FROM codex_tokens)
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS miniapp_idempotency_keys (
                        user_id BIGINT NOT NULL,
                        idempotency_key TEXT NOT NULL,
                        order_id BIGINT REFERENCES store_orders(id),
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        PRIMARY KEY (user_id, idempotency_key)
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS admin_audit_log (
                        id BIGSERIAL PRIMARY KEY, admin_id BIGINT NOT NULL,
                        action TEXT NOT NULL, details TEXT,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS system_health_events (
                        id BIGSERIAL PRIMARY KEY, component TEXT NOT NULL,
                        status TEXT NOT NULL, details TEXT,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS blocked_users (
                        user_id BIGINT PRIMARY KEY,
                        blocked_by BIGINT NOT NULL,
                        reason TEXT,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_blocked_users_created ON blocked_users(created_at DESC)")

                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS case_openings (
                        id BIGSERIAL PRIMARY KEY,
                        user_id BIGINT NOT NULL,
                        case_type TEXT NOT NULL CHECK (case_type IN ('daily','paid')),
                        reward_label TEXT NOT NULL,
                        reward_amount BIGINT NOT NULL DEFAULT 0,
                        order_id BIGINT REFERENCES store_orders(id),
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    ALTER TABLE case_openings
                    ADD COLUMN IF NOT EXISTS opened_day DATE NOT NULL
                    DEFAULT CURRENT_DATE
                """)
                # Remove the legacy daily-case index if it was created with a
                # non-IMMUTABLE date expression. The replacement indexes plain columns.
                await conn.execute("DROP INDEX IF EXISTS idx_case_daily_once")
                await conn.execute("""
                    CREATE UNIQUE INDEX IF NOT EXISTS idx_case_daily_once_v2
                    ON case_openings(user_id, opened_day)
                    WHERE case_type='daily'
                """)

                # Query-path indexes for frequently opened user and admin screens.
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_store_orders_user_id_id ON store_orders(user_id, id DESC)")
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_store_orders_status_created ON store_orders(status, created_at DESC)")
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_store_orders_paid_at ON store_orders(paid_at DESC) WHERE paid_at IS NOT NULL")
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_user_notifications_user_id_id ON user_notifications(user_id, id DESC)")
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_support_tickets_user_id_id ON support_tickets(user_id, id DESC)")
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_balance_transactions_user_id_id ON balance_transactions(user_id, id DESC)")
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_case_openings_user_id_id ON case_openings(user_id, id DESC)")
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_promo_redemptions_user_code ON promo_redemptions(user_id, promo_code)")
                await conn.execute("CREATE INDEX IF NOT EXISTS idx_system_health_errors_created ON system_health_events(created_at DESC) WHERE status IN ('error', 'failed', 'critical')")

                await conn.execute(
                    "INSERT INTO schema_migrations(version) VALUES(1) ON CONFLICT DO NOTHING"
                )
                logging.info(
                    "DB_INIT: базовая миграция схемы завершена за %.2f сек.",
                    time.monotonic() - schema_started
                )
            else:
                logging.info(
                    "DB_INIT: схема уже актуальна (версия %s), миграции пропущены.",
                    current_schema_version
                )

            # Индексы для часто используемых выборок склада и очередей.
            # Отдельная версия позволяет безопасно обновлять уже работающую БД.
            if current_schema_version < 2:
                index_started = time.monotonic()
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_codex_tokens_available_id
                    ON codex_tokens(id) WHERE status='available'
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_store_orders_pending_codex_id
                    ON store_orders(id)
                    WHERE paid_at IS NOT NULL AND product_key='codex'
                      AND status IN ('paid','processing','new')
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_store_orders_bank_receipts_id
                    ON store_orders(id)
                    WHERE status='new' AND payment_method='bank'
                      AND receipt_file_id IS NOT NULL
                """)
                await conn.execute(
                    "INSERT INTO schema_migrations(version) VALUES(2) ON CONFLICT DO NOTHING"
                )
                logging.info(
                    "DB_INIT: индексы версии 2 созданы за %.2f сек.",
                    time.monotonic() - index_started
                )

            if current_schema_version < 3:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS pr_campaigns (
                        id BIGSERIAL PRIMARY KEY,
                        admin_id BIGINT NOT NULL,
                        title TEXT NOT NULL,
                        message TEXT NOT NULL,
                        tracking_code TEXT NOT NULL UNIQUE,
                        status TEXT NOT NULL DEFAULT 'scheduled'
                            CHECK (status IN ('draft','scheduled','publishing','published','failed','cancelled')),
                        scheduled_at TIMESTAMPTZ NOT NULL,
                        published_at TIMESTAMPTZ,
                        telegram_message_id BIGINT,
                        clicks INTEGER NOT NULL DEFAULT 0,
                        starts INTEGER NOT NULL DEFAULT 0,
                        last_error TEXT,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_pr_campaigns_due
                    ON pr_campaigns(scheduled_at, id)
                    WHERE status='scheduled'
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS pr_campaign_visits (
                        campaign_id BIGINT NOT NULL REFERENCES pr_campaigns(id) ON DELETE CASCADE,
                        user_id BIGINT NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        PRIMARY KEY (campaign_id, user_id)
                    )
                """)
                await conn.execute(
                    "INSERT INTO schema_migrations(version) VALUES(3) ON CONFLICT DO NOTHING"
                )
                logging.info("DB_INIT: PR MACHINE schema version 3 ready")

            if current_schema_version < 4:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS pr_chat_targets (
                        chat_id BIGINT PRIMARY KEY,
                        title TEXT NOT NULL,
                        username TEXT,
                        chat_type TEXT NOT NULL,
                        is_active BOOLEAN NOT NULL DEFAULT TRUE,
                        permission_confirmed BOOLEAN NOT NULL DEFAULT FALSE,
                        added_by BIGINT NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS pr_chat_deliveries (
                        campaign_id BIGINT NOT NULL REFERENCES pr_campaigns(id) ON DELETE CASCADE,
                        chat_id BIGINT NOT NULL REFERENCES pr_chat_targets(chat_id) ON DELETE CASCADE,
                        status TEXT NOT NULL DEFAULT 'sending'
                            CHECK (status IN ('sending','sent','failed')),
                        telegram_message_id BIGINT,
                        error TEXT,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        PRIMARY KEY (campaign_id, chat_id)
                    )
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_pr_chat_targets_active
                    ON pr_chat_targets(is_active, chat_id)
                """)
                await conn.execute(
                    "INSERT INTO schema_migrations(version) VALUES(4) ON CONFLICT DO NOTHING"
                )
                logging.info("DB_INIT: PR MACHINE schema version 4 ready")

        # Always reconcile balance transaction status constraints, even when
        # the base schema migration has already been marked as applied.
        await conn.execute("""
            DO $migration$
            DECLARE
                check_row RECORD;
            BEGIN
                FOR check_row IN
                    SELECT conname
                    FROM pg_constraint
                    WHERE conrelid = 'balance_transactions'::regclass
                      AND contype = 'c'
                      AND pg_get_constraintdef(oid) ILIKE '%status%'
                LOOP
                    EXECUTE format(
                        'ALTER TABLE balance_transactions DROP CONSTRAINT %I',
                        check_row.conname
                    );
                END LOOP;

                ALTER TABLE balance_transactions
                ADD CONSTRAINT balance_transactions_status_check
                CHECK (status IN ('pending', 'completed', 'rejected', 'cancelled'));
            END
            $migration$
        """)

        await conn.execute("""
            CREATE TABLE IF NOT EXISTS faq_items (
                id BIGSERIAL PRIMARY KEY,
                category TEXT NOT NULL,
                question TEXT NOT NULL,
                answer TEXT NOT NULL,
                is_active BOOLEAN NOT NULL DEFAULT TRUE,
                sort_order INTEGER NOT NULL DEFAULT 0,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)

        await conn.execute("""
            CREATE TABLE IF NOT EXISTS club_daily_checkins (
                user_id BIGINT PRIMARY KEY, last_claim_date DATE NOT NULL,
                streak_days INTEGER NOT NULL DEFAULT 1,
                total_claims BIGINT NOT NULL DEFAULT 1,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS club_redemptions (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL,
                request_key TEXT NOT NULL, reward_key TEXT NOT NULL,
                points_spent BIGINT NOT NULL, reward_label TEXT NOT NULL,
                promo_code TEXT, vip_until TIMESTAMPTZ,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(user_id, request_key)
            )
        """)

        faq_seeded = await conn.fetchval(
            "SELECT setting_value FROM store_settings WHERE setting_key='faq_seeded'"
        )
        if faq_seeded != "true":
            await conn.executemany("""
                INSERT INTO faq_items(category, question, answer, sort_order)
                VALUES($1, $2, $3, $4)
            """, [
                ("Заказы", "Как оформить заказ?", "Открой раздел «Товары», выбери количество Codex и нажми «Перейти к оплате». Затем выбери доступный способ оплаты и следуй инструкциям.", 10),
                ("Оплата", "Как оплатить заказ банковским переводом?", "Создай заказ, переведи точную сумму по реквизитам, указанным в Mini App, и загрузи чек. Заказ будет обработан после проверки оплаты.", 20),
                ("Баланс", "Как пополнить внутренний баланс?", "Открой личный кабинет, выбери пополнение баланса, укажи сумму, выполни перевод по реквизитам и отправь чек на проверку. Средства зачисляются после подтверждения.", 30),
                ("Выдача", "Когда я получу Codex?", "После подтверждения оплаты токены выдаются автоматически, если нужное количество есть на складе. Если товара временно недостаточно, заказ останется в обработке до решения вопроса.", 40),
                ("Поддержка", "Что делать, если возникла проблема с заказом?", "Открой раздел поддержки в Mini App и создай обращение. Укажи номер заказа и подробно опиши проблему. Не отправляй секретные данные и пароли.", 50)
            ])
            await conn.execute(
                "INSERT INTO store_settings(setting_key, setting_value) VALUES('faq_seeded', 'true') ON CONFLICT(setting_key) DO UPDATE SET setting_value='true'"
            )

        await conn.execute("""
            CREATE TABLE IF NOT EXISTS refund_requests (
                id BIGSERIAL PRIMARY KEY,
                order_id BIGINT NOT NULL REFERENCES store_orders(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,
                reason TEXT NOT NULL,
                details TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending','approved','rejected','refunded')),
                admin_id BIGINT,
                admin_comment TEXT NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                refunded_at TIMESTAMPTZ
            )
        """)
        await conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_refund_requests_active_order
            ON refund_requests(order_id)
            WHERE status IN ('pending','approved','refunded')
        """)
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_refund_requests_status_created
            ON refund_requests(status, created_at DESC)
        """)

        # Добавляем новый пункт отдельно от одноразового начального заполнения,
        # чтобы он появился и в уже работающих базах данных.
        await conn.execute("""
            INSERT INTO faq_items(category, question, answer, sort_order)
            SELECT $1, $2, $3, $4
            WHERE NOT EXISTS (
                SELECT 1 FROM faq_items WHERE LOWER(question) = LOWER($2)
            )
        """,
            "Возврат",
            "Можно ли вернуть деньги?",
            "Возврат денежных средств возможен, если заказ не был выполнен по нашей вине или возникла техническая проблема, из-за которой товар не был предоставлен. Если токены уже выданы и успешно доставлены, возврат обычно не производится. Для рассмотрения заявки обратитесь в поддержку DIGITAL AI, указав номер заказа и описав проблему.",
            60
        )

        # Полное обновление пользовательского FAQ под актуальные функции DIGITAL AI.
        faq_v2 = await conn.fetchval(
            "SELECT setting_value FROM store_settings WHERE setting_key='faq_content_v2'"
        )
        if faq_v2 != "true":
            await conn.execute("UPDATE faq_items SET is_active=FALSE, updated_at=NOW()")
            await conn.executemany("""
                INSERT INTO faq_items(category, question, answer, sort_order, is_active)
                VALUES($1, $2, $3, $4, TRUE)
            """, [
                ("Магазин и заказы", "Что сейчас можно купить в DIGITAL AI?",
                 "В магазине доступны Codex API-токены и цифровые PDF-сборники: PROMPT STARTER — 30 промптов за 99 ₽, CODEX MASTER — 50 промптов за 149 ₽ и AI ULTIMATE — 100 промптов за 199 ₽. Наличие Codex зависит от актуального остатка на складе.", 10),
                ("Магазин и заказы", "Как купить Codex API-токены?",
                 "Открой Mini App → «Магазин», выбери Codex и количество. Минимальный заказ — 5 токенов, цена — 150 ₽ за штуку. Доступные варианты количества и итоговая сумма показываются перед оплатой.", 20),
                ("Магазин и заказы", "Как получить купленный товар?",
                 "После подтверждения оплаты цифровые PDF-товары отправляются в Telegram. Codex-токены выдаются автоматически, если на складе достаточно доступных токенов. Если остатка не хватает, заказ получает статус «В обработке» и ожидает решения команды.", 30),
                ("Оплата и баланс", "Какие способы оплаты доступны?",
                 "В Mini App доступны оплата с внутреннего баланса и банковский перевод по реквизитам, которые показываются внутри приложения. Для банковского перевода укажи точную сумму и отправь чек через форму заказа или пополнения. Не отправляй данные карты, пароли или коды подтверждения.", 40),
                ("Оплата и баланс", "Как пополнить баланс DIGITAL AI?",
                 "Открой «Профиль» → пополнение баланса, укажи сумму от 100 ₽, переведи её по реквизитам из Mini App и прикрепи чек. Заявка появится в «Мои заказы». До проверки будет статус «Ожидает оплаты», после отправки чека — «На проверке». После подтверждения средства с учётом бонуса зачислятся на баланс.", 50),
                ("Оплата и баланс", "Как понять, что чек принят?",
                 "После успешной отправки чека заявка отображается в «Мои заказы» со статусом «На проверке». Это означает, что чек отправлен и ожидает проверки администратором. Само отправление чека ещё не означает, что оплата подтверждена.", 60),
                ("Оплата и баланс", "Как работают бонусы при пополнении?",
                 "При пополнении система рассчитывает бонус с учётом действующего уровня и доступных привилегий аккаунта. До создания заявки Mini App показывает сумму перевода, бонус и итоговую сумму к зачислению. Бонус поступает на внутренний баланс и не является выводом денежных средств.", 70),
                ("Заказы и возвраты", "Где посмотреть мои покупки и пополнения?",
                 "Открой раздел «Мои заказы» в Mini App. Там отображаются покупки и заявки на пополнение, суммы, даты и текущие статусы. Для пополнения после отправки чека показывается статус «На проверке».", 80),
                ("Заказы и возвраты", "Что означают статусы заказа?",
                 "«Новый» — заказ создан; «Оплачен» — оплата подтверждена; «В обработке» — заказ выполняется или ожидает решения по наличию; «Готов» — товар подготовлен; «Выполнен» — выдача завершена; «Отменён» — заказ отменён. Для возврата в карточке дополнительно отображается отдельный статус заявки.", 90),
                ("Заказы и возвраты", "Как подать заявку на возврат?",
                 "Открой «Мои заказы», выбери подходящий оплаченный заказ и нажми «Запросить возврат». Выбери причину и при необходимости добавь пояснение. После отправки в карточке появится статус «Возврат на рассмотрении». Заявку проверяет администратор; отправка запроса сама по себе не означает одобрение.", 100),
                ("Заказы и возвраты", "Как возвращаются деньги?",
                 "Если заказ оплачен с внутреннего баланса, после одобрения сумма возвращается на баланс DIGITAL AI. Если заказ оплачен банковским переводом, администратор сначала одобряет заявку, затем отдельно выполняет банковский возврат и отмечает его завершённым. Решение и изменение статуса сообщаются пользователю. Покупка VIP на 7 дней не поддерживает подачу заявки через стандартную форму возврата.", 110),
                ("DIGITAL PASS", "Что такое DIGITAL PASS?",
                 "DIGITAL PASS — сезонный пропуск на 30 уровней с двумя линейками наград: FREE и PREMIUM. За выполнение доступных активностей начисляется XP и открываются награды. В зависимости от уровня можно получить клубные монеты, рубли на внутренний баланс, промокоды и цифровые товары.", 120),
                ("DIGITAL PASS", "Сколько стоит PREMIUM PASS?",
                 "PREMIUM PASS стоит 399 ₽ и приобретается с основного внутреннего баланса. Покупка открывает премиальную линейку наград сезона, в том числе награды уже пройденных уровней. FREE-линейка остаётся доступной отдельно.", 130),
                ("DIGITAL AI CLUB", "Что такое CLUB и уровни лояльности?",
                 "В CLUB собраны уровень лояльности, бонусные баллы за покупки, достижения, ежедневная активность, реферальная система и магазин наград. Уровни Bronze, Silver, Gold и Platinum определяются суммой подтверждённых покупок. Баллы клуба и рубли на основном балансе — разные типы вознаграждений.", 140),
                ("DIGITAL AI CLUB", "Как работает VIP?",
                 "В магазине доступен отдельный VIP-аккаунт на 7 дней за 350 ₽. После подтверждения оплаты он активируется автоматически; повторная покупка продлевает срок. VIP-привилегии могут влиять на бонусы и множитель клубных баллов. Актуальные привилегии и срок действия смотри в разделе CLUB.", 150),
                ("Поддержка", "Куда обратиться, если возникла проблема?",
                 "Открой раздел «Поддержка» в Mini App и создай обращение. Укажи номер заказа или пополнения, опиши ситуацию и приложи необходимые сведения. Не отправляй пароли, секретные ключи, полные данные банковской карты или коды подтверждения.", 160),
                ("Промокоды и приглашения", "Где применить промокод и как работает приглашение друзей?",
                 "Если для товара доступно поле промокода, введи код до оформления заказа — система покажет применённую скидку. Персональную ссылку для приглашения можно найти в разделе CLUB/профиля. Награда за приглашение начисляется после выполнения условий реферальной программы; простое открытие ссылки не гарантирует начисление.", 170)
            ])
            await conn.execute("""
                INSERT INTO store_settings(setting_key, setting_value)
                VALUES('faq_content_v2', 'true')
                ON CONFLICT(setting_key) DO UPDATE SET setting_value='true'
            """)

        # Миграции совместимости выполняются при каждом запуске.
        # Эти поля добавлены отдельным блоком, потому что старые БД уже
        # прошли начальную миграцию schema_version=1.
        await conn.execute("""
            ALTER TABLE balance_transactions
            ADD COLUMN IF NOT EXISTS bonus_amount BIGINT NOT NULL DEFAULT 0
        """)
        await conn.execute("""
            ALTER TABLE balance_transactions
            ADD COLUMN IF NOT EXISTS credited_amount BIGINT
        """)
        await conn.execute("""
            ALTER TABLE balance_transactions
            ADD COLUMN IF NOT EXISTS bonus_multiplier NUMERIC(5,2) NOT NULL DEFAULT 1
        """)
        await conn.execute("""
            ALTER TABLE balance_transactions
            ADD COLUMN IF NOT EXISTS receipt_submitted_at TIMESTAMPTZ
        """)

        await conn.execute("""
            ALTER TABLE support_tickets
            ADD COLUMN IF NOT EXISTS closed_at TIMESTAMPTZ
        """)
        await conn.execute("""
            ALTER TABLE support_tickets
            ADD COLUMN IF NOT EXISTS closed_by BIGINT
        """)

        # DIGITAL PASS: серверный сезон и ежедневные начисления XP.
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS digital_pass_seasons (
                id BIGSERIAL PRIMARY KEY,
                title TEXT NOT NULL DEFAULT 'DIGITAL PASS',
                starts_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                ends_at TIMESTAMPTZ NOT NULL,
                is_active BOOLEAN NOT NULL DEFAULT TRUE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_digital_pass_one_active
            ON digital_pass_seasons(is_active) WHERE is_active=TRUE
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS digital_pass_progress (
                user_id BIGINT NOT NULL,
                season_id BIGINT NOT NULL REFERENCES digital_pass_seasons(id),
                xp INTEGER NOT NULL DEFAULT 0 CHECK (xp >= 0),
                premium_unlocked BOOLEAN NOT NULL DEFAULT FALSE,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(user_id, season_id)
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS digital_pass_daily_claims (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                season_id BIGINT NOT NULL REFERENCES digital_pass_seasons(id),
                task_day DATE NOT NULL,
                xp INTEGER NOT NULL DEFAULT 20,
                claimed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(user_id, season_id, task_day)
            )
        """)
        await conn.execute("""
            UPDATE digital_pass_seasons SET is_active=FALSE
            WHERE is_active=TRUE AND ends_at<=NOW()
        """)
        await conn.execute("""
            INSERT INTO digital_pass_seasons(title, starts_at, ends_at, is_active)
            SELECT 'DIGITAL PASS', NOW(), NOW() + INTERVAL '30 days', TRUE
            WHERE NOT EXISTS (
                SELECT 1 FROM digital_pass_seasons
                WHERE is_active=TRUE AND ends_at>NOW()
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS digital_pass_event_claims (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                season_id BIGINT NOT NULL REFERENCES digital_pass_seasons(id),
                source_type TEXT NOT NULL CHECK (source_type IN ('order','referral')),
                source_id BIGINT NOT NULL,
                xp INTEGER NOT NULL,
                claimed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(user_id, season_id, source_type, source_id)
            )
        """)

        await conn.execute("""
            CREATE TABLE IF NOT EXISTS digital_pass_reward_claims (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                season_id BIGINT NOT NULL REFERENCES digital_pass_seasons(id),
                track TEXT NOT NULL CHECK (track IN ('free','premium')),
                level INTEGER NOT NULL CHECK (level BETWEEN 1 AND 30),
                reward_type TEXT NOT NULL,
                reward_value TEXT,
                promo_code TEXT,
                delivery_status TEXT NOT NULL DEFAULT 'done',
                claimed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(user_id, season_id, track, level)
            )
        """)

        await conn.execute("""
            CREATE TABLE IF NOT EXISTS digital_product_files (
                product_key TEXT PRIMARY KEY,
                file_id TEXT NOT NULL,
                file_name TEXT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)

        # Эти операции должны выполняться при каждом запуске, а не только при миграции.
        if OWNER_ADMIN_ID is not None:
            await conn.execute("""
                INSERT INTO admin_users(user_id, role, added_by)
                VALUES($1, 'owner', $1)
                ON CONFLICT(user_id) DO UPDATE SET role='owner'
            """, OWNER_ADMIN_ID)
        for configured_admin_id in ADMIN_IDS:
            if configured_admin_id != OWNER_ADMIN_ID:
                await conn.execute("""
                    INSERT INTO admin_users(user_id, role, added_by)
                    VALUES($1, 'admin', $2)
                    ON CONFLICT(user_id) DO NOTHING
                """, configured_admin_id, OWNER_ADMIN_ID)
        stored_admin_ids = await conn.fetch("SELECT user_id FROM admin_users")
        ADMIN_IDS.clear()
        ADMIN_IDS.update(int(row["user_id"]) for row in stored_admin_ids)

        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vip_order_activations (
                order_id BIGINT PRIMARY KEY REFERENCES store_orders(id),
                user_id BIGINT NOT NULL,
                activated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                vip_until TIMESTAMPTZ NOT NULL
            )
        """)
        await conn.execute("""
            INSERT INTO product_inventory (product_key, stock)
            VALUES ('codex', 10000)
            ON CONFLICT (product_key) DO NOTHING
        """)
        await conn.execute("""
            INSERT INTO store_settings (setting_key, setting_value)
            VALUES ('codex_price', '150'), ('sales_enabled', 'true')
            ON CONFLICT (setting_key) DO NOTHING
        """)
        await conn.execute("""
            UPDATE admin_broadcast_jobs SET status='interrupted', finished_at=NOW()
            WHERE status IN ('queued','running')
        """)
        await conn.execute("""
            INSERT INTO store_settings(setting_key, setting_value)
            VALUES('paid_case_enabled', 'false')
            ON CONFLICT(setting_key) DO UPDATE SET setting_value='false'
        """)

async def record_system_event(component: str, status: str, details: str):
    if not pool:
        return
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO system_health_events(component,status,details) VALUES($1,$2,$3)",
            str(component)[:80], str(status)[:20], str(details)[:1000]
        )
    if str(status).lower() == "critical":
        try:
            await notify_admins(
                "🚨 КРИТИЧЕСКАЯ ПРОБЛЕМА DIGITAL AI\n"
                f"Компонент: {str(component)[:80]}\n"
                f"Подробности: {str(details)[:700]}\n"
                "Открой Центр управления → Система для проверки."
            )
        except Exception:
            logging.exception("Не удалось отправить критическое уведомление администраторам")


async def add_user_notification(user_id: int, title: str, body: str):
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO user_notifications (user_id, title, body) VALUES ($1, $2, $3)", user_id, title, body)

async def reward_referrer(conn, buyer_id: int, order_id: int):
    profile = await conn.fetchrow("SELECT referred_by, referral_rewarded FROM user_profiles WHERE user_id=$1 FOR UPDATE", buyer_id)
    if not profile or not profile["referred_by"] or profile["referral_rewarded"]:
        return
    referrer_id = int(profile["referred_by"])
    await conn.execute("INSERT INTO user_balances (user_id, balance) VALUES ($1, 50) ON CONFLICT (user_id) DO UPDATE SET balance=user_balances.balance+50, updated_at=NOW()", referrer_id)
    await conn.execute("INSERT INTO balance_transactions (user_id, amount, transaction_type, status, description, completed_at) VALUES ($1, 50, 'refund', 'completed', $2, NOW())", referrer_id, f"Реферальный бонус за заказ №{order_id}")
    await conn.execute("UPDATE user_profiles SET referral_rewarded=TRUE WHERE user_id=$1", buyer_id)
    await conn.execute("INSERT INTO user_notifications (user_id, title, body) VALUES ($1, '🎁 Реферальный бонус', 'Начислено 50 ₽ за первую завершённую покупку приглашённого пользователя.')", referrer_id)



async def award_achievement(conn, user_id: int, key: str, title: str, reward_points: int):
    inserted = await conn.fetchval("""
        INSERT INTO user_achievements(user_id, achievement_key, reward_points)
        VALUES($1, $2, $3)
        ON CONFLICT(user_id, achievement_key) DO NOTHING
        RETURNING achievement_key
    """, user_id, key, reward_points)
    if not inserted:
        return False
    await conn.execute("""
        INSERT INTO loyalty_accounts(user_id, points, lifetime_earned)
        VALUES($1, $2, $2)
        ON CONFLICT(user_id) DO UPDATE
        SET points=loyalty_accounts.points+EXCLUDED.points,
            lifetime_earned=loyalty_accounts.lifetime_earned+EXCLUDED.lifetime_earned,
            updated_at=NOW()
    """, user_id, reward_points)
    await conn.execute("""
        INSERT INTO loyalty_transactions(user_id, points, transaction_type, description)
        VALUES($1, $2, 'achievement', $3)
    """, user_id, reward_points, f"Достижение: {title}")
    await conn.execute("""
        INSERT INTO user_notifications(user_id, title, body)
        VALUES($1, '🏆 Новое достижение!', $2)
    """, user_id, f"Получено достижение «{title}». Начислено {reward_points} бонусных баллов.")
    return True


async def award_loyalty_for_order(conn, user_id: int, order_id: int, total_amount: int):
    """Начисляет баллы один раз после завершения оплаченного заказа."""
    paid = await conn.fetchval(
        "SELECT paid_at IS NOT NULL FROM store_orders WHERE id=$1 AND user_id=$2",
        order_id, user_id
    )
    if not paid:
        return
    vip = bool(await conn.fetchval(
        "SELECT EXISTS(SELECT 1 FROM user_profiles WHERE user_id=$1 AND vip_until>NOW())",
        user_id
    ))
    lifetime_spent = int(await conn.fetchval(
        "SELECT COALESCE(SUM(total_amount),0) FROM store_orders WHERE user_id=$1 AND paid_at IS NOT NULL",
        user_id
    ) or 0)
    tier_multiplier = 2.0 if lifetime_spent >= 15000 else 1.7 if lifetime_spent >= 7500 else 1.6 if lifetime_spent >= 3000 else 1.3
    base_points = max(0, int(total_amount or 0) // 100)
    points = int(base_points * tier_multiplier) * (2 if vip else 1)
    if points:
        inserted = await conn.fetchval("""
            INSERT INTO loyalty_transactions(user_id, points, transaction_type, description, order_id)
            VALUES($1, $2, 'purchase', $3, $4)
            ON CONFLICT(order_id) DO NOTHING
            RETURNING id
        """, user_id, points, f"Бонус за завершённый заказ №{order_id}", order_id)
        if inserted:
            await conn.execute("""
                INSERT INTO loyalty_accounts(user_id, points, lifetime_earned)
                VALUES($1, $2, $2)
                ON CONFLICT(user_id) DO UPDATE
                SET points=loyalty_accounts.points+EXCLUDED.points,
                    lifetime_earned=loyalty_accounts.lifetime_earned+EXCLUDED.lifetime_earned,
                    updated_at=NOW()
            """, user_id, points)
            await conn.execute("""
                INSERT INTO user_notifications(user_id, title, body)
                VALUES($1, '⭐ Начислены бонусные баллы', $2)
            """, user_id, f"За заказ №{order_id} начислено {points} баллов" + (" (VIP x2)." if vip else "."))

    completed = await conn.fetchval(
        "SELECT COUNT(*) FROM store_orders WHERE user_id=$1 AND status='done'",
        user_id
    )
    spent = await conn.fetchval(
        "SELECT COALESCE(SUM(total_amount),0) FROM store_orders WHERE user_id=$1 AND paid_at IS NOT NULL",
        user_id
    )
    if int(completed or 0) >= 1:
        await award_achievement(conn, user_id, "first_order", "Первая покупка", 25)
    if int(completed or 0) >= 5:
        await award_achievement(conn, user_id, "five_orders", "Постоянный покупатель", 50)
    if int(completed or 0) >= 10:
        await award_achievement(conn, user_id, "ten_orders", "Верный клиент", 100)
    if int(spent or 0) >= 5000:
        await award_achievement(conn, user_id, "spent_5000", "Покупки на 5 000 ₽", 100)


async def set_user_state(user_id: int, state_key: str, state_value: str = None):
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO bot_user_states (user_id, state_key, state_value, updated_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (user_id)
            DO UPDATE SET
                state_key = EXCLUDED.state_key,
                state_value = EXCLUDED.state_value,
                updated_at = NOW()
        """, user_id, state_key, state_value)


async def get_user_state(user_id: int):
    async with pool.acquire() as conn:
        return await conn.fetchrow("""
            SELECT state_key, state_value
            FROM bot_user_states
            WHERE user_id = $1
        """, user_id)


async def clear_user_state(user_id: int):
    async with pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM bot_user_states WHERE user_id = $1",
            user_id
        )


async def get_user_balance(user_id: int) -> int:
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO user_balances (user_id)
            VALUES ($1)
            ON CONFLICT (user_id) DO NOTHING
        """, user_id)

        balance = await conn.fetchval("""
            SELECT balance
            FROM user_balances
            WHERE user_id = $1
        """, user_id)

        return balance




async def notify_admins(text, reply_markup=None):
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(
                admin_id,
                text,
                reply_markup=reply_markup
            )
        except Exception:
            logging.exception("Ошибка уведомления администратора")


@dp.my_chat_member()
async def pr_bot_added_to_group(event: ChatMemberUpdated):
    """Detect a bot invitation; register as pending until a group admin opts in."""
    try:
        chat = event.chat
        new_status = event.new_chat_member.status
        if chat.type not in ("group", "supergroup"):
            return
        if new_status in ("left", "kicked"):
            if pool:
                async with pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE pr_chat_targets
                        SET is_active=FALSE, permission_confirmed=FALSE, updated_at=NOW()
                        WHERE chat_id=$1
                    """, chat.id)
            return
        if new_status not in ("member", "administrator", "creator", "restricted"):
            return

        inviter_id = event.from_user.id if event.from_user else None
        inviter_is_admin = False
        if inviter_id:
            try:
                inviter_member = await bot.get_chat_member(chat.id, inviter_id)
                inviter_is_admin = inviter_member.status in ("administrator", "creator")
            except Exception:
                logging.info("PR group invitation: could not verify inviter for chat_id=%s", chat.id)

        title = (chat.title or chat.username or str(chat.id))[:200]
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO pr_chat_targets(chat_id,title,username,chat_type,is_active,
                    permission_confirmed,added_by)
                VALUES($1,$2,$3,$4,FALSE,FALSE,$5)
                ON CONFLICT(chat_id) DO UPDATE SET
                    title=EXCLUDED.title, username=EXCLUDED.username,
                    chat_type=EXCLUDED.chat_type, updated_at=NOW()
            """, chat.id, title, chat.username, str(chat.type), inviter_id or 0)

        if inviter_is_admin:
            await bot.send_message(
                chat.id,
                "👋 DIGITAL AI PR MACHINE подключён. Чтобы разрешить рекламные публикации в этой группе, администратор должен отправить /enable_pr_ads. До подтверждения публикаций не будет."
            )
        else:
            logging.info("PR bot added to group pending admin consent: chat_id=%s", chat.id)
    except Exception:
        logging.exception("PR bot membership update handler failed")


@dp.message(Command("enable_pr_ads"))
async def pr_enable_ads_in_group(message: Message):
    if message.chat.type not in ("group", "supergroup"):
        await message.answer("Эту команду нужно отправить в группе, где разрешена реклама.")
        return
    try:
        member = await bot.get_chat_member(message.chat.id, message.from_user.id)
    except Exception:
        await message.answer("Не удалось проверить права администратора.")
        return
    if member.status not in ("administrator", "creator"):
        await message.answer("Включить рекламные публикации может только администратор группы.")
        return
    bot_member = await bot.get_chat_member(message.chat.id, (await bot.get_me()).id)
    if bot_member.status not in ("member", "administrator", "creator"):
        await message.answer("Сначала добавьте бота в группу и разрешите ему отправлять сообщения.")
        return
    title = (message.chat.title or message.chat.username or str(message.chat.id))[:200]
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO pr_chat_targets(chat_id,title,username,chat_type,is_active,
                permission_confirmed,added_by)
            VALUES($1,$2,$3,$4,TRUE,TRUE,$5)
            ON CONFLICT(chat_id) DO UPDATE SET
                title=EXCLUDED.title, username=EXCLUDED.username,
                chat_type=EXCLUDED.chat_type, is_active=TRUE,
                permission_confirmed=TRUE, added_by=EXCLUDED.added_by,
                updated_at=NOW()
        """, message.chat.id, title, message.chat.username, str(message.chat.type), message.from_user.id)
    await message.answer("✅ Рекламные публикации DIGITAL AI разрешены администратором. Группа подключена к PR MACHINE. Отключить: /disable_pr_ads")


@dp.message(Command("disable_pr_ads"))
async def pr_disable_ads_in_group(message: Message):
    if message.chat.type not in ("group", "supergroup"):
        await message.answer("Эту команду нужно отправить в группе.")
        return
    try:
        member = await bot.get_chat_member(message.chat.id, message.from_user.id)
    except Exception:
        await message.answer("Не удалось проверить права администратора.")
        return
    if member.status not in ("administrator", "creator"):
        await message.answer("Отключить рекламные публикации может только администратор группы.")
        return
    async with pool.acquire() as conn:
        await conn.execute("""
            UPDATE pr_chat_targets
            SET is_active=FALSE, permission_confirmed=FALSE, updated_at=NOW()
            WHERE chat_id=$1
        """, message.chat.id)
    await message.answer("Публикации DIGITAL AI в этой группе отключены.")


@dp.message(CommandStart())
async def start(message: Message):
    await clear_user_state(message.from_user.id)
    await save_telegram_user(message.from_user.id, message.from_user.username, message.from_user.first_name, message.from_user.last_name)
    parts = (message.text or "").split(maxsplit=1)
    referrer_id = None
    pr_tracking_code = None
    if len(parts) == 2 and parts[1].startswith("ref_"):
        try:
            referrer_id = int(parts[1][4:])
        except ValueError:
            referrer_id = None
    elif len(parts) == 2 and parts[1].startswith("pr_"):
        pr_tracking_code = parts[1][3:32]
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO user_profiles (user_id, referred_by) VALUES ($1, $2) ON CONFLICT (user_id) DO NOTHING", message.from_user.id, referrer_id if referrer_id and referrer_id != message.from_user.id else None)
        if pr_tracking_code:
            campaign_id = await conn.fetchval(
                "SELECT id FROM pr_campaigns WHERE tracking_code=$1 AND status IN ('scheduled','publishing','published')",
                pr_tracking_code
            )
            if campaign_id:
                visit = await conn.fetchval("""
                    INSERT INTO pr_campaign_visits(campaign_id,user_id)
                    VALUES($1,$2) ON CONFLICT DO NOTHING RETURNING campaign_id
                """, campaign_id, message.from_user.id)
                if visit:
                    await conn.execute(
                        "UPDATE pr_campaigns SET starts=starts+1, updated_at=NOW() WHERE id=$1",
                        campaign_id
                    )
    async with pool.acquire() as conn:
        welcome = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key = $1", "welcome_text")
    welcome = welcome or "Добро пожаловать!"
    await message.answer(f"🎄 {welcome}\n\n❄️ Добро пожаловать в новогодний DIGITAL AI!\nВыбери нужный раздел:", reply_markup=main_keyboard())


@dp.message(F.web_app_data)
async def miniapp_data(message: Message):
    try:
        payload = json.loads(message.web_app_data.data)
        if not isinstance(payload, dict):
            raise ValueError("Invalid WebApp payload")
        key = payload.get("key")
        quantity = int(payload.get("quantity", 0))
    except (ValueError, TypeError, AttributeError):
        await message.answer("❌ Не удалось прочитать заказ. Открой магазин ещё раз.")
        return

    if payload.get("action") != "buy" or not isinstance(key, str) or key not in PRODUCTS or quantity not in (5, 10, 15, 20):
        await message.answer("❌ Некорректный заказ. Попробуй выбрать товар заново.")
        return

    item = PRODUCTS[key]
    async with pool.acquire() as conn:
        configured_price = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key=$1", "codex_price")
    price = int(configured_price or item["rub_price"])
    total_amount = quantity * price
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🏦 По реквизитам", callback_data=f"bank:{key}:{quantity}")],
        [InlineKeyboardButton(text="💳 Оплатить с баланса", callback_data=f"balance_pay:{key}:{quantity}")],
        [InlineKeyboardButton(text="⬅️ В магазин", web_app=WebAppInfo(url=f"{PUBLIC_URL}/app"))]
    ])
    await message.answer(
        f"📦 ЗАКАЗ CODEX\n━━━━━━━━━━━━━━━━━━\n"
        f"💻 Товар: {item['name']}\n"
        f"📦 Количество: {quantity} шт.\n"
        f"💰 Цена за штуку: {price} ₽\n"
        f"💳 ИТОГО: {total_amount} ₽\n\n"
        "Выбери способ оплаты:",
        reply_markup=keyboard
    )


@dp.callback_query(F.data == "admin_promos")
async def admin_promos(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT code, discount_percent, uses_count, max_uses, expires_at, is_active
            FROM promo_codes ORDER BY created_at DESC LIMIT 20
        """)
    lines = [
        "🎟 ПРОМОКОДЫ DIGITAL AI",
        "━━━━━━━━━━━━━━━━━━",
        "Нажми «Создать промокод» и отправь параметры одним сообщением.",
        "Формат: КОД СКИДКА% ЛИМИТ ДНИ",
        "Пример: START10 10 100 7",
        "Дни = 0 — без срока действия.",
        ""
    ]
    promo_buttons = []
    if rows:
        for row in rows:
            expiry = row["expires_at"].strftime("%d.%m.%Y") if row["expires_at"] else "без срока"
            state_label = "активен" if row["is_active"] else "выключен"
            lines.append(
                f"{row['code']} — {row['discount_percent']}% "
                f"({row['uses_count']}/{row['max_uses']}) · {state_label} · {expiry}"
            )
            if row["is_active"]:
                promo_buttons.append([
                    InlineKeyboardButton(
                        text=f"⛔ Отключить {row['code']}",
                        callback_data=f"admin_promo_off:{row['code']}"
                    )
                ])
    else:
        lines.append("Промокодов пока нет.")
    keyboard = [
        [InlineKeyboardButton(text="➕ Создать промокод", callback_data="admin_promo_create")],
        *promo_buttons,
        [InlineKeyboardButton(text="🔄 Обновить", callback_data="admin_promos")],
        [InlineKeyboardButton(text="⬅️ Админ-панель", callback_data="admin_home")]
    ]
    await safe_edit_text(
        callback.message,
        "\n".join(lines),
        reply_markup=InlineKeyboardMarkup(inline_keyboard=keyboard)
    )


@dp.callback_query(F.data == "admin_promo_create")
async def admin_promo_create_start(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback)
    await set_user_state(callback.from_user.id, "admin_promo_create")
    await callback.message.answer(
        "➕ СОЗДАНИЕ ПРОМОКОДА\n━━━━━━━━━━━━━━━━━━\n"
        "Отправь одной строкой: КОД СКИДКА% ЛИМИТ ДНИ\n"
        "Например: START10 10 100 7\n\n"
        "Дни = 0 — без срока действия.\n"
        "Для отмены отправь /cancel_promo."
    )


@dp.callback_query(F.data.startswith("admin_promo_off:"))
async def admin_promo_disable_button(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    code = callback.data.split(":", 1)[1].strip().upper()
    async with pool.acquire() as conn:
        updated = await conn.fetchval("""
            UPDATE promo_codes SET is_active = FALSE
            WHERE code = $1 AND is_active = TRUE
            RETURNING code
        """, code)
    await safe_callback_answer(callback, "Промокод отключён." if updated else "Уже отключён.")
    await admin_promos(callback)


@dp.message(Command("cancel_promo"))
async def admin_promo_cancel(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        return
    state = await get_user_state(message.from_user.id)
    if state and state["state_key"] == "admin_promo_create":
        await clear_user_state(message.from_user.id)
    await message.answer("Создание промокода отменено.")


@dp.message(F.text)
async def admin_promo_create_input(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        raise SkipHandler
    state = await get_user_state(message.from_user.id)
    if not state or state["state_key"] != "admin_promo_create":
        raise SkipHandler
    parts = (message.text or "").split()
    if len(parts) != 4:
        await message.answer("Неверный формат. Отправь: КОД СКИДКА% ЛИМИТ ДНИ\nПример: START10 10 100 7")
        return
    code = parts[0].upper()
    try:
        percent, limit, days = map(int, parts[1:])
    except ValueError:
        await message.answer("Скидка, лимит и дни должны быть числами. Попробуй ещё раз.")
        return
    if (
        not code.isascii()
        or not code.replace("_", "").replace("-", "").isalnum()
        or not 3 <= len(code) <= 32
        or not 1 <= percent <= 90
        or not 1 <= limit <= 100000
        or not 0 <= days <= 3650
    ):
        await message.answer("Проверь код (3–32 символа), скидку (1–90%), лимит (1–100000) и срок (0–3650 дней).")
        return
    async with pool.acquire() as conn:
        created = await conn.fetchval("""
            INSERT INTO promo_codes (code, discount_percent, max_uses, expires_at)
            VALUES (
                $1, $2, $3,
                CASE WHEN $4 = 0 THEN NULL ELSE NOW() + ($4 * INTERVAL '1 day') END
            )
            ON CONFLICT (code) DO NOTHING
            RETURNING code
        """, code, percent, limit, days)
    await clear_user_state(message.from_user.id)
    if created:
        await message.answer(
            f"✅ Промокод {code} создан.\nСкидка: {percent}%\n"
            f"Лимит: {limit} использований\n"
            f"Срок: {'без ограничения' if days == 0 else str(days) + ' дн.'}"
        )
    else:
        await message.answer("Такой промокод уже существует. Используй другое название.")
    await message.answer("Управление промокодами:", reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎟 Открыть промокоды", callback_data="admin_promos")]
    ]))


@dp.message(Command("promo_create"))
async def promo_create_command(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        await message.answer("Нет доступа.")
        return
    parts = (message.text or "").split()
    if len(parts) != 5:
        await message.answer(
            "Формат: /promo_create КОД СКИДКА% ЛИМИТ ДНИ\n"
            "Пример: /promo_create START10 10 100 7\n"
            "Укажи 0 в днях, чтобы промокод не истекал."
        )
        return
    code = parts[1].upper()
    try:
        percent, limit, days = map(int, parts[2:])
    except ValueError:
        await message.answer("Скидка, лимит и дни должны быть числами.")
        return
    if (
        not code.isascii()
        or not code.replace("_", "").replace("-", "").isalnum()
        or not 3 <= len(code) <= 32
        or not 1 <= percent <= 90
        or not 1 <= limit <= 100000
        or not 0 <= days <= 3650
    ):
        await message.answer("Проверь код (3–32 символа), скидку (1–90%), лимит и срок (0–3650 дней).")
        return
    async with pool.acquire() as conn:
        created = await conn.fetchval("""
            INSERT INTO promo_codes (code, discount_percent, max_uses, expires_at)
            VALUES (
                $1, $2, $3,
                CASE WHEN $4 = 0 THEN NULL ELSE NOW() + ($4 * INTERVAL '1 day') END
            )
            ON CONFLICT (code) DO NOTHING
            RETURNING code
        """, code, percent, limit, days)
    if created:
        await message.answer(
            f"✅ Промокод {code} создан.\n"
            f"Скидка: {percent}%\nЛимит: {limit} использований\n"
            f"Срок: {'без ограничения' if days == 0 else str(days) + ' дн.'}"
        )
    else:
        await message.answer("Такой промокод уже существует. Используй другое название.")


@dp.message(Command("promo_list"))
async def promo_list_command(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        await message.answer("Нет доступа.")
        return
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT code, discount_percent, uses_count, max_uses, expires_at, is_active
            FROM promo_codes ORDER BY created_at DESC LIMIT 50
        """)
    if not rows:
        await message.answer("Промокодов пока нет.")
        return
    lines = ["🎟 Промокоды DIGITAL AI:"]
    for row in rows:
        expiry = row["expires_at"].strftime("%d.%m.%Y") if row["expires_at"] else "без срока"
        lines.append(
            f"{row['code']} — {row['discount_percent']}% "
            f"({row['uses_count']}/{row['max_uses']}) · "
            f"{'активен' if row['is_active'] else 'выключен'} · {expiry}"
        )
    await message.answer("\n".join(lines))


@dp.message(Command("promo_disable"))
async def promo_disable_command(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        await message.answer("Нет доступа.")
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) != 2:
        await message.answer("Формат: /promo_disable КОД")
        return
    code = parts[1].strip().upper()
    async with pool.acquire() as conn:
        updated = await conn.fetchval("""
            UPDATE promo_codes SET is_active = FALSE
            WHERE code = $1 AND is_active = TRUE
            RETURNING code
        """, code)
    await message.answer(
        f"✅ Промокод {updated} отключён." if updated
        else "Активный промокод с таким кодом не найден."
    )


@dp.message(Command("admin"))
async def admin(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        await message.answer("Нет доступа.")
        return

    dashboard = await admin_dashboard_text()
    await message.answer(
        dashboard,
        reply_markup=admin_keyboard()
    )


@dp.callback_query(F.data == "home")
async def home(callback: CallbackQuery):
    await safe_callback_answer(callback, )
    await clear_user_state(callback.from_user.id)

    await safe_edit_text(callback.message, 
        "🏠 Главное меню Digital Store AI",
        reply_markup=main_keyboard()
    )


@dp.callback_query(F.data == "catalog")
async def catalog(callback: CallbackQuery):
    try:
        await safe_callback_answer(callback, )
    except TelegramBadRequest as error:
        logging.warning("Не удалось ответить на callback каталога: %s", error)

    await callback.message.answer(
        "🛍 Каталог товаров\n\nВыбери товар:",
        reply_markup=catalog_keyboard()
    )





@dp.callback_query(F.data.startswith("product:"))
async def product(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    key = callback.data.split(":", 1)[1]

    if key not in PRODUCTS:
        return

    item = PRODUCTS[key]
    async with pool.acquire() as conn:
        configured_price = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key=$1", "codex_price")
    price = int(configured_price or item["rub_price"])
    min_quantity = int(item["min_quantity"])

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(
                text="5 шт. -- 750 ₽",
                callback_data=f"quantity:{key}:5"
            ),
            InlineKeyboardButton(
                text="10 шт. -- 1500 ₽",
                callback_data=f"quantity:{key}:10"
            )
        ],
        [
            InlineKeyboardButton(
                text="15 шт. -- 2250 ₽",
                callback_data=f"quantity:{key}:15"
            ),
            InlineKeyboardButton(
                text="20 шт. -- 3000 ₽",
                callback_data=f"quantity:{key}:20"
            )
        ],
        [
            InlineKeyboardButton(
                text="⬅️ К каталогу",
                callback_data="catalog"
            )
        ]
    ])

    caption = (
        f"📦 {item['name']}\n\n"
        f"{item['description']}\n\n"
        f"💰 Цена за штуку: {price} ₽\n"
        f"📦 Минимальный заказ: {min_quantity} шт.\n\n"
        f"Выберите количество:"
    )

    try:
        from aiogram.types import FSInputFile

        photo = FSInputFile(item["image"])

        await callback.message.answer_photo(
            photo=photo,
            caption=caption,
            reply_markup=keyboard
        )

    except Exception:
        await callback.message.answer(
            caption,
            reply_markup=keyboard
        )




@dp.callback_query(F.data.startswith("quantity:"))
async def select_quantity(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    try:
        _, key, quantity_str = callback.data.split(":")
        quantity = int(quantity_str)
    except (ValueError, TypeError):
        return

    if key not in PRODUCTS:
        return

    item = PRODUCTS[key]

    min_quantity = int(item["min_quantity"])
    async with pool.acquire() as conn:
        configured_price = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key=$1", "codex_price")
    price = int(configured_price or item["rub_price"])

    if quantity not in (5, 10, 15, 20):
        await callback.message.answer(
            "❌ Доступное количество: 5, 10, 15 или 20 штук."
        )
        return

    total_amount = quantity * price

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(
                text="🏦 По реквизитам",
                callback_data=f"bank:{key}:{quantity}"
            )
        ],
        [
            InlineKeyboardButton(
                text="💳 Оплатить с баланса",
                callback_data=f"balance_pay:{key}:{quantity}"
            )
        ],
        [
            InlineKeyboardButton(
                text="⬅️ Назад",
                callback_data=f"product:{key}"
            )
        ]
    ])

    await callback.message.answer(
        f"📦 ЗАКАЗ CODEX\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💻 Товар: {item['name']}\n"
        f"📦 Количество: {quantity} шт.\n"
        f"💰 Цена за штуку: {price} ₽\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💳 ИТОГО: {total_amount} ₽\n\n"
        f"Выберите способ оплаты:",
        reply_markup=keyboard
    )




@dp.callback_query(F.data.startswith("order:"))
async def create_order(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    key = callback.data.split(":", 1)[1]

    if key not in PRODUCTS:
        return

    item = PRODUCTS[key]

    async with pool.acquire() as conn:
        order_id = await conn.fetchval("""
            INSERT INTO store_orders (
                user_id, product_key, product_name
            )
            VALUES ($1, $2, $3)
            RETURNING id
        """, callback.from_user.id, key, item["name"])

    await callback.message.answer_invoice(
        title=item["name"],
        description=f"Оплата товара {item['name']}",
        payload=f"order:{order_id}",
        provider_token="",
        currency="XTR",
        prices=[
            LabeledPrice(
                label=item["name"],
                amount=item["price"]
            )
        ]
    )




@dp.callback_query(F.data.startswith("bank:"))
async def bank_payment(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    try:
        _, key, quantity_str = callback.data.split(":")
        quantity = int(quantity_str)
    except (ValueError, TypeError):
        return

    if key not in PRODUCTS:
        return

    item = PRODUCTS[key]

    min_quantity = int(item["min_quantity"])
    async with pool.acquire() as conn:
        configured_price = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key=$1", "codex_price")
        sales_enabled = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key=$1", "sales_enabled")
    price = int(configured_price or item["rub_price"])

    if str(sales_enabled or "true").lower() != "true":
        await callback.message.answer("❌ Продажи временно приостановлены.")
        return

    if quantity not in (5, 10, 15, 20) or quantity < min_quantity or price <= 0:
        await callback.message.answer(
            "❌ Некорректное количество или стоимость товара."
        )
        return


    total_amount = quantity * price

    order_id = None
    stock_shortage = False
    duplicate_request = False
    checkout_key = f"tg:{callback.from_user.id}:{callback.message.chat.id}:{callback.message.message_id}:bank"
    async with pool.acquire() as conn:
        async with conn.transaction():
            stock_row = await conn.fetchrow(
                "SELECT stock FROM product_inventory WHERE product_key=$1 FOR UPDATE",
                key
            )
            if not stock_row or int(stock_row["stock"]) < quantity:
                stock_shortage = True
            else:
                order_id = await conn.fetchval("""
                    INSERT INTO store_orders (
                        user_id, product_key, product_name, payment_method,
                        quantity, total_amount, checkout_key
                    )
                    VALUES ($1, $2, $3, 'bank', $4, $5, $6)
                    ON CONFLICT (checkout_key) WHERE checkout_key IS NOT NULL DO NOTHING
                    RETURNING id
                """, callback.from_user.id, key, item["name"], quantity, total_amount, checkout_key)
                if order_id is None:
                    duplicate_request = True
                    order_id = await conn.fetchval(
                        "SELECT id FROM store_orders WHERE checkout_key=$1",
                        checkout_key
                    )
                else:
                    await conn.execute(
                        "UPDATE product_inventory SET stock=stock-$2, updated_at=NOW() WHERE product_key=$1",
                        key, quantity
                    )

    if duplicate_request:
        await callback.message.answer(f"ℹ️ Заказ по этому запросу уже создан: №{order_id}. Повторно остаток не списывался.")
        return

    if stock_shortage:
        await callback.message.answer("❌ Недостаточно товара на складе. Обнови каталог и попробуй снова.")
        return

    await callback.message.answer(
        f"🔴 ALFA BANK\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💳 ОПЛАТА\n\n"
        f"🏦 Банк: АЛЬФА БАНК\n"
        f"💳 Карта: {TOPUP_CARD_NUMBER or 'НЕ НАСТРОЕНА В RENDER'}\n"
        f"👤 Получатель: IVAN IVANOV\n\n"
        f"📦 Товар: {item['name']}\n"
        f"📦 Количество: {quantity} шт.\n"
        f"💰 Цена за штуку: {price} ₽\n"
        f"💳 Итого: {total_amount} ₽\n"
        f"🧾 Заказ №{order_id}\n\n"
        f"🧾 ОТПРАВЬ СКРИНШОТ ЧЕКА НА ПРОВЕРКУ"
    )




@dp.callback_query(F.data.startswith("balance_pay:"))
async def balance_pay(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    try:
        _, key, quantity_str = callback.data.split(":")
        quantity = int(quantity_str)
    except (ValueError, TypeError):
        return

    if key not in PRODUCTS:
        return

    item = PRODUCTS[key]
    user_id = callback.from_user.id

    min_quantity = int(item["min_quantity"])
    async with pool.acquire() as conn:
        configured_price = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key=$1", "codex_price")
        sales_enabled = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key=$1", "sales_enabled")
    price = int(configured_price or item["rub_price"])

    if str(sales_enabled or "true").lower() != "true":
        await callback.message.answer("❌ Продажи временно приостановлены.")
        return

    if quantity not in (5, 10, 15, 20) or quantity < min_quantity or price <= 0:
        await callback.message.answer(
            "❌ Некорректное количество или стоимость товара."
        )
        return


    amount = quantity * price

    stock_shortage = False
    duplicate_request = False
    checkout_key = f"tg:{user_id}:{callback.message.chat.id}:{callback.message.message_id}:balance"
    async with pool.acquire() as conn:
        async with conn.transaction():
            stock_row = await conn.fetchrow(
                "SELECT stock FROM product_inventory WHERE product_key=$1 FOR UPDATE",
                key
            )
            if not stock_row or int(stock_row["stock"]) < quantity:
                stock_shortage = True
                new_balance = None
            else:
                await conn.execute("""
                    INSERT INTO user_balances (user_id)
                    VALUES ($1)
                    ON CONFLICT (user_id) DO NOTHING
                """, user_id)
                balance_row = await conn.fetchrow(
                    "SELECT balance FROM user_balances WHERE user_id=$1 FOR UPDATE",
                    user_id
                )
                if int(balance_row["balance"] or 0) < amount:
                    new_balance = None
                else:
                    order_id = await conn.fetchval("""
                        INSERT INTO store_orders (
                            user_id, product_key, product_name, status,
                            payment_method, paid_at, quantity, total_amount, checkout_key
                        )
                        VALUES ($1, $2, $3, 'new', 'balance', NOW(), $4, $5, $6)
                        ON CONFLICT (checkout_key) WHERE checkout_key IS NOT NULL DO NOTHING
                        RETURNING id
                    """, user_id, key, item["name"], quantity, amount, checkout_key)
                    if order_id is None:
                        duplicate_request = True
                        order_id = await conn.fetchval(
                            "SELECT id FROM store_orders WHERE checkout_key=$1",
                            checkout_key
                        )
                        new_balance = None
                    else:
                        new_balance = await conn.fetchval("""
                            UPDATE user_balances
                            SET balance = balance - $2, updated_at = NOW()
                            WHERE user_id = $1 AND balance >= $2
                            RETURNING balance
                        """, user_id, amount)
                        await conn.execute(
                            "UPDATE product_inventory SET stock=stock-$2, updated_at=NOW() WHERE product_key=$1",
                            key, quantity
                        )
                        await conn.execute("""
                            INSERT INTO balance_transactions (
                                user_id, amount, transaction_type, status,
                                description, completed_at
                            )
                            VALUES ($1, $2, 'purchase', 'completed', $3, NOW())
                        """, user_id, amount, f"Покупка заказа №{order_id}")

    if duplicate_request:
        await callback.message.answer(f"ℹ️ Заказ по этому запросу уже создан: №{order_id}. Повторного списания не было.")
        return

    if stock_shortage:
        await callback.message.answer("❌ Недостаточно товара на складе. Обнови каталог и попробуй снова.")
        return

    if new_balance is None:
        balance = await get_user_balance(user_id)

        await callback.message.answer(
            f"❌ Недостаточно средств.\n\n"
            f"📦 Количество: {quantity} шт.\n"
            f"💰 Стоимость: {amount} ₽\n"
            f"💳 Ваш баланс: {balance} ₽"
        )
        return

    await notify_admins(
        f"🛒 НОВАЯ ОПЛАТА ЗАКАЗА\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🧾 Заказ №{order_id}\n"
        f"👤 Покупатель: {user_id}\n"
        f"📦 Товар: {item['name']}\n"
        f"📦 Количество: {quantity} шт.\n"
        f"💰 Сумма: {amount} ₽\n"
        f"💳 Способ оплаты: Баланс\n"
        f"📌 Статус: Новый",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(
                text="Открыть заказ",
                callback_data=f"admin_order:{order_id}"
            )]
        ])
    )

    await audit_admin_action(user_id, "balance_purchase", f"order_id={order_id}; amount={amount}")
    await fulfill_paid_order(order_id)

    await callback.message.answer(
        f"✅ ОПЛАТА УСПЕШНА!\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📦 Товар: {item['name']}\n"
        f"📦 Количество: {quantity} шт.\n"
        f"🧾 Заказ №{order_id}\n"
        f"💰 Списано: {amount} ₽\n"
        f"💳 Остаток: {new_balance} ₽\n\n"
        f"📌 Статус заказа: Новый"
    )





@dp.pre_checkout_query()
async def pre_checkout(pre_checkout_query: PreCheckoutQuery):
    payload = pre_checkout_query.invoice_payload

    if not payload.startswith("order:"):
        await pre_checkout_query.answer(
            ok=False,
            error_message="Некорректный заказ."
        )
        return

    try:
        order_id = int(payload.split(":", 1)[1])
    except ValueError:
        await pre_checkout_query.answer(
            ok=False,
            error_message="Некорректный номер заказа."
        )
        return

    async with pool.acquire() as conn:
        order = await conn.fetchrow("""
            SELECT id, user_id, product_key, status
            FROM store_orders
            WHERE id = $1
        """, order_id)

    if not order or order["user_id"] != pre_checkout_query.from_user.id:
        await pre_checkout_query.answer(
            ok=False,
            error_message="Заказ не найден."
        )
        return

    if order["status"] != "new":
        await pre_checkout_query.answer(
            ok=False,
            error_message="Этот заказ уже обработан."
        )
        return

    key = order["product_key"]

    if key not in PRODUCTS:
        await pre_checkout_query.answer(
            ok=False,
            error_message="Товар не найден."
        )
        return

    item = PRODUCTS[key]

    if (
        pre_checkout_query.currency != "XTR"
        or pre_checkout_query.total_amount != item["price"]
    ):
        await pre_checkout_query.answer(
            ok=False,
            error_message="Сумма или валюта не совпадает."
        )
        return

    await pre_checkout_query.answer(ok=True)
    

@dp.message(F.successful_payment)
async def successful_payment(message: Message):
    payment = message.successful_payment
    payload = payment.invoice_payload

    if not payload.startswith("order:"):
        logging.error("Некорректный payload платежа: %s", payload)
        await notify_admins(
            f"⚠️ Получен платёж с некорректным payload.\n"
            f"Покупатель: {message.from_user.id}"
        )
        return

    try:
        order_id = int(payload.split(":", 1)[1])
    except ValueError:
        logging.error("Некорректный ID заказа в платеже")
        await notify_admins(
            f"⚠️ Некорректный ID заказа в платеже.\n"
            f"Покупатель: {message.from_user.id}"
        )
        return

    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                order = await conn.fetchrow("""
                    SELECT id, user_id, product_key, status, payment_charge_id
                    FROM store_orders
                    WHERE id = $1
                    FOR UPDATE
                """, order_id)

                if not order:
                    raise ValueError(f"Заказ №{order_id} не найден")

                if order["user_id"] != message.from_user.id:
                    raise ValueError(f"Пользователь не совпадает с заказом №{order_id}")

                key = order["product_key"]

                if key not in PRODUCTS:
                    raise ValueError(
                        f"Неизвестный товар в заказе №{order_id}"
                    )

                if (
                    payment.currency != "XTR"
                    or payment.total_amount != PRODUCTS[key]["price"]
                ):
                    raise ValueError(
                        f"Сумма или валюта не совпадает для заказа №{order_id}"
                    )

                if not payment.telegram_payment_charge_id:
                    raise ValueError(
                        f"Нет ID платежа для заказа №{order_id}"
                    )

                if order["status"] != "new":
                    if order["payment_charge_id"] == payment.telegram_payment_charge_id:
                        logging.warning(
                            "Повторное событие оплаты заказа №%s",
                            order_id
                        )
                        return

                    raise ValueError(
                        f"Заказ №{order_id} уже обработан, "
                        "но получен другой платёж"
                    )

                await conn.execute("""
                    UPDATE store_orders
                    SET status = 'paid',
                        payment_charge_id = $1,
                        paid_at = NOW(),
                        updated_at = NOW()
                    WHERE id = $2
                """,
                    payment.telegram_payment_charge_id,
                    order_id
                )

    except asyncpg.UniqueViolationError:
        logging.exception(
            "Повторный ID платежа для заказа №%s",
            order_id        )
        await notify_admins(
            f"🚨 Ошибка регистрации платежа!\n"
            f"Заказ №{order_id}\n"
            f"Покупатель: {message.from_user.id}\n"
            f"Платёж уже связан с другим заказом. "
            f"Требуется ручная проверка."
        )
        return

    except ValueError as error:
        logging.error("Ошибка платежа: %s", error)
        await notify_admins(
            f"🚨 Проблема с подтверждённым платежом!\n"
            f"Заказ №{order_id}\n"
            f"Покупатель: {message.from_user.id}\n"
            f"Причина: {error}\n"
            f"Требуется ручная проверка."
        )
        return

    except Exception:
        logging.exception(
            "Ошибка обработки успешного платежа заказа №%s",
            order_id
        )
        await notify_admins(
            f"🚨 Не удалось обработать успешный платёж!\n"
            f"Заказ №{order_id}\n"
            f"Покупатель: {message.from_user.id}\n"
            f"Требуется ручная проверка."
        )
        return

    await message.answer(
        f"✅ Оплата заказа №{order_id} успешно получена!\n"
        f"Товар: {PRODUCTS[key]['name']}\n"
        f"Заказ ожидает обработки."
    )

    await notify_admins(
        f"💰 Получена оплата!\n"
        f"Заказ №{order_id}\n"
        f"Товар: {PRODUCTS[key]['name']}\n"
        f"Покупатель: {message.from_user.id}\n"
        f"Сумма: {payment.total_amount} Stars"
    )


@dp.callback_query(F.data == "profile")
async def profile(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    user_id = callback.from_user.id

    balance = await get_user_balance(user_id)

    async with pool.acquire() as conn:
        stats = await conn.fetchrow("""
            SELECT
                COUNT(*) AS total_orders,
                COUNT(*) FILTER (
                    WHERE status = 'done'
                ) AS completed_orders
            FROM store_orders
            WHERE user_id = $1
        """, user_id)

    result = (
        "👤 Личный кабинет\n\n"
        f"🆔 ID: {user_id}\n"
        f"💰 Баланс: {balance} ₽\n\n"
        "📊 Твоя статистика:\n"
        f"📦 Всего заказов: {stats['total_orders']}\n"
        f"✅ Выполнено заказов: {stats['completed_orders']}\n"
    )

    keyboard = [
        [InlineKeyboardButton(
            text="💰 Пополнить баланс",
            callback_data="balance_topup"
        )],
        [InlineKeyboardButton(
            text="📜 История операций",
            callback_data="balance_history"
        )],
        [InlineKeyboardButton(
            text="⬅️ Главное меню",
            callback_data="home"
        )]
    ]

    await safe_edit_text(callback.message, 
        result,
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=keyboard
        )
    )


@dp.callback_query(F.data == "balance_history")
async def balance_history(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    user_id = callback.from_user.id

    async with pool.acquire() as conn:
        transactions = await conn.fetch("""
            SELECT id, amount, transaction_type, status, description, created_at
            FROM balance_transactions
            WHERE user_id = $1
            ORDER BY created_at DESC
            LIMIT 10
        """, user_id)

    if not transactions:
        text = "📜 История операций пока пуста."
    else:
        text = "📜 История операций:\n\n"

        for tx in transactions:
            operation = (
                "Пополнение" if tx["transaction_type"] == "deposit"
                else "Покупка" if tx["transaction_type"] == "purchase"
                else "Возврат"
            )

            status = {
                "pending": "⏳ Ожидает проверки",
                "completed": "✅ Выполнено",
                "rejected": "❌ Отклонено"
            }.get(tx["status"], "Неизвестно")

            text += (
                f"🧾 Операция №{tx['id']}\n"
                f"Тип: {operation}\n"
                f"Сумма: {tx['amount']} ₽\n"
                f"Статус: {status}\n\n"
            )

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="⬅️ Назад в кабинет",
            callback_data="profile"
        )]
    ])

    await safe_edit_text(callback.message, 
        text,
        reply_markup=keyboard
    )



@dp.callback_query(F.data == "balance_topup")
async def balance_topup(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    keyboard = [
        [
            InlineKeyboardButton(
                text="100 ₽",
                callback_data="topup_amount:100"
            ),
            InlineKeyboardButton(
                text="300 ₽",
                callback_data="topup_amount:300"
            )
        ],
        [
            InlineKeyboardButton(
                text="500 ₽",
                callback_data="topup_amount:500"
            ),
            InlineKeyboardButton(
                text="1 000 ₽",
                callback_data="topup_amount:1000"
            )
        ],
        [
            InlineKeyboardButton(
                text="2 000 ₽",
                callback_data="topup_amount:2000"
            )
        ],
        [
            InlineKeyboardButton(
                text="⬅️ Назад",
                callback_data="profile"
            )
        ]
    ]

    await safe_edit_text(callback.message, 
        "💰 Пополнение баланса\n\n"
        "Выбери сумму пополнения:",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=keyboard
        )
    )


@dp.callback_query(F.data.startswith("topup_amount:"))
async def process_topup_amount(callback: CallbackQuery):
    try:
        await safe_callback_answer(callback, )
    except Exception:
        logging.exception("Не удалось ответить на нажатие суммы")

    try:
        amount = int(callback.data.split(":", 1)[1])
    except ValueError:
        return

    if amount not in (100, 300, 500, 1000, 2000):
        return

    user_id = callback.from_user.id

    async with pool.acquire() as conn:
        lifetime_spent = int(await conn.fetchval("""
            SELECT COALESCE(SUM(total_amount),0) FROM store_orders
            WHERE user_id=$1 AND paid_at IS NOT NULL
        """, user_id) or 0)
        tier_name, multiplier = (
            ("Platinum", 1.50) if lifetime_spent >= 15000 else
            ("Gold", 1.40) if lifetime_spent >= 7500 else
            ("Silver", 1.30) if lifetime_spent >= 3000 else
            ("Bronze", 1.20)
        )
        vip_active = bool(await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM user_profiles WHERE user_id=$1 AND vip_until>NOW())",
            user_id
        ))
        if vip_active:
            multiplier += 0.15
        credited_amount = int(amount * multiplier)
        bonus_amount = credited_amount - amount
        transaction_id = await conn.fetchval("""
            INSERT INTO balance_transactions (
                user_id, amount, bonus_amount, credited_amount, bonus_multiplier,
                transaction_type, status, description
            )
            VALUES ($1, $2, $3, $4, $5, 'deposit', 'pending', $6)
            RETURNING id
        """, user_id, amount, bonus_amount, credited_amount, multiplier,
            "Пополнение баланса")

    await safe_edit_text(callback.message, 
        f"🔴 ALFA BANK\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💳 ПОПОЛНЕНИЕ БАЛАНСА\n\n"
        f"🏦 Банк: АЛЬФА БАНК\n"
        f"💳 Карта: XXXX XXXX XXXX XXXX\n"
        f"👤 Получатель: IVAN IVANOV\n\n"
        f"💰 Перевод: {amount} ₽\n"
        f"🎁 Бонус: {bonus_amount} ₽ ({tier_name}{' + VIP' if vip_active else ''}, x{multiplier:g})\n"
        f"💳 К зачислению: {credited_amount} ₽\n"
        f"🧾 Заявка №{transaction_id}\n\n"
        f"Отправка подтверждения доступна\n\n"
    )

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(
                text="✅ Подтвердить",
                callback_data=f"topup_approve:{transaction_id}"
            ),
            InlineKeyboardButton(
                text="❌ Отклонить",
                callback_data=f"topup_reject:{transaction_id}"
            )
        ]
    ])

    await notify_admins(
        f"🆕 Новая заявка на пополнение!\n\n"
        f"🧾 Заявка №{transaction_id}\n"
        f"👤 Пользователь: {user_id}\n"
        f"💰 Перевод: {amount} ₽\n"
        f"🎁 Бонус: {bonus_amount} ₽ ({tier_name}{' + VIP' if vip_active else ''}, x{multiplier:g})\n"
        f"💳 К зачислению: {credited_amount} ₽\n"
        f"⏳ Статус: ожидает проверки\n\n",
        reply_markup=keyboard
    )

@dp.callback_query(F.data.startswith("topup_approve:"))
async def topup_approve(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    if callback.from_user.id not in ADMIN_IDS:
        return

    try:
        transaction_id = int(callback.data.split(":", 1)[1])
    except ValueError:
        return

    async with pool.acquire() as conn:
        async with conn.transaction():

            transaction = await conn.fetchrow("""
                UPDATE balance_transactions
                SET status = 'completed',
                    completed_at = NOW()
                WHERE id = $1
                  AND transaction_type = 'deposit'
                  AND status = 'pending'
                RETURNING user_id, amount, bonus_amount, credited_amount
            """, transaction_id)

            if transaction:
                user_id = transaction["user_id"]
                amount = int(transaction["amount"])
                bonus_amount = int(transaction["bonus_amount"] or 0)
                credited_amount = int(transaction["credited_amount"] or amount)

                await conn.execute("""
                    INSERT INTO user_balances (user_id)
                    VALUES ($1)                    ON CONFLICT (user_id) DO NOTHING
                """, user_id)

                new_balance = await conn.fetchval("""
                    UPDATE user_balances
                    SET balance = balance + $2,
                        updated_at = NOW()
                    WHERE user_id = $1
                    RETURNING balance
                """, user_id, credited_amount)

    if not transaction:
        await safe_edit_text(callback.message, 
            "Заявка уже обработана или не найдена."
        )
        return


    await bot.send_message(
        user_id,
        f"✅ БАЛАНС ПОПОЛНЕН!\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💰 Перевод: {amount} ₽\n"
        f"🎁 Бонус: {bonus_amount} ₽\n"
        f"✅ Зачислено: {credited_amount} ₽\n"
        f"💳 Новый баланс: {new_balance} ₽\n\n"
    )

    await safe_edit_text(callback.message, 
        f"✅ ЗАЯВКА №{transaction_id} ОДОБРЕНА\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💰 Перевод: {amount} ₽\n"
        f"🎁 Бонус: {bonus_amount} ₽\n"
        f"✅ Зачислено: {credited_amount} ₽\n"
        f"💳 Баланс пользователя: {new_balance} ₽"
    )


@dp.callback_query(F.data.startswith("topup_reject:"))
async def topup_reject(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    if callback.from_user.id not in ADMIN_IDS:
        return

    try:
        transaction_id = int(callback.data.split(":", 1)[1])
    except ValueError:
        return

    async with pool.acquire() as conn:
        transaction = await conn.fetchrow("""
            UPDATE balance_transactions
            SET status = 'rejected'
            WHERE id = $1
              AND transaction_type = 'deposit'
              AND status = 'pending'
            RETURNING user_id, amount
        """, transaction_id)

    if not transaction:
        await safe_edit_text(callback.message, 
            "Заявка уже обработана или не найдена."
        )
        return

    await bot.send_message(
        transaction["user_id"],
        f"❌ Заявка №{transaction_id} отклонена.\n"
        f"💰 Сумма: {transaction['amount']} ₽\n"
    )

    await safe_edit_text(callback.message, 
        f"❌ ЗАЯВКА №{transaction_id} ОТКЛОНЕНА\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💰 Сумма: {transaction['amount']} ₽"
    )


    
@dp.callback_query(F.data == "orders")
async def orders(callback: CallbackQuery):
    try:
        await safe_callback_answer(callback, )
    except TelegramBadRequest as error:
        logging.warning("Не удалось ответить на callback: %s", error)

    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, product_name, status
            FROM store_orders
            WHERE user_id = $1
            ORDER BY id DESC
            LIMIT 10
        """, callback.from_user.id)

    logging.info(
        "Статусы заказов в базе: %s",
        [row["status"] for row in rows]
    )

    keyboard = []

    if not rows:
        result = "У тебя пока нет заказов."
    else:
        result = "📦 Твои последние заказы:\n\n"

        for row in rows:
            status = STATUSES.get(
                row["status"], row["status"]
            )

            result += (
                f"№{row['id']} — {row['product_name']}\n"
                f"Статус: {status}\n\n"
            )

            if row["status"] == "done":
                keyboard.append([
                    InlineKeyboardButton(
                        text=f"⭐ Отзыв на заказ №{row['id']}",
                        callback_data=f"review:{row['id']}"
                    )
                ])

    
    keyboard.append([
        InlineKeyboardButton(
            text="⬅️ Главное меню",
            callback_data="home"
        )
    ])

    try:
        await safe_edit_text(callback.message, 
            result,
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=keyboard
            )
        )
    except TelegramBadRequest as error:
        if "message is not modified" in str(error):
            logging.info("Сообщение с заказами уже актуально")
        else:
            raise


@dp.callback_query(F.data == "admin_reviews")
async def admin_reviews(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.")
        return

    await safe_callback_answer(callback, )

    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, order_id, product_name, rating,
                   comment, is_published
            FROM reviews
            ORDER BY created_at DESC
            LIMIT 20
        """)

    if not rows:
        await safe_edit_text(callback.message, 
            "⭐ Отзывов пока нет.",
            reply_markup=back_keyboard()
        )
        return

    for row in rows:
        status = "✅ Опубликован" if row["is_published"] else "🕓 На модерации"

        text = (
            f"📦 Заказ №{row['order_id']}\n"
            f"Товар: {row['product_name']}\n"
            f"Оценка: {'⭐' * row['rating']}\n"
            f"Комментарий: {row['comment'] or 'Без комментария'}\n"
            f"Статус: {status}"
        )

        buttons = []

        if not row["is_published"]:
            buttons.append([
                InlineKeyboardButton(
                    text="✅ Одобрить",
                    callback_data=f"review_approve:{row['id']}"
                ),
                InlineKeyboardButton(
                    text="❌ Отклонить",
                    callback_data=f"review_reject:{row['id']}"
                )
            ])

        await callback.message.answer(
            text,
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=buttons
            ) if buttons else None
        )

@dp.callback_query(F.data.startswith("review_approve:"))
async def review_approve(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.")
        return

    await safe_callback_answer(callback, )

    review_id = int(callback.data.split(":")[1])

    async with pool.acquire() as conn:
        result = await conn.execute("""
            UPDATE reviews
            SET is_published = TRUE
            WHERE id = $1
        """, review_id)

    if result == "UPDATE 1":
        await callback.message.edit_reply_markup(
            reply_markup=None
        )
        await callback.message.answer(
            "✅ Отзыв одобрен и опубликован."
        )
    else:
        await callback.message.answer("Отзыв не найден.")

@dp.callback_query(F.data.startswith("review_reject:"))
async def review_reject(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.")
        return

    await safe_callback_answer(callback, )

    review_id = int(callback.data.split(":")[1])

    async with pool.acquire() as conn:
        result = await conn.execute("""
            DELETE FROM reviews
            WHERE id = $1 AND is_published = FALSE
        """, review_id)

    if result == "DELETE 1":
        await callback.message.edit_reply_markup(
            reply_markup=None
        )
        await callback.message.answer("❌ Отзыв отклонён.")
    else:
        await callback.message.answer(
            "Отзыв не найден или уже опубликован."
        )

@dp.callback_query(F.data.startswith("review:"))
async def review_start(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    order_id = int(callback.data.split(":")[1])

    async with pool.acquire() as conn:
        order = await conn.fetchrow("""
            SELECT id, product_key, product_name, status
            FROM store_orders
            WHERE id = $1 AND user_id = $2
        """, order_id, callback.from_user.id)

        if not order or order["status"] != "done":
            await callback.message.answer(
                "Оставить отзыв можно только на выполненный заказ."
            )
            return

        existing = await conn.fetchval("""
            SELECT id FROM reviews
            WHERE order_id = $1
        """, order_id)

    if existing:
        await callback.message.answer(
            "Ты уже оставил отзыв на этот заказ."
        )
        return

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(
                text=f"{rating} ⭐",
                callback_data=f"review_rate:{order_id}:{rating}"
            )
        ]
        for rating in range(1, 6)
    ])

    await callback.message.answer(
        f"⭐ Оцени товар: {order['product_name']}\n\n"
        "Выбери оценку от 1 до 5 звёзд:",
        reply_markup=keyboard
    )

@dp.callback_query(F.data.startswith("review_rate:"))
async def review_rate(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    _, order_id, rating = callback.data.split(":")
    order_id = int(order_id)
    rating = int(rating)

    if rating < 1 or rating > 5:
        return

    async with pool.acquire() as conn:
        order = await conn.fetchrow("""
            SELECT id, product_key, product_name, status
            FROM store_orders
            WHERE id = $1 AND user_id = $2
        """, order_id, callback.from_user.id)

        if not order or order["status"] != "done":
            await callback.message.answer(
                "Заказ не найден или ещё не выполнен."
            )
            return

        existing = await conn.fetchval("""
            SELECT id FROM reviews
            WHERE order_id = $1
        """, order_id)

    if existing:
        await callback.message.answer(
            "Ты уже оставил отзыв на этот заказ."
        )
        return

    await set_user_state(
        callback.from_user.id,
        "review",
        f"{order_id}:{rating}"
    )

    await callback.message.answer(
        f"Ты поставил {'⭐' * rating}\n\n"
        "Теперь напиши комментарий к товару."
    )

@dp.callback_query(F.data == "public_reviews")
async def public_reviews(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT product_name, rating, comment, created_at
            FROM reviews
            WHERE is_published = TRUE
            ORDER BY created_at DESC
            LIMIT 20
        """)

    if not rows:
        result = "⭐ Пока нет опубликованных отзывов."
    else:
        result = "⭐ Отзывы покупателей\n\n"

        for row in rows:
            result += (
                f"📦 Товар: {row['product_name']}\n"
                f"Оценка: {'⭐' * row['rating']}\n"
                f"Комментарий: {row['comment'] or 'Без комментария'}\n\n"
            )

    await safe_edit_text(callback.message, 
        result,
        reply_markup=back_keyboard()
    )

@dp.callback_query(F.data == "support")
async def support(callback: CallbackQuery):
    await safe_callback_answer(callback, )
    await set_user_state(callback.from_user.id, "support")

    await safe_edit_text(callback.message, 
        "💬 Поддержка Digital Store AI\n\n"
        "Напиши сюда своё сообщение. "
        "Оно будет отправлено администраторам.\n\n"
        "Чтобы выйти из чата, нажми кнопку ниже.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(
                text="Закончить чат",
                callback_data="support_end"
            )],
            [InlineKeyboardButton(
                text="⬅️ Главное меню",
                callback_data="home"
            )]
        ])
    )


@dp.callback_query(F.data == "support_end")
async def support_end(callback: CallbackQuery):
    await safe_callback_answer(callback, )
    await clear_user_state(callback.from_user.id)

    await safe_edit_text(callback.message, 
        "Чат с поддержкой завершён.",
        reply_markup=back_keyboard()
    )


@dp.callback_query(F.data == "help")
async def help_menu(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    await safe_edit_text(callback.message, 
        "ℹ️ Помощь\n\n"
        "Выбери товар в каталоге или напиши "
        "в поддержку, если возник вопрос.",
        reply_markup=back_keyboard()
    )




async def render_admin_orders(message, rows, title, back_data="admin_home"):
    keyboard = []
    for row in rows:
        customer = await get_user_display(row["user_id"])
        keyboard.append([InlineKeyboardButton(
            text=(f"№{row['id']} · {customer} — {row['quantity'] or 1} шт. — "
                  f"{row['total_amount'] or 0} ₽ — {STATUSES.get(row['status'], row['status'])}"),
            callback_data=f"admin_order:{row['id']}"
        )])
    keyboard.append([
        InlineKeyboardButton(text="🔎 Найти по номеру", callback_data="admin_search"),
        InlineKeyboardButton(text="🧭 Фильтр статуса", callback_data="admin_filter")
    ])
    keyboard.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=back_data)])
    await message.edit_text(title, reply_markup=InlineKeyboardMarkup(inline_keyboard=keyboard))


@dp.callback_query(F.data == "admin_orders")
async def admin_orders(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback, )
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, user_id, product_name, status, quantity, total_amount
            FROM store_orders
            ORDER BY CASE WHEN status = 'new' THEN 0 ELSE 1 END, id DESC
            LIMIT 15
        """)
    if not rows:
        await safe_edit_text(callback.message, "Заказов пока нет.", reply_markup=admin_keyboard())
        return
    await render_admin_orders(callback.message, rows, "📦 Последние 15 заказов:")


@dp.callback_query(F.data == "admin_search")
async def admin_search_start(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback, )
    await set_user_state(callback.from_user.id, "admin_order_search")
    await callback.message.answer(
        "🔎 Отправь номер заказа (только цифры).\n"
        "Например: 125\n\nДля отмены используй /cancel_search."
    )


@dp.message(Command("cancel_search"))
async def admin_search_cancel(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        await message.answer("Нет доступа.")
        return
    state = await get_user_state(message.from_user.id)
    if not state or state["state_key"] != "admin_order_search":
        await message.answer("Поиск сейчас не активен.")
        return
    await clear_user_state(message.from_user.id)
    await message.answer("Поиск отменён.")


@dp.callback_query(F.data == "admin_filter")
async def admin_filter_menu(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback, )
    keyboard = [
        [InlineKeyboardButton(text=label, callback_data=f"admin_filter:{key}")]
        for key, label in STATUSES.items()
    ]
    keyboard.append([InlineKeyboardButton(text="⬅️ Все заказы", callback_data="admin_orders")])
    await safe_edit_text(callback.message, 
        "🧭 Выбери статус заказов:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=keyboard)
    )


@dp.callback_query(F.data.startswith("admin_filter:"))
async def admin_filter_status(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    status = callback.data.split(":", 1)[1]
    if status not in STATUSES:
        await safe_callback_answer(callback, "Неизвестный статус.", show_alert=True)
        return
    await safe_callback_answer(callback, )
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, user_id, product_name, status, quantity, total_amount
            FROM store_orders WHERE status = $1
            ORDER BY id DESC LIMIT 15
        """, status)
    if not rows:
        await safe_edit_text(callback.message, 
            f"Заказов со статусом «{STATUSES[status]}» пока нет.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🧭 Другой статус", callback_data="admin_filter")],
                [InlineKeyboardButton(text="⬅️ Все заказы", callback_data="admin_orders")]
            ])
        )
        return
    await render_admin_orders(
        callback.message, rows, f"🧭 Заказы со статусом: {STATUSES[status]}", "admin_filter"
    )


@dp.callback_query(F.data == "admin_new_orders")
async def admin_new_orders(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback, )
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, user_id, product_name, status, quantity, total_amount
            FROM store_orders WHERE status = 'new'
            ORDER BY id DESC LIMIT 15
        """)
    if not rows:
        await safe_edit_text(callback.message, "🆕 Новых заказов пока нет.", reply_markup=admin_keyboard())
        return
    await render_admin_orders(callback.message, rows, "🆕 Новые заказы:", "admin_home")


@dp.callback_query(F.data == "admin_other_orders")
async def admin_other_orders(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback, )
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, user_id, product_name, status, quantity, total_amount
            FROM store_orders
            WHERE status IN ('paid', 'processing', 'ready', 'done', 'cancelled')
            ORDER BY id DESC LIMIT 15
        """)
    if not rows:
        await safe_edit_text(callback.message, "📋 Других заказов пока нет.", reply_markup=admin_keyboard())
        return
    await render_admin_orders(callback.message, rows, "📋 Остальные заказы:", "admin_home")


@dp.callback_query(F.data == "admin_home")
async def admin_home(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    if callback.from_user.id not in ADMIN_IDS:
        return

    dashboard = await admin_dashboard_text()
    await safe_edit_text(callback.message, 
        dashboard,
        reply_markup=admin_keyboard()
    )


@dp.callback_query(F.data == "admin_refresh")
async def admin_refresh(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return

    await safe_callback_answer(callback, "Статистика обновлена.")
    dashboard = await admin_dashboard_text()
    await safe_edit_text(callback.message, 
        dashboard,
        reply_markup=admin_keyboard()
    )


@dp.callback_query(F.data == "admin_stats")
async def admin_stats(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    if callback.from_user.id not in ADMIN_IDS:
        return

    async with pool.acquire() as conn:
        total = await conn.fetchval(
            "SELECT COUNT(*) FROM store_orders"
        )
        new = await conn.fetchval(
            "SELECT COUNT(*) FROM store_orders WHERE status='new'"
        )
        done = await conn.fetchval(
            "SELECT COUNT(*) FROM store_orders WHERE status='done'"
        )

    await safe_edit_text(callback.message, 
        f"📊 Статистика\n\n"
        f"Всего заказов: {total}\n"
        f"Новых: {new}\n"
        f"Выполнено: {done}",
        reply_markup=admin_keyboard()
    )

@dp.callback_query(F.data == "admin_receipts")
async def admin_receipts(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return

    # Сразу закрываем индикатор загрузки Telegram, затем выполняем запрос.
    await safe_callback_answer(callback, "Загружаю чеки...")
    logging.info(
        "Admin receipts opened by admin_id=%s",
        callback.from_user.id
    )

    try:
        async with pool.acquire(timeout=8) as conn:
            rows = await asyncio.wait_for(
                conn.fetch("""
                    SELECT id, user_id, product_name, status, quantity, total_amount
                    FROM store_orders
                    WHERE status = 'new'
                      AND payment_method = 'bank'
                      AND receipt_file_id IS NOT NULL
                    ORDER BY id DESC
                    LIMIT 30
                """),
                timeout=10
            )

        if not rows:
            await safe_edit_text(callback.message, 
                "🧾 Чеков, ожидающих проверки, нет.",
                reply_markup=admin_keyboard()
            )
            return

        await render_admin_orders(
            callback.message,
            rows,
            f"🧾 Чеки ожидают проверки: {len(rows)}"
        )

    except asyncio.TimeoutError:
        logging.exception("Timeout while loading admin receipts")
        await callback.message.answer(
            "⏳ База данных отвечает слишком долго. Попробуй обновить раздел через несколько секунд."
        )
    except Exception:
        logging.exception("Failed to load admin receipts")
        await callback.message.answer(
            "❌ Не удалось загрузить чеки. Ошибка записана в журнал Render. "
            "Проверь последние логи сервиса."
        )


@dp.callback_query(F.data == "admin_finance")
async def admin_finance(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback, )
    async with pool.acquire() as conn:
        total_paid = await conn.fetchval("""
            SELECT COALESCE(SUM(total_amount), 0)
            FROM store_orders WHERE paid_at IS NOT NULL
        """)
        today_paid = await conn.fetchval("""
            SELECT COALESCE(SUM(total_amount), 0)
            FROM store_orders WHERE paid_at >= CURRENT_DATE
        """)
        bank_paid = await conn.fetchval("""
            SELECT COALESCE(SUM(total_amount), 0)
            FROM store_orders
            WHERE paid_at IS NOT NULL AND payment_method = 'bank'
        """)
        balance_paid = await conn.fetchval("""
            SELECT COALESCE(SUM(total_amount), 0)
            FROM store_orders
            WHERE paid_at IS NOT NULL AND payment_method = 'balance'
        """)
        balances_total = await conn.fetchval("""
            SELECT COALESCE(SUM(balance), 0) FROM user_balances
        """)
        users_total = await conn.fetchval("""
            SELECT COUNT(*) FROM user_balances
        """)
        pending_receipts = await conn.fetchval("""
            SELECT COUNT(*) FROM store_orders
            WHERE status = 'new' AND payment_method = 'bank'
              AND receipt_file_id IS NOT NULL
        """)
    fmt = lambda value: f"{int(value or 0):,}".replace(",", " ")
    await safe_edit_text(callback.message, 
        "💰 ФИНАНСЫ DIGITAL AI\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💵 Всего оплачено: {fmt(total_paid)} ₽\n"
        f"📅 Сегодня: {fmt(today_paid)} ₽\n"
        f"🏦 Переводы: {fmt(bank_paid)} ₽\n"
        f"💳 Оплата балансом: {fmt(balance_paid)} ₽\n"
        f"👛 Остаток балансов клиентов: {fmt(balances_total)} ₽\n"
        f"👥 Аккаунтов с балансом: {users_total}\n"
        f"🧾 Чеков на проверке: {pending_receipts}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🧾 Проверить чеки", callback_data="admin_receipts")],
            [InlineKeyboardButton(text="🔄 Обновить", callback_data="admin_finance")],
            [InlineKeyboardButton(text="⬅️ Админ-панель", callback_data="admin_home")]
        ])
    )


@dp.callback_query(F.data == "admin_backup")
async def admin_backup(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return

    await safe_callback_answer(callback, "Создаю резервную копию...")
    table_names = [
        "store_orders",
        "promo_codes",
        "promo_redemptions",
        "store_settings",
        "product_inventory",
        "user_profiles",
        "user_notifications",
        "support_tickets",
        "support_messages",
        "store_order_status_history",
        "support_message_links",
        "reviews",
        "user_balances",
        "balance_transactions",
        "bot_user_states",
        "codex_tokens",
        "order_deliveries",
        "admin_audit_log",
        "system_health_events",
        "miniapp_idempotency_keys"
    ]

    backup = {
        "project": "DIGITAL AI",
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "tables": {}
    }

    async with pool.acquire() as conn:
        for table_name in table_names:
            rows = await conn.fetch(f'SELECT * FROM "{table_name}"')
            backup["tables"][table_name] = [dict(row) for row in rows]

    content = json.dumps(backup, ensure_ascii=False, indent=2, default=str)
    document = BufferedInputFile(
        content.encode("utf-8"),
        filename="digital_ai_backup.json"
    )
    await callback.message.answer_document(
        document,
        caption="💾 Резервная копия DIGITAL AI. Храни этот файл в безопасном месте."
    )


@dp.callback_query(F.data == "setting_name")
async def setting_name(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return

    await set_user_state(callback.from_user.id, "admin_setting", "store_name")
    await safe_callback_answer(callback, )
    await callback.message.answer("Отправь новое название магазина текстовым сообщением.")


@dp.callback_query(F.data == "setting_welcome")
async def setting_welcome(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return

    await set_user_state(callback.from_user.id, "admin_setting", "welcome_text")
    await safe_callback_answer(callback, )
    await callback.message.answer("Отправь новый текст приветствия текстовым сообщением.")


@dp.callback_query(F.data == "admin_notifications")
async def admin_notifications(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback)
    async with pool.acquire() as conn:
        counts = await conn.fetchrow("""
            SELECT
                (SELECT COUNT(*) FROM store_orders WHERE status='new') AS orders,
                (SELECT COUNT(*) FROM store_orders
                 WHERE status='new' AND payment_method='bank'
                   AND receipt_file_id IS NOT NULL) AS receipts,
                (SELECT COUNT(*) FROM support_tickets WHERE status='open') AS tickets,
                (SELECT COUNT(*) FROM support_tickets
                 WHERE status='open' AND priority=TRUE) AS vip_tickets,
                (SELECT COUNT(*) FROM balance_transactions
                 WHERE transaction_type='deposit' AND status='pending') AS topups,
                (SELECT COUNT(*) FROM refund_requests
                 WHERE status='pending') AS refunds,
                (SELECT COUNT(*) FROM system_health_events
                 WHERE status IN ('error','failed','critical')
                   AND created_at >= NOW()-INTERVAL '24 hours') AS errors,
                (SELECT COUNT(*) FROM order_deliveries
                 WHERE delivery_status='failed') AS failed_deliveries
        """)
        orders = counts["orders"]
        receipts = counts["receipts"]
        tickets = counts["tickets"]
        vip_tickets = counts["vip_tickets"]
        topups = counts["topups"]
        refunds = counts["refunds"]
        errors = counts["errors"]
        failed_deliveries = counts["failed_deliveries"]
    await safe_edit_text(callback.message,
        "🔔 ЦЕНТР УВЕДОМЛЕНИЙ\n━━━━━━━━━━━━━━━━━━\n"
        f"📦 Новые заказы: {orders}\n"
        f"🧾 Чеки на проверке: {receipts}\n"
        f"💰 Пополнения ожидают проверки: {topups}\n"
        f"↩️ Новые заявки на возврат: {refunds}\n"
        f"💬 Открытые обращения: {tickets} (VIP: {vip_tickets})\n"
        f"⚠️ Ошибки за 24 часа: {errors}\n"
        f"🚨 Неудачные выдачи: {failed_deliveries}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="📦 Новые заказы", callback_data="admin_new_orders"),
             InlineKeyboardButton(text="🧾 Чеки", callback_data="admin_receipts")],
            [InlineKeyboardButton(text="💰 Пополнения", web_app=WebAppInfo(url=f"{PUBLIC_URL}/app"))],
            [InlineKeyboardButton(text="↩️ Возвраты", web_app=WebAppInfo(url=f"{PUBLIC_URL}/app"))],
            [InlineKeyboardButton(text="⚙️ Состояние системы", web_app=WebAppInfo(url=f"{PUBLIC_URL}/app"))],
            [InlineKeyboardButton(text="⬅️ Админ-панель", callback_data="admin_home")]
        ])
    )

@dp.callback_query(F.data == "admin_analytics")
async def admin_analytics(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback)
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT
              COALESCE(SUM(total_amount) FILTER (WHERE paid_at >= CURRENT_DATE), 0) AS day,
              COALESCE(SUM(total_amount) FILTER (WHERE paid_at >= NOW() - INTERVAL '7 days'), 0) AS week,
              COALESCE(SUM(total_amount) FILTER (WHERE paid_at >= NOW() - INTERVAL '30 days'), 0) AS month,
              COUNT(*) FILTER (WHERE paid_at IS NOT NULL) AS paid_orders,
              COUNT(DISTINCT user_id) FILTER (WHERE paid_at IS NOT NULL) AS buyers,
              COALESCE(AVG(total_amount) FILTER (WHERE paid_at IS NOT NULL), 0) AS average
            FROM store_orders
        """)
    fmt = lambda value: f"{int(value or 0):,}".replace(",", " ")
    await safe_edit_text(callback.message,
        "📈 АНАЛИТИКА DIGITAL AI\n━━━━━━━━━━━━━━━━━━\n"
        f"Сегодня: {fmt(row['day'])} ₽\n"
        f"7 дней: {fmt(row['week'])} ₽\n"
        f"30 дней: {fmt(row['month'])} ₽\n"
        f"Оплаченных заказов: {row['paid_orders']}\n"
        f"Покупателей: {row['buyers']}\n"
        f"Средний чек: {fmt(row['average'])} ₽",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔄 Обновить", callback_data="admin_analytics")],
            [InlineKeyboardButton(text="⬅️ Админ-панель", callback_data="admin_home")]
        ])
    )


@dp.callback_query(F.data == "admin_inventory")
async def admin_inventory(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback)
    async with pool.acquire() as conn:
        stock = await conn.fetchval("SELECT stock FROM product_inventory WHERE product_key='codex'")
        price = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key='codex_price'")
        enabled = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key='sales_enabled'")
    await safe_edit_text(callback.message,
        "📦 УПРАВЛЕНИЕ МАГАЗИНОМ\n━━━━━━━━━━━━━━━━━━\n"
        f"Остаток Codex: {int(stock or 0)} шт.\nЦена: {price or 150} ₽/шт.\n"
        f"Продажи: {'включены' if str(enabled or 'true').lower() == 'true' else 'приостановлены'}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔐 Загрузить токены", callback_data="admin_tokens_import")],
            [InlineKeyboardButton(text="✏️ Изменить остаток", callback_data="inventory_set")],
            [InlineKeyboardButton(text="💰 Изменить цену", callback_data="setting_price")],
            [InlineKeyboardButton(text="⏯ Вкл./выкл. продажи", callback_data="setting_sales_toggle")],
            [InlineKeyboardButton(text="⬅️ Админ-панель", callback_data="admin_home")]
        ])
    )


@dp.callback_query(F.data == "admin_tokens_import")
async def admin_tokens_import(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await safe_callback_answer(callback)
    await callback.message.answer(
        "🔐 Безопасная загрузка склада доступна в Mini App. "
        "Открой «DIGITAL AI» через главное меню бота — раздел импорта появится только у администратора. "
        "Не отправляй токены текстом или файлами в Telegram-чат."
    )


@dp.callback_query(F.data == "inventory_set")
async def inventory_set_start(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await set_user_state(callback.from_user.id, "admin_inventory_set")
    await safe_callback_answer(callback)
    await callback.message.answer("Отправь новый остаток Codex (целое число от 0 до 1 000 000).")


@dp.callback_query(F.data == "setting_price")
async def setting_price_start(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    await set_user_state(callback.from_user.id, "admin_setting", "codex_price")
    await safe_callback_answer(callback)
    await callback.message.answer("Отправь новую цену за единицу в рублях (1–1 000 000).")


@dp.callback_query(F.data == "setting_sales_toggle")
async def setting_sales_toggle(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.", show_alert=True)
        return
    async with pool.acquire() as conn:
        current = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key='sales_enabled'")
        new_value = "false" if str(current or "true").lower() == "true" else "true"
        await conn.execute("""
            INSERT INTO store_settings (setting_key, setting_value) VALUES ('sales_enabled', $1)
            ON CONFLICT (setting_key) DO UPDATE SET setting_value=EXCLUDED.setting_value
        """, new_value)
    await safe_callback_answer(callback, "Настройка обновлена.")
    await admin_inventory(callback)

@dp.callback_query(F.data == "admin_settings")
async def admin_settings(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.")
        return

    await safe_callback_answer(callback, )

    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT setting_key, setting_value
            FROM store_settings
        """)

    settings = {
        row["setting_key"]: row["setting_value"]
        for row in rows
    }

    store_name = settings.get("store_name", "Digital Store AI")
    welcome = settings.get("welcome_text", "Добро пожаловать!")

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="✏️ Изменить название",
            callback_data="setting_name"
        )],
        [InlineKeyboardButton(
            text="✏️ Изменить приветствие",
            callback_data="setting_welcome"
        )],
        [InlineKeyboardButton(
            text="⬅️ Назад",
            callback_data="admin_home"
        )]
    ])

    await safe_edit_text(callback.message, 
        f"⚙️ Настройки магазина\n\n"
        f"Название: {store_name}\n"
        f"Приветствие: {welcome}",
        reply_markup=keyboard
    )


@dp.callback_query(F.data.startswith("receipt_approve:"))
async def receipt_approve(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.")
        return

    await safe_callback_answer(callback, )

    try:
        order_id = int(callback.data.split(":")[1])
    except (ValueError, IndexError):
        return

    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("""
                UPDATE store_orders
                SET status = 'paid',
                    paid_at = NOW(),
                    updated_at = NOW()
                WHERE id = $1
                  AND payment_method = 'bank'
                  AND status = 'new'
                  AND receipt_file_id IS NOT NULL
                RETURNING user_id, product_name, quantity, total_amount
            """, order_id)

            if row:
                await conn.execute("""
                    INSERT INTO store_order_status_history (order_id, status)
                    VALUES ($1, 'paid')
                """, order_id)

    if not row:
        await callback.message.answer("Чек уже обработан или заказ не найден.")
        return

    try:
        await bot.send_message(
            row["user_id"],
            f"✅ Оплата заказа №{order_id} подтверждена!\n\n"
            f"Товар: {row['product_name']}\n"
            f"Количество: {row['quantity']} шт.\n"
            f"Сумма: {row['total_amount']} ₽\n"
            "Заказ передан в обработку."
        )
    except Exception:
        logging.exception("Не удалось уведомить покупателя о подтверждении чека")

    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.message.answer(f"✅ Оплата заказа №{order_id} подтверждена.")
    await audit_admin_action(callback.from_user.id, "receipt_approved", f"order_id={order_id}")
    await fulfill_paid_order(order_id)


@dp.callback_query(F.data.startswith("receipt_reject:"))
async def receipt_reject(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.")
        return

    await safe_callback_answer(callback, )

    try:
        order_id = int(callback.data.split(":")[1])
    except (ValueError, IndexError):
        return

    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("""
                UPDATE store_orders
                SET status = 'cancelled',
                    updated_at = NOW()
                WHERE id = $1
                  AND payment_method = 'bank'
                  AND status = 'new'
                  AND receipt_file_id IS NOT NULL
                RETURNING user_id, product_name, product_key, quantity, total_amount
            """, order_id)

            if row:
                await conn.execute("""
                    INSERT INTO store_order_status_history (order_id, status)
                    VALUES ($1, 'cancelled')
                """, order_id)
                if row["product_key"] == "codex":
                    await conn.execute("UPDATE product_inventory SET stock=stock+$1, updated_at=NOW() WHERE product_key='codex'", row["quantity"])

    if not row:
        await callback.message.answer("Чек уже обработан или заказ не найден.")
        return

    try:
        await bot.send_message(
            row["user_id"],
            f"❌ Чек по заказу №{order_id} не подтверждён.\n"
            "Пожалуйста, свяжись с поддержкой для уточнения."
        )
    except Exception:
        logging.exception("Не удалось уведомить покупателя об отклонении чека")

    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.message.answer(f"❌ Чек по заказу №{order_id} отклонён.")


@dp.callback_query(F.data.startswith("admin_order:"))
async def admin_order(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    if callback.from_user.id not in ADMIN_IDS:
        return

    try:
        order_id = int(callback.data.split(":")[1])
    except (ValueError, IndexError):
        return

    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT *
            FROM store_orders
            WHERE id = $1
        """, order_id)

    if not row:
        await callback.message.answer("Заказ не найден.")
        return

    status = STATUSES.get(row["status"], row["status"])

    quantity = row["quantity"] or 1
    total_amount = row["total_amount"] or 0
    price = total_amount // quantity if quantity else 0

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="🕒 В обработке",
            callback_data=f"status:{order_id}:processing"
        )],
        [InlineKeyboardButton(
            text="📦 Готов",
            callback_data=f"status:{order_id}:ready"
        )],
        [InlineKeyboardButton(
            text="✅ Выполнен",
            callback_data=f"status:{order_id}:done"
        )],
        [InlineKeyboardButton(
            text="❌ Отменён",
            callback_data=f"status:{order_id}:cancelled"
        )],
        [InlineKeyboardButton(
            text="✉️ Выдать сообщение покупателю",
            callback_data=f"deliver:{order_id}"
        )],
        [InlineKeyboardButton(
            text="⬅️ К заказам",
            callback_data="admin_orders"
        )]
    ])

    if (
        row["payment_method"] == "bank"
        and row["status"] == "new"
        and row["receipt_file_id"]
    ):
        keyboard.inline_keyboard.insert(0, [
            InlineKeyboardButton(
                text="✅ Подтвердить чек",
                callback_data=f"receipt_approve:{order_id}"
            ),
            InlineKeyboardButton(
                text="❌ Отклонить чек",
                callback_data=f"receipt_reject:{order_id}"
            )
        ])

    await safe_edit_text(callback.message, 
        f"📦 Заказ №{order_id}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"Товар: {row['product_name']}\n"
        f"Количество: {quantity} шт.\n"
        f"Цена за штуку: {price} ₽\n"
        f"Итого: {total_amount} ₽\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"Покупатель: {await get_user_display(row['user_id'])}\n"
        f"Статус: {status}\n"
        f"Сообщение: {row['delivery_note'] or 'Нет'}",
        reply_markup=keyboard
    )




@dp.callback_query(F.data.startswith("status:"))
async def change_status(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await safe_callback_answer(callback, "Нет доступа.")
        return

    await safe_callback_answer(callback, )

    try:
        _, order_id_str, new_status = callback.data.split(":")
        order_id = int(order_id_str)
    except (ValueError, TypeError):
        return

    if new_status not in STATUSES:
        return

    async with pool.acquire() as conn:
        async with conn.transaction():
            old_order = await conn.fetchrow("SELECT status, product_key, quantity, points_redeemed FROM store_orders WHERE id=$1 FOR UPDATE", order_id)
            row = await conn.fetchrow("""
                UPDATE store_orders
                SET status = $1, updated_at = NOW()
                WHERE id = $2
                RETURNING
                    user_id,
                    product_name,
                    quantity,
                    total_amount
            """, new_status, order_id)

            if row:
                await conn.execute("""
                    INSERT INTO store_order_status_history (
                        order_id, status
                    )
                    VALUES ($1, $2)
                """, order_id, new_status)
                if new_status == "done":
                    await reward_referrer(conn, row["user_id"], order_id)
                    await award_loyalty_for_order(conn, int(row["user_id"]), order_id, int(row["total_amount"] or 0))
                if new_status == "cancelled" and old_order and old_order["status"] != "cancelled":
                    await conn.execute("UPDATE product_inventory SET stock=stock+$2, updated_at=NOW() WHERE product_key=$1", old_order["product_key"], old_order["quantity"])
                    points_back = int(old_order["points_redeemed"] or 0)
                    if points_back:
                        await conn.execute("""
                            INSERT INTO loyalty_accounts(user_id, points, lifetime_earned)
                            VALUES($1, $2, 0)
                            ON CONFLICT(user_id) DO UPDATE
                            SET points=loyalty_accounts.points+EXCLUDED.points, updated_at=NOW()
                        """, row["user_id"], points_back)
                        await conn.execute("""
                            INSERT INTO loyalty_transactions(user_id, points, transaction_type, description)
                            VALUES($1, $2, 'admin', $3)
                        """, row["user_id"], points_back, f"Возврат баллов за отменённый заказ №{order_id}")
                await conn.execute("INSERT INTO user_notifications (user_id, title, body) VALUES ($1, $2, $3)", row["user_id"], "📦 Статус заказа обновлён", f"Заказ №{order_id}: {STATUSES[new_status]}")

    if row:
        await audit_admin_action(callback.from_user.id, "order_status_changed", f"order_id={order_id}; status={new_status}")
        try:
            await bot.send_message(
                row["user_id"],
                f"📦 Обновление заказа №{order_id}\n\n"
                f"Товар: {row['product_name']}\n"
                f"Количество: {row['quantity']} шт.\n"
                f"Сумма: {row['total_amount']} ₽\n"
                f"Новый статус: {STATUSES[new_status]}"
            )
        except Exception:
            logging.exception("Не удалось уведомить покупателя")

        await callback.message.answer(
            f"✅ Статус заказа №{order_id} изменён."
        )
    else:
        await callback.message.answer("Заказ не найден.")




@dp.callback_query(F.data.startswith("deliver:"))
async def deliver_start(callback: CallbackQuery):
    await safe_callback_answer(callback, )

    if callback.from_user.id not in ADMIN_IDS:
        return

    try:
        order_id = int(callback.data.split(":")[1])
    except (ValueError, IndexError):
        return

    await set_user_state(
        callback.from_user.id,
        "delivery",
        str(order_id)
    )

    await callback.message.answer(
        f"Напиши сообщение для покупателя по заказу №{order_id}.\n"
        "Следующее текстовое сообщение будет отправлено покупателю.\n"
        "Для отмены напиши /cancel_delivery"
    )



@dp.message(Command("cancel_delivery"))
async def cancel_delivery(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        await message.answer("Нет доступа.")
        return

    state = await get_user_state(message.from_user.id)
    if not state or state["state_key"] != "delivery":
        await message.answer("Нет активной выдачи заказа.")
        return

    await clear_user_state(message.from_user.id)
    await message.answer("Выдача отменена.")



@dp.message(F.document)
async def handle_digital_product_pdf_upload(message: Message):
    user_id = message.from_user.id
    caption = (message.caption or "").strip().split()
    if user_id not in ADMIN_IDS or len(caption) != 2 or caption[0].lower() not in ("/setpdf", "setpdf"):
        raise SkipHandler
    product_key = caption[1].lower()
    if product_key not in DIGITAL_PRODUCTS:
        await message.answer("Неизвестный товар. Ключи: prompt_starter, codex_master, ai_ultimate.")
        return
    document = message.document
    file_name = document.file_name or "digital_product.pdf"
    if not file_name.lower().endswith(".pdf") or (document.mime_type and document.mime_type != "application/pdf"):
        await message.answer("Нужен PDF-файл. Отправь документ с подписью /setpdf " + product_key)
        return
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO digital_product_files(product_key,file_id,file_name,updated_at)
               VALUES($1,$2,$3,NOW())
               ON CONFLICT(product_key) DO UPDATE SET file_id=EXCLUDED.file_id,file_name=EXCLUDED.file_name,updated_at=NOW()""",
            product_key, document.file_id, file_name
        )
    await audit_admin_action(user_id, "digital_product_file_uploaded", f"product={product_key}; file={file_name}")
    await message.answer(f"✅ PDF для {DIGITAL_PRODUCTS[product_key]['name']} сохранён. Автовыдача включена.")


@dp.message(F.photo)
async def handle_receipt_photo(message: Message):
    user_id = message.from_user.id
    file_id = message.photo[-1].file_id

    # Ищем ожидающий банковский заказ в PostgreSQL, а не в памяти.
    # Поэтому ожидание чека сохраняется после перезапуска Render.
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            UPDATE store_orders
            SET receipt_file_id = $1,
                receipt_submitted_at = NOW(),
                updated_at = NOW()
            WHERE id = (
                SELECT id
                FROM store_orders
                WHERE user_id = $2
                  AND payment_method = 'bank'
                  AND status = 'new'
                  AND receipt_file_id IS NULL
                ORDER BY id DESC
                LIMIT 1
            )
              AND user_id = $2
              AND payment_method = 'bank'
              AND status = 'new'
              AND receipt_file_id IS NULL
            RETURNING id, product_name, quantity, total_amount
        """, file_id, user_id)

    if not row:
        return

    order_id = row["id"]
    sent = 0

    for admin_id in ADMIN_IDS:
        try:
            receipt_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="✅ Подтвердить оплату",
                        callback_data=f"receipt_approve:{order_id}"
                    )
                ],
                [
                    InlineKeyboardButton(
                        text="❌ Отклонить чек",
                        callback_data=f"receipt_reject:{order_id}"
                    )
                ]
            ])

            await bot.send_photo(
                admin_id,
                photo=file_id,
                caption=(
                    f"🧾 ЧЕК НА ПРОВЕРКУ\n"
                    f"━━━━━━━━━━━━━━━━━━\n"
                    f"Заказ №{order_id}\n"
                    f"Товар: {row['product_name']}\n"
                    f"Количество: {row['quantity']} шт.\n"
                    f"Сумма: {row['total_amount']} ₽\n"
                    f"Покупатель: {user_id}"
                ),
                reply_markup=receipt_keyboard
            )
            sent += 1
        except Exception:
            logging.exception(
                "Не удалось отправить изображение админу %s",
                admin_id
            )

    if sent:
        await message.answer(
            "✅ Чек отправлен администраторам на проверку."
        )
    else:
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE store_orders
                SET receipt_file_id = NULL,
                    receipt_submitted_at = NULL,
                    updated_at = NOW()
                WHERE id = $1
                  AND user_id = $2
                  AND status = 'new'
            """, order_id, user_id)

        await message.answer(
            "❌ Не удалось отправить чек администраторам. "
            "Попробуй отправить фото ещё раз."
        )


@dp.message()
async def handle_text(message: Message):
    user_id = message.from_user.id
    text_value = message.text or ""

    
    user_state = await get_user_state(user_id)

    if user_id in ADMIN_IDS and user_state and user_state["state_key"] == "admin_inventory_set":
        raw = text_value.strip()
        if not raw.isdigit() or not 0 <= int(raw) <= 1000000:
            await message.answer("Введи целое число от 0 до 1 000 000.")
            return
        async with pool.acquire() as conn:
            await conn.execute("UPDATE product_inventory SET stock=$1, updated_at=NOW() WHERE product_key='codex'", int(raw))
        await clear_user_state(user_id)
        await message.answer(f"Остаток Codex обновлён: {int(raw)} шт.")
        return

    if (
        user_id in ADMIN_IDS
        and user_state
        and user_state["state_key"] == "admin_order_search"
    ):
        search_value = text_value.strip()
        if not search_value.isdigit():
            await message.answer(
                "❌ Номер заказа должен содержать только цифры. "
                "Отправь номер ещё раз или используй /cancel_search."
            )
            return
        order_id = int(search_value)
        async with pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT id, user_id, product_name, status, quantity, total_amount
                FROM store_orders WHERE id = $1
            """, order_id)
        await clear_user_state(user_id)
        if not row:
            await message.answer(f"Заказ №{order_id} не найден. Открой админ-панель и попробуй снова.")
            return
        await message.answer(
            f"🔎 Найден заказ №{row['id']}\n"
            f"Товар: {row['product_name']}\n"
            f"Покупатель: {await get_user_display(row['user_id'])}\n"
            f"Количество: {row['quantity']} шт.\n"
            f"Сумма: {row['total_amount']} ₽\n"
            f"Статус: {STATUSES.get(row['status'], row['status'])}",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="📦 Открыть заказ", callback_data=f"admin_order:{row['id']}")],
                [InlineKeyboardButton(text="📋 К списку заказов", callback_data="admin_orders")]
            ])
        )
        return

    if (
        user_id in ADMIN_IDS
        and user_state
        and user_state["state_key"] == "admin_setting"
    ):
        setting_key = user_state["state_value"]
        if setting_key not in ("store_name", "welcome_text", "codex_price"):
            await clear_user_state(user_id)
            await message.answer("Настройка не найдена. Открой раздел настроек заново.")
            return

        value = text_value.strip()
        if not value:
            await message.answer("Значение не должно быть пустым. Отправь текст ещё раз.")
            return
        if setting_key == "codex_price":
            if not value.isdigit() or not 1 <= int(value) <= 1000000:
                await message.answer("Цена должна быть целым числом от 1 до 1 000 000.")
                return
        elif len(value) > 2000:
            await message.answer("Слишком длинный текст. Максимум 2000 символов.")
            return

        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO store_settings (setting_key, setting_value)
                VALUES ($1, $2)
                ON CONFLICT (setting_key)
                DO UPDATE SET setting_value = EXCLUDED.setting_value
            """, setting_key, value)

        await clear_user_state(user_id)
        await message.answer("✅ Настройка сохранена.")
        return

    if (
        user_id in ADMIN_IDS
        and user_state
        and user_state["state_key"] == "delivery"
    ):

        if not text_value.strip():
            await message.answer(
                "❌ Отправь именно текстовое сообщение для покупателя."
            )
            return

        try:
            order_id = int(user_state["state_value"])
        except (TypeError, ValueError):
            await clear_user_state(user_id)
            await message.answer("Не удалось определить заказ. Начни выдачу заново.")
            return

        await clear_user_state(user_id)

        async with pool.acquire() as conn:
            row = await conn.fetchrow("""
                UPDATE store_orders
                SET delivery_note = $1,
                    status = 'ready',
                    updated_at = NOW()
                WHERE id = $2
                RETURNING user_id, product_name
            """, text_value, order_id)

        if row:
            await bot.send_message(
                row["user_id"],
                f"📦 Сообщение по заказу №{order_id}\n\n"
                f"{text_value}"
            )
            await message.answer("Сообщение отправлено покупателю.")
        else:
            await message.answer("Заказ не найден.")
        return


    # Ответ администратора на сообщение покупателя
    if user_id in ADMIN_IDS and message.reply_to_message:
        replied_id = message.reply_to_message.message_id

        async with pool.acquire() as conn:
            target_user = await conn.fetchval("""
                SELECT user_id
                FROM support_message_links
                WHERE admin_message_id = $1
            """, replied_id)

        if target_user:
            try:
                async with pool.acquire() as conn:
                    ticket_id = await conn.fetchval(
                        "SELECT ticket_id FROM support_message_links WHERE admin_message_id=$1",
                        replied_id
                    )
                    if ticket_id:
                        await conn.execute(
                            "INSERT INTO support_messages (ticket_id, sender_type, sender_id, message) VALUES ($1, 'admin', $2, $3)",
                            ticket_id, user_id, text_value.strip()
                        )
                        await conn.execute("UPDATE support_tickets SET updated_at=NOW() WHERE id=$1", ticket_id)
                        await conn.execute(
                            "INSERT INTO user_notifications(user_id, title, body) VALUES($1, $2, $3)",
                            target_user, "💬 Новый ответ поддержки",
                            f"Получен ответ по обращению №{ticket_id}. Открой поддержку в Mini App, чтобы прочитать сообщение."
                        )
                await bot.send_message(
                    target_user,
                    f"💬 Ответ поддержки:\n\n{text_value}"
                )
                await message.answer("Ответ отправлен. Он также появился в чате Mini App.")
            except Exception:
                logging.exception("Не удалось отправить ответ поддержки")
                await message.answer("Не удалось отправить сообщение.")
            return
    if user_state and user_state["state_key"] == "review":
        comment = text_value.strip()

        if not comment:
            await message.answer("Напиши текстовый комментарий.")
            return

        if len(comment) > 1000:
            await message.answer(
                "Комментарий слишком длинный. Максимум 1000 символов."
            )
            return

        try:
            review_order_id, review_rating = map(
                int,
                user_state["state_value"].split(":")
            )
        except (TypeError, ValueError):
            await clear_user_state(user_id)
            await message.answer("Сессия отзыва повреждена. Начни оформление отзыва заново.")
            return

        async with pool.acquire() as conn:
            order = await conn.fetchrow("""
                SELECT id, product_key, product_name
                FROM store_orders
                WHERE id = $1 AND user_id = $2
                  AND status = 'done'
            """, review_order_id, user_id)

            if not order:
                await clear_user_state(user_id)
                await message.answer(
                    "Заказ не найден или ещё не выполнен."
                )
                return

            review_id = await conn.fetchval("""
                INSERT INTO reviews (
                    order_id, user_id, product_key,
                    product_name, rating, comment
                )
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (order_id) DO NOTHING
                RETURNING id
            """,
                order["id"],
                user_id,
                order["product_key"],
                order["product_name"],
                review_rating,
                comment
            )
            if review_id:
                await award_achievement(conn, user_id, "first_review", "Первый отзыв", 25)

        await clear_user_state(user_id)

        if review_id:
            await message.answer("⭐ Спасибо! Твой отзыв сохранён.")
        else:
            await message.answer("Ты уже оставил отзыв на этот заказ.")

        return
    # Сообщение покупателя в поддержку
    if user_state and user_state["state_key"] == "support":
        if not text_value.strip():
            await message.answer("Пока поддерживаются только текстовые сообщения.")
            return

        sent = 0

        for admin_id in ADMIN_IDS:
            try:
                admin_message = await bot.send_message(
                    admin_id,
                    f"💬 Сообщение в поддержку\n"
                    f"Покупатель: {user_id}\n\n"
                    f"{text_value}\n\n"
                    "Чтобы ответить, используй функцию «Ответить» "
                    "на это сообщение."
                )

                async with pool.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO support_message_links (
                            admin_message_id, user_id                        )
                        VALUES ($1, $2)
                        ON CONFLICT (admin_message_id)
                        DO UPDATE SET user_id = EXCLUDED.user_id
                    """, admin_message.message_id, user_id)

                sent += 1
            except Exception:
                logging.exception("Ошибка отправки сообщения поддержки")

        if sent:
            await message.answer("✅ Сообщение отправлено поддержке.")
        else:
            await message.answer("Не удалось отправить сообщение. Попробуй позже.")
        return

    await message.answer(
        "Используй кнопки меню или команду /start."
    )


async def save_telegram_user(user_id, username=None, first_name=None, last_name=None):
    if not user_id:
        return
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO telegram_users (user_id, username, first_name, last_name, updated_at)
            VALUES ($1, $2, $3, $4, NOW())
            ON CONFLICT (user_id) DO UPDATE SET
                username=EXCLUDED.username,
                first_name=EXCLUDED.first_name,
                last_name=EXCLUDED.last_name,
                updated_at=NOW()
        """, int(user_id), username or None, first_name or None, last_name or None)


async def get_user_display(user_id):
    user_id = int(user_id)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT username, first_name, last_name FROM telegram_users WHERE user_id=$1",
            user_id
        )
    if row:
        if row["username"]:
            return "@" + row["username"]
        full_name = " ".join(x for x in (row["first_name"], row["last_name"]) if x)
        if full_name:
            return f"{full_name} (ID: {user_id})"
    try:
        chat = await bot.get_chat(user_id)
        await save_telegram_user(user_id, chat.username, chat.first_name, chat.last_name)
        if chat.username:
            return "@" + chat.username
        full_name = " ".join(x for x in (chat.first_name, chat.last_name) if x)
        if full_name:
            return f"{full_name} (ID: {user_id})"
    except Exception:
        pass
    return f"ID: {user_id}"


def validate_telegram_init_data(init_data: str):
    if not isinstance(init_data, str) or not init_data:
        return None

    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True, strict_parsing=True))
        received_hash = pairs.pop("hash", None)
        if not received_hash:
            return None

        data_check_string = "\n".join(
            f"{key}={value}" for key, value in sorted(pairs.items())
        )
        secret_key = hmac.new(
            b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256
        ).digest()
        calculated_hash = hmac.new(
            secret_key, data_check_string.encode(), hashlib.sha256
        ).hexdigest()

        if not hmac.compare_digest(calculated_hash, received_hash):
            return None

        auth_date = int(pairs.get("auth_date", "0"))
        now = int(time.time())
        if auth_date <= 0 or auth_date > now + 60 or now - auth_date > 86400:
            return None

        user_data = json.loads(pairs.get("user", "{}"))
        user_id = user_data.get("id")
        if not isinstance(user_id, int):
            return None
        return user_id
    except (ValueError, TypeError, AttributeError):
        return None




async def miniapp_cases_open_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if data.get("case_type") != "daily":
        return web.json_response({"ok": False, "error": "invalid_case"}, status=400)

    import secrets
    reward = secrets.choice((5, 10, 15, 20))
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("INSERT INTO user_balances(user_id,balance) VALUES($1,0) ON CONFLICT(user_id) DO NOTHING", user_id)
            await conn.fetchrow("SELECT balance FROM user_balances WHERE user_id=$1 FOR UPDATE", user_id)
            already = await conn.fetchval("""
                SELECT id FROM case_openings WHERE user_id=$1 AND case_type='daily'
                AND opened_day=(NOW() AT TIME ZONE 'UTC')::date FOR UPDATE
            """, user_id)
            if already:
                return web.json_response({"ok": False, "error": "daily_case_used"}, status=409)

            today = await conn.fetchval("SELECT (NOW() AT TIME ZONE 'UTC')::date")
            streak_row = await conn.fetchrow("SELECT last_claim_date,streak_days FROM club_daily_checkins WHERE user_id=$1 FOR UPDATE", user_id)
            if not streak_row:
                streak_days = 1
                await conn.execute("""
                    INSERT INTO club_daily_checkins(user_id,last_claim_date,streak_days,total_claims)
                    VALUES($1,$2,1,1)
                """, user_id, today)
            else:
                streak_days = await conn.fetchval("""
                    SELECT CASE WHEN $1::date=$2::date-1 THEN $3+1 ELSE 1 END
                """, streak_row["last_claim_date"], today, int(streak_row["streak_days"] or 0))
                await conn.execute("""
                    UPDATE club_daily_checkins SET last_claim_date=$2,streak_days=$3,
                    total_claims=total_claims+1,updated_at=NOW() WHERE user_id=$1
                """, user_id, today, streak_days)

            streak_bonus = 10 if streak_days == 3 else 25 if streak_days % 7 == 0 else 0
            await conn.execute("UPDATE user_balances SET balance=balance+$2,updated_at=NOW() WHERE user_id=$1", user_id, reward)
            await conn.execute("""
                INSERT INTO balance_transactions(user_id,amount,transaction_type,status,description,completed_at)
                VALUES($1,$2,'deposit','completed','Бонус из бесплатного кейса DIGITAL AI CLUB',NOW())
            """, user_id, reward)
            if streak_bonus:
                await conn.execute("""
                    INSERT INTO loyalty_accounts(user_id,points,lifetime_earned) VALUES($1,$2,$2)
                    ON CONFLICT(user_id) DO UPDATE SET points=loyalty_accounts.points+EXCLUDED.points,
                    lifetime_earned=loyalty_accounts.lifetime_earned+EXCLUDED.lifetime_earned,updated_at=NOW()
                """, user_id, streak_bonus)
                await conn.execute("""
                    INSERT INTO loyalty_transactions(user_id,points,transaction_type,description)
                    VALUES($1,$2,'achievement',$3)
                """, user_id, streak_bonus, f"Серия ежедневных входов: {streak_days} дней")
                await conn.execute("""
                    INSERT INTO user_notifications(user_id,title,body)
                    VALUES($1,'🔥 Бонус за серию DIGITAL AI CLUB',$2)
                """, user_id, f"Серия: {streak_days} дней подряд. Начислено {streak_bonus} бонусных баллов.")
            label = f"{reward} ₽ на баланс" + (f" + {streak_bonus} баллов за серию" if streak_bonus else "")
            await conn.execute("""
                INSERT INTO case_openings(user_id,case_type,reward_label,reward_amount)
                VALUES($1,'daily',$2,$3)
            """, user_id, label, reward)
            new_balance = await conn.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", user_id)
            new_points = await conn.fetchval("SELECT points FROM loyalty_accounts WHERE user_id=$1", user_id)

    return web.json_response({
        "ok": True, "case_type": "daily", "reward": f"{reward} ₽ на баланс",
        "balance": int(new_balance or 0), "streak_days": int(streak_days),
        "streak_bonus_points": int(streak_bonus), "loyalty_points": int(new_points or 0)
    })


async def miniapp_club_redeem_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)

    reward_key = data.get("reward_key")
    request_key = data.get("request_key")
    rewards = {
        "vip_1d": {"points": 300, "label": "VIP на 1 день", "vip_days": 1},
        "vip_3d": {"points": 700, "label": "VIP на 3 дня", "vip_days": 3},
        "coupon_5": {"points": 250, "label": "Промокод на скидку 5%", "discount": 5},
        "coupon_10": {"points": 500, "label": "Промокод на скидку 10%", "discount": 10}
    }
    reward = rewards.get(reward_key)
    if not reward:
        return web.json_response({"ok": False, "error": "invalid_reward"}, status=400)
    if not isinstance(request_key, str) or not 8 <= len(request_key) <= 100:
        return web.json_response({"ok": False, "error": "invalid_request_key"}, status=400)

    import secrets
    promo_code = None
    vip_until = None
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("INSERT INTO loyalty_accounts(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING", user_id)
            account = await conn.fetchrow("SELECT points FROM loyalty_accounts WHERE user_id=$1 FOR UPDATE", user_id)
            previous = await conn.fetchrow("""
                SELECT reward_key,points_spent,reward_label,promo_code,vip_until
                FROM club_redemptions WHERE user_id=$1 AND request_key=$2
            """, user_id, request_key)
            if previous:
                return web.json_response({
                    "ok": True, "duplicate": True, "reward_key": previous["reward_key"],
                    "reward": previous["reward_label"], "points_spent": int(previous["points_spent"]),
                    "promo_code": previous["promo_code"],
                    "vip_until": previous["vip_until"].isoformat() if previous["vip_until"] else None,
                    "points": int(account["points"] or 0)
                })
            points_cost = int(reward["points"])
            if int(account["points"] or 0) < points_cost:
                return web.json_response({"ok": False, "error": "insufficient_points",
                    "points": int(account["points"] or 0), "required": points_cost}, status=409)

            if "discount" in reward:
                for _ in range(8):
                    candidate = "CLUB" + secrets.token_hex(4).upper()
                    inserted = await conn.fetchval("""
                        INSERT INTO promo_codes(code,discount_percent,max_uses,expires_at,owner_user_id,product_key)
                        VALUES($1,$2,1,NOW()+INTERVAL '30 days',$3,'codex')
                        ON CONFLICT(code) DO NOTHING RETURNING code
                    """, candidate, int(reward["discount"]), user_id)
                    if inserted:
                        promo_code = inserted
                        break
                if not promo_code:
                    raise RuntimeError("Could not create unique DIGITAL AI CLUB promo code")
            else:
                await conn.execute("INSERT INTO user_profiles(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING", user_id)
                vip_until = await conn.fetchval("""
                    UPDATE user_profiles SET vip_until=GREATEST(COALESCE(vip_until,NOW()),NOW())
                    + make_interval(days=>$2) WHERE user_id=$1 RETURNING vip_until
                """, user_id, int(reward["vip_days"]))

            await conn.execute("UPDATE loyalty_accounts SET points=points-$2,updated_at=NOW() WHERE user_id=$1", user_id, points_cost)
            await conn.execute("""
                INSERT INTO loyalty_transactions(user_id,points,transaction_type,description)
                VALUES($1,$2,'redeem',$3)
            """, user_id, -points_cost, f"Обмен баллов: {reward['label']}")
            await conn.execute("""
                INSERT INTO club_redemptions(user_id,request_key,reward_key,points_spent,reward_label,promo_code,vip_until)
                VALUES($1,$2,$3,$4,$5,$6,$7)
            """, user_id, request_key, reward_key, points_cost, reward["label"], promo_code, vip_until)
            notice = f"{reward['label']}. Списано {points_cost} баллов."
            if promo_code:
                notice += f" Промокод {promo_code} действует 30 дней на один заказ Codex."
            else:
                notice += f" VIP действует до {vip_until:%d.%m.%Y %H:%M UTC}."
            await conn.execute("""
                INSERT INTO user_notifications(user_id,title,body)
                VALUES($1,'🎁 Награда DIGITAL AI CLUB получена',$2)
            """, user_id, notice)
            remaining_points = await conn.fetchval("SELECT points FROM loyalty_accounts WHERE user_id=$1", user_id)

    return web.json_response({
        "ok": True, "reward_key": reward_key, "reward": reward["label"],
        "points_spent": points_cost, "points": int(remaining_points or 0),
        "promo_code": promo_code, "vip_until": vip_until.isoformat() if vip_until else None
    })


async def miniapp_pass_api(request):
    user_id = validate_telegram_init_data(request.query.get("initData", ""))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)

    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(731904262)")
                season = await conn.fetchrow("""
                    SELECT id, title, starts_at, ends_at
                    FROM digital_pass_seasons
                    WHERE is_active=TRUE AND ends_at>NOW()
                    ORDER BY id DESC LIMIT 1
                """)
                if not season:
                    await conn.execute("""
                        UPDATE digital_pass_seasons SET is_active=FALSE
                        WHERE is_active=TRUE
                    """)
                    season = await conn.fetchrow("""
                        INSERT INTO digital_pass_seasons(title, starts_at, ends_at)
                        VALUES('DIGITAL PASS', NOW(), NOW() + INTERVAL '30 days')
                        RETURNING id, title, starts_at, ends_at
                    """)
                season_id = int(season["id"])
                await conn.execute("""
                    INSERT INTO digital_pass_progress(user_id, season_id)
                    VALUES($1, $2) ON CONFLICT(user_id, season_id) DO NOTHING
                """, user_id, season_id)

                # Ежедневный вход засчитывается один раз по UTC-дате.
                daily_xp = await conn.fetchval("""
                    INSERT INTO digital_pass_daily_claims(user_id, season_id, task_day, xp)
                    VALUES($1, $2, (NOW() AT TIME ZONE 'UTC')::date, 20)
                    ON CONFLICT(user_id, season_id, task_day) DO NOTHING
                    RETURNING xp
                """, user_id, season_id)
                if daily_xp:
                    await conn.execute("""
                        UPDATE digital_pass_progress
                        SET xp=xp+$3, updated_at=NOW()
                        WHERE user_id=$1 AND season_id=$2
                    """, user_id, season_id, int(daily_xp))

                # За каждый новый завершённый заказ и подтверждённое приглашение XP выдаются один раз.
                order_rows = await conn.fetch("""
                    SELECT id FROM store_orders
                    WHERE user_id=$1 AND status='done' AND paid_at >= $2
                """, user_id, season["starts_at"])
                referral_rows = await conn.fetch("""
                    SELECT user_id FROM user_profiles
                    WHERE referred_by=$1 AND referral_rewarded=TRUE
                      AND created_at >= $2
                """, user_id, season["starts_at"])
                event_xp = 0
                for source_type, rows, xp_reward, id_field in (
                    ("order", order_rows, 100, "id"),
                    ("referral", referral_rows, 150, "user_id")
                ):
                    for source_row in rows:
                        awarded = await conn.fetchval("""
                            INSERT INTO digital_pass_event_claims
                                (user_id, season_id, source_type, source_id, xp)
                            VALUES($1, $2, $3, $4, $5)
                            ON CONFLICT(user_id, season_id, source_type, source_id)
                            DO NOTHING
                            RETURNING xp
                        """, user_id, season_id, source_type,
                            int(source_row[id_field]), xp_reward)
                        if awarded:
                            event_xp += int(awarded)
                if event_xp:
                    await conn.execute("""
                        UPDATE digital_pass_progress
                        SET xp=xp+$3, updated_at=NOW()
                        WHERE user_id=$1 AND season_id=$2
                    """, user_id, season_id, event_xp)

                progress = await conn.fetchrow("""
                    SELECT xp, premium_unlocked
                    FROM digital_pass_progress
                    WHERE user_id=$1 AND season_id=$2
                """, user_id, season_id)
                reward_claim_rows = await conn.fetch("""
                    SELECT track, level, promo_code, delivery_status
                    FROM digital_pass_reward_claims WHERE user_id=$1 AND season_id=$2
                """, user_id, season_id)
                reward_claims = {
                    f"{row['track']}:{int(row['level'])}": {
                        "claimed": row["delivery_status"] == "done",
                        "pending": row["delivery_status"] == "pending",
                        "sending": row["delivery_status"] == "sending",
                        "promo_code": row["promo_code"]
                    } for row in reward_claim_rows
                }
                reward_data = {
                    track_name: [
                        {"level": index + 1, **item,
                         "claimed": reward_claims.get(f"{track_name}:{index + 1}", {}).get("claimed", False),
                         "pending": reward_claims.get(f"{track_name}:{index + 1}", {}).get("pending", False),
                         "promo_code": reward_claims.get(f"{track_name}:{index + 1}", {}).get("promo_code")}
                        for index, item in enumerate(items)
                    ] for track_name, items in DIGITAL_PASS_REWARDS.items()
                }
                wallet_balance = int(await conn.fetchval(
                    "SELECT balance FROM user_balances WHERE user_id=$1", user_id
                ) or 0)
                claimed_today = bool(await conn.fetchval("""
                    SELECT EXISTS(
                        SELECT 1 FROM digital_pass_daily_claims
                        WHERE user_id=$1 AND season_id=$2
                          AND task_day=(NOW() AT TIME ZONE 'UTC')::date
                    )
                """, user_id, season_id))
                completed_orders = int(await conn.fetchval("""
                    SELECT COUNT(*) FROM store_orders
                    WHERE user_id=$1 AND status='done'
                      AND paid_at >= $2
                """, user_id, season["starts_at"]) or 0)
                referrals = int(await conn.fetchval("""
                    SELECT COUNT(*) FROM user_profiles
                    WHERE referred_by=$1 AND referral_rewarded=TRUE
                      AND created_at >= $2
                """, user_id, season["starts_at"]) or 0)

        xp = int(progress["xp"] or 0)
        level = min(30, xp // 100 + 1)
        level_xp = xp % 100 if level < 30 else 100
        return web.json_response({
            "ok": True,
            "season": {
                "id": season_id, "title": season["title"],
                "starts_at": season["starts_at"].isoformat(),
                "ends_at": season["ends_at"].isoformat()
            },
            "progress": {
                "xp": xp, "level": level, "level_xp": level_xp,
                "premium_unlocked": bool(progress["premium_unlocked"]),
                "daily_claimed": claimed_today
            },
            "tasks": [
                {"key": "daily_login", "title": "Ежедневный вход", "description": "Открой Mini App один раз в день.", "xp": 20, "done": claimed_today},
                {"key": "completed_order", "title": "Покупка в магазине", "description": "Завершённые заказы в этом сезоне: " + str(completed_orders), "xp": 100, "done": completed_orders > 0},
                {"key": "referral", "title": "Пригласи покупателя", "description": "Награждённых приглашённых в этом сезоне: " + str(referrals), "xp": 150, "done": referrals > 0}
            ],
            "premium_price": 399,
            "max_level": 30,
            "wallet_balance": wallet_balance,
            "rewards": reward_data
        })
    except Exception:
        logging.exception("DIGITAL PASS load failed")
        return web.json_response({"ok": False, "error": "pass_load_failed"}, status=500)


async def miniapp_pass_reward_claim_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData", ""))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    track = data.get("track")
    try:
        level = int(data.get("level"))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_reward"}, status=400)
    if track not in DIGITAL_PASS_REWARDS or not 1 <= level <= 30:
        return web.json_response({"ok": False, "error": "invalid_reward"}, status=400)
    reward = DIGITAL_PASS_REWARDS[track][level - 1]
    product_file_id = None
    if reward["type"] == "product":
        async with pool.acquire() as conn:
            product_file_id = await conn.fetchval(
                "SELECT file_id FROM digital_product_files WHERE product_key=$1",
                reward["product_key"]
            )
        if not product_file_id:
            return web.json_response({"ok": False, "error": "reward_file_unavailable"}, status=409)
    promo_code = None
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                season = await conn.fetchrow("""
                    SELECT id FROM digital_pass_seasons
                    WHERE is_active=TRUE AND ends_at>NOW() ORDER BY id DESC LIMIT 1
                """)
                if not season:
                    return web.json_response({"ok": False, "error": "season_not_active"}, status=409)
                season_id = int(season["id"])
                progress = await conn.fetchrow("""
                    SELECT xp, premium_unlocked FROM digital_pass_progress
                    WHERE user_id=$1 AND season_id=$2 FOR UPDATE
                """, user_id, season_id)
                if not progress:
                    return web.json_response({"ok": False, "error": "pass_not_started"}, status=409)
                current_level = min(30, int(progress["xp"] or 0) // 100 + 1)
                if level > current_level:
                    return web.json_response({"ok": False, "error": "level_locked"}, status=409)
                if track == "premium" and not progress["premium_unlocked"]:
                    return web.json_response({"ok": False, "error": "premium_locked"}, status=403)
                existing = await conn.fetchrow("""
                    SELECT delivery_status, promo_code FROM digital_pass_reward_claims
                    WHERE user_id=$1 AND season_id=$2 AND track=$3 AND level=$4 FOR UPDATE
                """, user_id, season_id, track, level)
                if existing:
                    promo_code = existing["promo_code"]
                    if reward["type"] != "product" or existing["delivery_status"] == "done":
                        return web.json_response({"ok": True, "already_claimed": True, "promo_code": promo_code})
                    if existing["delivery_status"] == "sending":
                        return web.json_response({"ok": False, "error": "reward_delivery_in_progress"}, status=409)
                    await conn.execute("""
                        UPDATE digital_pass_reward_claims SET delivery_status='sending'
                        WHERE user_id=$1 AND season_id=$2 AND track=$3 AND level=$4
                    """, user_id, season_id, track, level)
                else:
                    reward_value = str(reward.get("amount", reward.get("product_key", "")))
                    delivery_status = "sending" if reward["type"] == "product" else "done"
                    if reward["type"] == "coins":
                        await conn.execute("INSERT INTO loyalty_accounts(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING", user_id)
                        await conn.execute("""
                            UPDATE loyalty_accounts SET points=points+$2,lifetime_earned=lifetime_earned+$2,updated_at=NOW()
                            WHERE user_id=$1
                        """, user_id, int(reward["amount"]))
                        await conn.execute("""
                            INSERT INTO loyalty_transactions(user_id,points,transaction_type,description)
                            VALUES($1,$2,'achievement',$3)
                        """, user_id, int(reward["amount"]), f"DIGITAL PASS · уровень {level}")
                    elif reward["type"] == "rubles":
                        await conn.execute("INSERT INTO user_balances(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING", user_id)
                        await conn.execute("UPDATE user_balances SET balance=balance+$2,updated_at=NOW() WHERE user_id=$1", user_id, int(reward["amount"]))
                        await conn.execute("""
                            INSERT INTO balance_transactions(user_id,amount,transaction_type,status,description,completed_at)
                            VALUES($1,$2,'deposit','completed',$3,NOW())
                        """, user_id, int(reward["amount"]), f"Награда DIGITAL PASS · уровень {level}")
                    elif reward["type"] == "promo":
                        for _ in range(8):
                            candidate = "PASS" + secrets.token_hex(3).upper()
                            inserted = await conn.fetchval("""
                                INSERT INTO promo_codes(code,discount_percent,max_uses,expires_at,owner_user_id)
                                VALUES($1,$2,1,NOW()+INTERVAL '30 days',$3)
                                ON CONFLICT(code) DO NOTHING RETURNING code
                            """, candidate, int(reward["amount"]), user_id)
                            if inserted:
                                promo_code = inserted
                                break
                        if not promo_code:
                            raise RuntimeError("Could not create unique pass promo code")
                    await conn.execute("""
                        INSERT INTO digital_pass_reward_claims
                            (user_id,season_id,track,level,reward_type,reward_value,promo_code,delivery_status)
                        VALUES($1,$2,$3,$4,$5,$6,$7,$8)
                    """, user_id, season_id, track, level, reward["type"], reward_value, promo_code, delivery_status)
        if reward["type"] == "product":
            try:
                await bot.send_document(
                    chat_id=user_id, document=product_file_id,
                    caption=f"🎁 Награда DIGITAL PASS · уровень {level}\n{reward['label']}\nСпасибо за участие в сезоне!"
                )
                async with pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE digital_pass_reward_claims SET delivery_status='done'
                        WHERE user_id=$1 AND season_id=$2 AND track=$3 AND level=$4
                    """, user_id, season_id, track, level)
            except Exception:
                async with pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE digital_pass_reward_claims SET delivery_status='pending'
                        WHERE user_id=$1 AND season_id=$2 AND track=$3 AND level=$4
                    """, user_id, season_id, track, level)
                logging.exception("DIGITAL PASS product reward delivery failed user=%s level=%s", user_id, level)
                return web.json_response({"ok": False, "error": "reward_delivery_pending"}, status=503)
        async with pool.acquire() as conn:
            balance = int(await conn.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", user_id) or 0)
            points = int(await conn.fetchval("SELECT points FROM loyalty_accounts WHERE user_id=$1", user_id) or 0)
        return web.json_response({
            "ok": True, "claimed": True, "type": reward["type"], "label": reward["label"],
            "promo_code": promo_code, "balance": balance, "points": points
        })
    except Exception:
        logging.exception("DIGITAL PASS reward claim failed")
        return web.json_response({"ok": False, "error": "reward_claim_failed"}, status=500)


async def miniapp_pass_premium_purchase_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData", ""))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    price = 399
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                season = await conn.fetchrow("""
                    SELECT id FROM digital_pass_seasons
                    WHERE is_active=TRUE AND ends_at>NOW() ORDER BY id DESC LIMIT 1
                """)
                if not season:
                    return web.json_response({"ok": False, "error": "season_not_active"}, status=409)
                season_id = int(season["id"])
                await conn.execute("INSERT INTO digital_pass_progress(user_id,season_id) VALUES($1,$2) ON CONFLICT(user_id,season_id) DO NOTHING", user_id, season_id)
                progress = await conn.fetchrow("""
                    SELECT premium_unlocked FROM digital_pass_progress
                    WHERE user_id=$1 AND season_id=$2 FOR UPDATE
                """, user_id, season_id)
                if progress["premium_unlocked"]:
                    balance = int(await conn.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", user_id) or 0)
                    return web.json_response({"ok": True, "already_unlocked": True, "balance": balance})
                await conn.execute("INSERT INTO user_balances(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING", user_id)
                new_balance = await conn.fetchval("""
                    UPDATE user_balances SET balance=balance-$2,updated_at=NOW()
                    WHERE user_id=$1 AND balance >= $2 RETURNING balance
                """, user_id, price)
                if new_balance is None:
                    balance = int(await conn.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", user_id) or 0)
                    return web.json_response({"ok": False, "error": "insufficient_balance", "balance": balance, "price": price}, status=409)
                await conn.execute("UPDATE digital_pass_progress SET premium_unlocked=TRUE,updated_at=NOW() WHERE user_id=$1 AND season_id=$2", user_id, season_id)
                await conn.execute("""
                    INSERT INTO balance_transactions(user_id,amount,transaction_type,status,description,completed_at)
                    VALUES($1,$2,'purchase','completed','Покупка DIGITAL PASS PREMIUM',NOW())
                """, user_id, price)
        return web.json_response({"ok": True, "unlocked": True, "balance": int(new_balance)})
    except Exception:
        logging.exception("DIGITAL PASS premium purchase failed")
        return web.json_response({"ok": False, "error": "premium_purchase_failed"}, status=500)



async def miniapp_data_api(request):
    user_id = validate_telegram_init_data(request.query.get("initData", ""))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)

    try:
        init_pairs = dict(parse_qsl(request.query.get("initData", ""), keep_blank_values=True))
        init_user = json.loads(init_pairs.get("user", "{}"))
        await save_telegram_user(user_id, init_user.get("username"), init_user.get("first_name"), init_user.get("last_name"))
    except Exception:
        logging.exception("Could not cache Mini App Telegram profile")

    async with pool.acquire() as conn:
        # Создаём профильные записи до чтения агрегированных данных.
        await conn.execute(
            "INSERT INTO user_profiles (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
            user_id
        )
        await conn.execute(
            "INSERT INTO loyalty_accounts(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING",
            user_id
        )
        await conn.execute(
            "INSERT INTO user_balances (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
            user_id
        )

        # Один round-trip вместо множества последовательных fetchval-запросов.
        stats = await conn.fetchrow("""
            SELECT
                (SELECT setting_value FROM store_settings WHERE setting_key='codex_price') AS price_value,
                (SELECT setting_value FROM store_settings WHERE setting_key='sales_enabled') AS sales_value,
                (SELECT stock FROM product_inventory WHERE product_key='codex') AS stock_value,
                (SELECT vip_until FROM user_profiles WHERE user_id=$1) AS vip_until,
                (SELECT points FROM loyalty_accounts WHERE user_id=$1) AS loyalty_points,
                (SELECT lifetime_earned FROM loyalty_accounts WHERE user_id=$1) AS loyalty_lifetime,
                (SELECT COALESCE(SUM(total_amount), 0) FROM store_orders
                 WHERE user_id=$1 AND paid_at IS NOT NULL) AS paid_total,
                (SELECT COUNT(*) FROM user_profiles WHERE referred_by=$1) AS referral_count,
                (SELECT COUNT(*) FROM user_profiles
                 WHERE referred_by=$1 AND referral_rewarded=TRUE) AS referral_rewarded_count,
                (SELECT EXISTS(
                    SELECT 1 FROM case_openings
                    WHERE user_id=$1 AND case_type='daily'
                      AND opened_day=(NOW() AT TIME ZONE 'UTC')::date
                )) AS daily_case_used,
                (SELECT streak_days FROM club_daily_checkins WHERE user_id=$1) AS club_streak_days,
                (SELECT balance FROM user_balances WHERE user_id=$1) AS balance
        """, user_id)

        price_value = stats["price_value"]
        sales_value = stats["sales_value"]
        stock_value = stats["stock_value"]
        vip_until = stats["vip_until"]
        loyalty_row = {
            "points": stats["loyalty_points"],
            "lifetime_earned": stats["loyalty_lifetime"]
        }
        paid_total = stats["paid_total"]
        referral_count = stats["referral_count"]
        referral_rewarded_count = stats["referral_rewarded_count"]
        daily_case_used = stats["daily_case_used"]
        club_streak_days = stats["club_streak_days"]
        balance = stats["balance"]

        achievement_rows = await conn.fetch("""
            SELECT achievement_key, reward_points, unlocked_at
            FROM user_achievements WHERE user_id=$1 ORDER BY unlocked_at DESC
        """, user_id)
        notification_rows = await conn.fetch("""
            SELECT id, title, body, is_read, created_at
            FROM user_notifications WHERE user_id=$1 ORDER BY id DESC LIMIT 50
        """, user_id)
        offer_rows = await conn.fetch("""
            SELECT o.id, o.badge, o.title, o.description, o.promo_code,
                   p.discount_percent, p.expires_at
            FROM special_offers o
            JOIN promo_codes p ON p.code=o.promo_code
            WHERE o.is_active=TRUE AND p.is_active=TRUE
              AND (p.expires_at IS NULL OR p.expires_at>NOW())
              AND p.uses_count<p.max_uses
            ORDER BY o.id DESC
            LIMIT 20
        """)
        review_rows = await conn.fetch("""
            SELECT product_name, rating, comment, created_at
            FROM reviews
            WHERE is_published=TRUE
            ORDER BY created_at DESC
            LIMIT 50
        """)
        case_rows = await conn.fetch("""
            SELECT case_type, reward_label, reward_amount, order_id, created_at
            FROM case_openings WHERE user_id=$1 AND case_type='daily'
            ORDER BY id DESC LIMIT 20
        """, user_id)
        club_redemption_rows = await conn.fetch("""
            SELECT reward_label, points_spent, promo_code, vip_until, created_at
            FROM club_redemptions WHERE user_id=$1 ORDER BY id DESC LIMIT 20
        """, user_id)
        support_rows = await conn.fetch("""
            SELECT id, message, status, priority
            FROM support_tickets WHERE user_id=$1 ORDER BY id DESC LIMIT 5
        """, user_id)
        rows = await conn.fetch("""
            SELECT id, product_key, product_name, quantity, total_amount, subtotal_amount,
                   discount_amount, promo_code, status, payment_method, paid_at,
                   created_at, receipt_file_id,
                   EXISTS(SELECT 1 FROM reviews r WHERE r.order_id=store_orders.id) AS has_review,
                   (SELECT rr.status FROM refund_requests rr
                    WHERE rr.order_id=store_orders.id
                    ORDER BY rr.id DESC LIMIT 1) AS refund_status
            FROM store_orders
            WHERE user_id = $1
            ORDER BY id DESC
            LIMIT 30
        """, user_id)
        topup_rows = await conn.fetch("""
            SELECT id, amount, status, description, created_at, receipt_submitted_at
            FROM balance_transactions
            WHERE user_id=$1 AND transaction_type='deposit'
            ORDER BY id DESC
            LIMIT 30
        """, user_id)

    orders = [{
        "id": row["id"],
        "product": row["product_name"],
        "quantity": row["quantity"],
        "total": row["total_amount"],
        "subtotal": row["subtotal_amount"],
        "discount": row["discount_amount"],
        "promo_code": row["promo_code"],
        "status": STATUSES.get(row["status"], row["status"]),
        "payment_method": row["payment_method"] or "—",
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
        "needs_receipt": (
            row["payment_method"] == "bank"
            and row["status"] == "new"
            and row["receipt_file_id"] is None
        ),
        "has_review": bool(row["has_review"]),
        "refund_status": row["refund_status"],
        "can_refund": bool(row["product_key"] != "vip_7d" and row["paid_at"] and row["payment_method"] in ("balance", "bank")
                           and row["refund_status"] not in ("pending", "approved", "refunded"))
    } for row in rows]
    topup_status_labels = {
        "pending": "Ожидает оплаты",
        "completed": "Зачислено",
        "rejected": "Отклонено",
        "cancelled": "Отменён"
    }
    orders.extend([{
        "id": int(row["id"]),
        "entry_type": "topup",
        "product": "Пополнение баланса",
        "quantity": 1,
        "total": int(row["amount"] or 0),
        "status": (
            "На проверке"
            if row["status"] == "pending" and row["receipt_submitted_at"]
            else topup_status_labels.get(row["status"], row["status"])
        ),
        "payment_method": "bank",
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
        "description": row["description"] or ""
    } for row in topup_rows])
    orders.sort(key=lambda item: item.get("created_at") or "", reverse=True)
    orders = orders[:40]

    return web.json_response({
        "ok": True,
        "is_admin": user_id in ADMIN_IDS,
        "is_owner": user_id == OWNER_ADMIN_ID,
        "balance": int(balance or 0),
        "vip_until": vip_until.isoformat() if vip_until else None,
        "loyalty_points": int(loyalty_row["points"] or 0),
        "loyalty_lifetime": int(loyalty_row["lifetime_earned"] or 0),
        "achievements": [{
            "key": row["achievement_key"],
            "reward_points": int(row["reward_points"] or 0),
            "unlocked_at": row["unlocked_at"].isoformat() if row["unlocked_at"] else None
        } for row in achievement_rows],
        "orders": orders,
        "product": {
            "name": PRODUCTS["codex"]["name"],
            "price": int(price_value or PRODUCTS["codex"]["rub_price"]),
            "stock": int(stock_value or 0),
            "sales_enabled": str(sales_value or "true").lower() == "true"
        },
        "loyalty": {
            "paid_total": int(paid_total or 0),
            "tier": ("Platinum" if int(paid_total or 0) >= 15000 else "Gold" if int(paid_total or 0) >= 7500 else "Silver" if int(paid_total or 0) >= 3000 else "Bronze"),
            "next_tier": ("Silver" if int(paid_total or 0) < 3000 else "Gold" if int(paid_total or 0) < 7500 else "Platinum" if int(paid_total or 0) < 15000 else "Максимальный уровень"),
            "next_threshold": (3000 if int(paid_total or 0) < 3000 else 7500 if int(paid_total or 0) < 7500 else 15000),
            "progress_percent": (min(100, int(int(paid_total or 0) * 100 / 3000)) if int(paid_total or 0) < 3000 else min(100, int((int(paid_total or 0)-3000) * 100 / 4500)) if int(paid_total or 0) < 7500 else min(100, int((int(paid_total or 0)-7500) * 100 / 7500)) if int(paid_total or 0) < 15000 else 100),
            "bonus_multiplier": (2.0 if int(paid_total or 0) >= 15000 else 1.7 if int(paid_total or 0) >= 7500 else 1.6 if int(paid_total or 0) >= 3000 else 1.3),
            "priority_support": int(paid_total or 0) >= 15000
        },
        "referral": {
            "count": int(referral_count or 0),
            "rewarded": int(referral_rewarded_count or 0),
            "reward": 50,
            "link": "https://t.me/" + (BOT_USERNAME or "") + "?start=ref_" + str(user_id)
        },
        "notifications": [{
            "id": int(row["id"]), "title": row["title"], "body": row["body"],
            "is_read": bool(row["is_read"]),
            "created_at": row["created_at"].isoformat() if row["created_at"] else None
        } for row in notification_rows],
        "unread_notifications": sum(1 for row in notification_rows if not row["is_read"]),
        "special_offers": [{
            "id": int(row["id"]), "badge": row["badge"], "title": row["title"],
            "description": row["description"], "promo_code": row["promo_code"],
            "discount_percent": int(row["discount_percent"]),
            "expires_at": row["expires_at"].isoformat() if row["expires_at"] else None
        } for row in offer_rows],
        "reviews": [{
            "product_name": row["product_name"],
            "rating": int(row["rating"] or 0),
            "comment": row["comment"] or "",
            "created_at": row["created_at"].isoformat() if row["created_at"] else None
        } for row in review_rows],
        "cases": {
            "daily_available": not bool(daily_case_used),
            "streak_days": int(club_streak_days or 0),
            "history": [{
                "type": row["case_type"], "reward": row["reward_label"],
                "order_id": row["order_id"],
                "created_at": row["created_at"].isoformat() if row["created_at"] else None
            } for row in case_rows]
        },
        "club": {
            "redemptions": [{
                "reward": row["reward_label"], "points_spent": int(row["points_spent"]),
                "promo_code": row["promo_code"],
                "vip_until": row["vip_until"].isoformat() if row["vip_until"] else None,
                "created_at": row["created_at"].isoformat() if row["created_at"] else None
            } for row in club_redemption_rows]
        },
        "support_tickets": [{"id": row["id"], "message": row["message"], "status": row["status"], "priority": row["priority"]} for row in support_rows],
        "bank": {
            "name": TOPUP_BANK_NAME,
            "card": TOPUP_CARD_NUMBER,
            "recipient": TOPUP_RECIPIENT_NAME
        }
    })




async def miniapp_notifications_read_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    notification_id = data.get("notification_id")
    async with pool.acquire() as conn:
        if notification_id is None:
            updated = await conn.execute(
                "UPDATE user_notifications SET is_read=TRUE WHERE user_id=$1 AND is_read=FALSE",
                user_id
            )
        else:
            try:
                notification_id = int(notification_id)
            except (TypeError, ValueError):
                return web.json_response({"ok": False, "error": "invalid_notification_id"}, status=400)
            updated = await conn.execute(
                "UPDATE user_notifications SET is_read=TRUE WHERE id=$1 AND user_id=$2",
                notification_id, user_id
            )
    return web.json_response({"ok": True, "updated": updated})


async def miniapp_admin_offer_create_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    title = data.get("title")
    description = data.get("description")
    badge = data.get("badge")
    try:
        discount = int(data.get("discount_percent"))
        days = int(data.get("duration_days"))
        max_uses = int(data.get("max_uses"))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_offer"}, status=400)
    if (not isinstance(title, str) or not 2 <= len(title.strip()) <= 80
            or not isinstance(description, str) or not 2 <= len(description.strip()) <= 300
            or badge not in ("ВЫГОДНО", "СКИДКА")
            or not 1 <= discount <= 90 or not 1 <= days <= 90
            or not 1 <= max_uses <= 100000):
        return web.json_response({"ok": False, "error": "invalid_offer"}, status=400)
    async with pool.acquire() as conn:
        async with conn.transaction():
            promo_code = None
            for _ in range(5):
                candidate = "DAI" + secrets.token_hex(4).upper()
                inserted = await conn.fetchval("""
                    INSERT INTO promo_codes(code, discount_percent, max_uses, expires_at, product_key)
                    VALUES($1, $2, $3, NOW() + ($4 * INTERVAL '1 day'), 'codex')
                    ON CONFLICT(code) DO NOTHING RETURNING code
                """, candidate, discount, max_uses, days)
                if inserted:
                    promo_code = inserted
                    break
            if not promo_code:
                raise RuntimeError("Could not create unique special offer code")
            offer_id = await conn.fetchval("""
                INSERT INTO special_offers(promo_code, badge, title, description)
                VALUES($1, $2, $3, $4) RETURNING id
            """, promo_code, badge, title.strip(), description.strip())
            recipients = await conn.fetchval("SELECT COUNT(*) FROM telegram_users")
            await conn.execute("""
                INSERT INTO user_notifications(user_id, title, body)
                SELECT user_id, $1, $2 FROM telegram_users
            """, "🎁 Новое специальное предложение",
                f"{badge}: {title.strip()}. Скидка {discount}% на Codex. Промокод: {promo_code}. Действует {days} дн.")
            await conn.execute("""
                INSERT INTO admin_audit_log(admin_id, action, details)
                VALUES($1, 'special_offer_created', $2)
            """, admin_id, f"offer_id={offer_id}; code={promo_code}; discount={discount}%")
    return web.json_response({
        "ok": True, "offer_id": int(offer_id), "promo_code": promo_code,
        "recipients": int(recipients or 0), "discount_percent": discount
    })


async def miniapp_admin_offer_toggle_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    try:
        offer_id = int(data.get("offer_id"))
        enabled = bool(data.get("enabled"))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_offer"}, status=400)
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            UPDATE special_offers SET is_active=$2
            WHERE id=$1 RETURNING promo_code
        """, offer_id, enabled)
        if row:
            await conn.execute(
                "UPDATE promo_codes SET is_active=$2 WHERE code=$1",
                row["promo_code"], enabled
            )
    if not row:
        return web.json_response({"ok": False, "error": "offer_not_found"}, status=404)
    return web.json_response({"ok": True, "enabled": enabled})


async def miniapp_promo_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    code = data.get("code", "")
    key = data.get("key")
    try:
        quantity = int(data.get("quantity", 0))
    except (ValueError, TypeError):
        quantity = 0
    if not isinstance(code, str) or not code.strip() or len(code.strip()) > 32:
        return web.json_response({"ok": False, "error": "invalid_promo_code"}, status=400)
    if not isinstance(key, str) or key not in PRODUCTS or quantity not in (5, 10, 15, 20):
        return web.json_response({"ok": False, "error": "invalid_order"}, status=400)
    code = code.strip().upper()
    async with pool.acquire() as conn:
        current_price = await conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key=$1", "codex_price")
    subtotal = quantity * int(current_price or PRODUCTS[key]["rub_price"])
    async with pool.acquire() as conn:
        promo = await conn.fetchrow("""
            SELECT discount_percent
            FROM promo_codes
            WHERE code = $1 AND is_active = TRUE
              AND (expires_at IS NULL OR expires_at > NOW())
              AND uses_count < max_uses
              AND (owner_user_id IS NULL OR owner_user_id = $2)
              AND (product_key IS NULL OR product_key = $3)
        """, code, user_id, key)
        if not promo:
            return web.json_response({"ok": False, "error": "promo_invalid"}, status=404)
        used = await conn.fetchval("""
            SELECT EXISTS(
                SELECT 1 FROM promo_redemptions
                WHERE promo_code = $1 AND user_id = $2
            )
        """, code, user_id)
    if used:
        return web.json_response({"ok": False, "error": "promo_already_used"}, status=409)
    discount = subtotal * int(promo["discount_percent"]) // 100
    return web.json_response({
        "ok": True,
        "code": code,
        "discount_percent": int(promo["discount_percent"]),
        "subtotal": subtotal,
        "discount": discount,
        "total": subtotal - discount
    })


async def miniapp_order_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)

    key = data.get("key")
    method = data.get("method")
    promo_code = data.get("promo_code", "")
    if promo_code is None:
        promo_code = ""
    if not isinstance(promo_code, str) or len(promo_code.strip()) > 32:
        return web.json_response({"ok": False, "error": "invalid_promo_code"}, status=400)
    promo_code = promo_code.strip().upper() or None
    try:
        points_to_use = int(data.get("points_to_use", 0) or 0)
    except (TypeError, ValueError):
        points_to_use = -1
    if points_to_use < 0 or (points_to_use and (points_to_use < 100 or method != "balance")):
        return web.json_response({"ok": False, "error": "invalid_points"}, status=400)
    idempotency_key = data.get("idempotency_key")
    if not isinstance(idempotency_key, str) or not 16 <= len(idempotency_key) <= 80:
        return web.json_response({"ok": False, "error": "invalid_idempotency_key"}, status=400)
    try:
        quantity = int(data.get("quantity", 0))
    except (ValueError, TypeError):
        quantity = 0
    if (
        data.get("action") != "buy"
        or not isinstance(key, str)
        or key not in PRODUCTS
        or quantity not in (5, 10, 15, 20)
        or method not in ("balance", "bank")
    ):
        return web.json_response({"ok": False, "error": "invalid_order"}, status=400)

    item = PRODUCTS[key]
    bank_details = {
        "name": TOPUP_BANK_NAME,
        "card": TOPUP_CARD_NUMBER,
        "recipient": TOPUP_RECIPIENT_NAME
    }
    if method == "bank" and (not TOPUP_CARD_NUMBER or not TOPUP_RECIPIENT_NAME):
        return web.json_response({"ok": False, "error": "bank_details_not_configured"}, status=503)
    async with pool.acquire() as setting_conn:
        current_price = await setting_conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key='codex_price'")
        sales_enabled = await setting_conn.fetchval("SELECT setting_value FROM store_settings WHERE setting_key='sales_enabled'")
    if str(sales_enabled or 'true').lower() != 'true':
        return web.json_response({"ok": False, "error": "sales_paused"}, status=409)
    subtotal = quantity * int(current_price or item["rub_price"])
    discount = 0
    total_amount = subtotal
    order_id = None
    new_balance = None

    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))", str(user_id), idempotency_key)
            existing_order = await conn.fetchrow(
                "SELECT o.id, o.payment_method, o.total_amount, o.subtotal_amount, o.discount_amount "
                "FROM miniapp_idempotency_keys k JOIN store_orders o ON o.id=k.order_id "
                "WHERE k.user_id=$1 AND k.idempotency_key=$2",
                user_id, idempotency_key
            )
            if existing_order:
                if existing_order["payment_method"] == "balance":
                    balance_now = await conn.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", user_id)
                    return web.json_response({"ok": True, "method": "balance", "order_id": int(existing_order["id"]), "balance": int(balance_now or 0), "subtotal": int(existing_order["subtotal_amount"] or 0), "discount": int(existing_order["discount_amount"] or 0), "total": int(existing_order["total_amount"] or 0), "idempotent_replay": True})
                return web.json_response({"ok": True, "method": "bank", "order_id": int(existing_order["id"]), "subtotal": int(existing_order["subtotal_amount"] or 0), "discount": int(existing_order["discount_amount"] or 0), "total": int(existing_order["total_amount"] or 0), "bank": bank_details, "idempotent_replay": True})
            stock = await conn.fetchval("SELECT stock FROM product_inventory WHERE product_key=$1 FOR UPDATE", key)
            if stock is None or int(stock) < quantity:
                return web.json_response({"ok": False, "error": "out_of_stock", "stock": int(stock or 0)}, status=409)
            if promo_code:
                promo = await conn.fetchrow("""
                    UPDATE promo_codes
                    SET uses_count = uses_count + 1
                    WHERE code = $1 AND is_active = TRUE
                      AND (expires_at IS NULL OR expires_at > NOW())
                      AND uses_count < max_uses
                      AND (owner_user_id IS NULL OR owner_user_id = $2)
                      AND (product_key IS NULL OR product_key = $3)
                      AND NOT EXISTS (
                          SELECT 1 FROM promo_redemptions
                          WHERE promo_code = $1 AND user_id = $2
                      )
                    RETURNING discount_percent
                """, promo_code, user_id, key)
                if not promo:
                    already_used = await conn.fetchval("""
                        SELECT EXISTS(
                            SELECT 1 FROM promo_redemptions
                            WHERE promo_code = $1 AND user_id = $2
                        )
                    """, promo_code, user_id)
                    return web.json_response({
                        "ok": False,
                        "error": "promo_already_used" if already_used else "promo_invalid"
                    }, status=409)
                discount = subtotal * int(promo["discount_percent"]) // 100
                total_amount = subtotal - discount

            if points_to_use:
                if points_to_use > total_amount:
                    if promo_code:
                        await conn.execute("UPDATE promo_codes SET uses_count=GREATEST(uses_count-1,0) WHERE code=$1", promo_code)
                    return web.json_response({"ok": False, "error": "invalid_points"}, status=400)
                points_balance = await conn.fetchval(
                    "SELECT points FROM loyalty_accounts WHERE user_id=$1 FOR UPDATE", user_id
                )
                if points_balance is None or int(points_balance) < points_to_use:
                    if promo_code:
                        await conn.execute("UPDATE promo_codes SET uses_count=GREATEST(uses_count-1,0) WHERE code=$1", promo_code)
                    return web.json_response({"ok": False, "error": "insufficient_points"}, status=409)
                total_after_points = total_amount - points_to_use
                if method == "balance":
                    await conn.execute("INSERT INTO user_balances(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING", user_id)
                    balance_available = await conn.fetchval("SELECT balance FROM user_balances WHERE user_id=$1 FOR UPDATE", user_id)
                else:
                    balance_available = 0
                if method == "balance" and int(balance_available or 0) < total_after_points:
                    if promo_code:
                        await conn.execute("UPDATE promo_codes SET uses_count=GREATEST(uses_count-1,0) WHERE code=$1", promo_code)
                    return web.json_response({"ok": False, "error": "insufficient_balance", "balance": int(balance_available or 0), "total": total_after_points}, status=409)
                await conn.execute(
                    "UPDATE loyalty_accounts SET points=points-$2, updated_at=NOW() WHERE user_id=$1",
                    user_id, points_to_use
                )
                total_amount = total_after_points
                await conn.execute("""
                    INSERT INTO loyalty_transactions(user_id, points, transaction_type, description)
                    VALUES($1, $2, 'redeem', 'Списание бонусных баллов за заказ')
                """, user_id, -points_to_use)

            if method == "balance":
                await conn.execute("""
                    INSERT INTO user_balances (user_id)
                    VALUES ($1)
                    ON CONFLICT (user_id) DO NOTHING
                """, user_id)
                new_balance = await conn.fetchval("""
                    UPDATE user_balances
                    SET balance = balance - $2, updated_at = NOW()
                    WHERE user_id = $1 AND balance >= $2
                    RETURNING balance
                """, user_id, total_amount)
                if new_balance is None:
                    if promo_code:
                        await conn.execute("""
                            UPDATE promo_codes
                            SET uses_count = GREATEST(uses_count - 1, 0)
                            WHERE code = $1
                        """, promo_code)
                    balance = await conn.fetchval(
                        "SELECT balance FROM user_balances WHERE user_id = $1",
                        user_id
                    )
                    return web.json_response({
                        "ok": False,
                        "error": "insufficient_balance",
                        "balance": int(balance or 0),
                        "total": total_amount
                    }, status=409)

                order_id = await conn.fetchval("""
                    INSERT INTO store_orders (
                        user_id, product_key, product_name, status,
                        payment_method, paid_at, quantity, subtotal_amount,
                        discount_amount, promo_code, total_amount, points_redeemed
                    )
                    VALUES ($1, $2, $3, 'new', 'balance', NOW(), $4, $5, $6, $7, $8, $9)
                    RETURNING id
                """, user_id, key, item["name"], quantity, subtotal, discount, promo_code, total_amount, points_to_use)
                await conn.execute("""
                    INSERT INTO balance_transactions (
                        user_id, amount, transaction_type, status,
                        description, completed_at
                    )
                    VALUES ($1, $2, 'purchase', 'completed', $3, NOW())
                """, user_id, total_amount, f"Покупка заказа №{order_id}")
            else:
                order_id = await conn.fetchval("""
                    INSERT INTO store_orders (
                        user_id, product_key, product_name, payment_method,
                        quantity, subtotal_amount, discount_amount, promo_code, total_amount
                    )
                    VALUES ($1, $2, $3, 'bank', $4, $5, $6, $7, $8)
                    RETURNING id
                """, user_id, key, item["name"], quantity, subtotal, discount, promo_code, total_amount)

            await conn.execute("UPDATE product_inventory SET stock=stock-$2, updated_at=NOW() WHERE product_key=$1", key, quantity)
            await conn.execute(
                "INSERT INTO miniapp_idempotency_keys (user_id, idempotency_key, order_id) VALUES ($1, $2, $3)",
                user_id, idempotency_key, order_id
            )
            if promo_code:
                await conn.execute("""
                    INSERT INTO promo_redemptions (promo_code, user_id, order_id)
                    VALUES ($1, $2, $3)
                """, promo_code, user_id, order_id)

            await conn.execute("""
                INSERT INTO store_order_status_history (order_id, status)
                VALUES ($1, 'new')
            """, order_id)

    if method == "balance":
        await notify_admins(
            f"🛒 НОВАЯ ОПЛАТА ЗАКАЗА\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🧾 Заказ №{order_id}\n"
            f"👤 Покупатель: {user_id}\n"
            f"📦 Товар: {item['name']}\n"
            f"📦 Количество: {quantity} шт.\n"
            f"💰 Сумма: {total_amount} ₽"
            + (f"\n🎟 Промокод: {promo_code} (-{discount} ₽)" if promo_code else "")
            + "\n💳 Способ оплаты: Баланс\n📌 Статус: Новый",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="Открыть заказ", callback_data=f"admin_order:{order_id}")]
            ])
        )
        await fulfill_paid_order(order_id)
        await audit_admin_action(user_id, "miniapp_balance_purchase", f"order_id={order_id}; amount={total_amount}")
        return web.json_response({
            "ok": True, "method": method, "order_id": order_id,
            "balance": int(new_balance), "subtotal": subtotal,
            "discount": discount, "total": total_amount, "promo_code": promo_code
        })

    return web.json_response({
        "ok": True,
        "method": "bank",
        "order_id": order_id,
        "subtotal": subtotal,
        "discount": discount,
        "total": total_amount,
        "promo_code": promo_code,
        "bank": bank_details
    })


async def miniapp_digital_product_order_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    key, method, idem = data.get("key"), data.get("method"), data.get("idempotency_key")
    if not isinstance(key, str) or key not in DIGITAL_PRODUCTS or method not in ("balance", "bank"):
        return web.json_response({"ok": False, "error": "invalid_order"}, status=400)
    if not isinstance(idem, str) or not 16 <= len(idem) <= 80:
        return web.json_response({"ok": False, "error": "invalid_idempotency_key"}, status=400)
    item = DIGITAL_PRODUCTS[key]
    if method == "bank" and (not TOPUP_CARD_NUMBER or not TOPUP_RECIPIENT_NAME):
        return web.json_response({"ok": False, "error": "bank_details_not_configured"}, status=503)
    bank_details = {"name": "АЛЬФА БАНК", "card": TOPUP_CARD_NUMBER, "recipient": TOPUP_RECIPIENT_NAME}
    async with pool.acquire() as conn:
        file_id = await conn.fetchval("SELECT file_id FROM digital_product_files WHERE product_key=$1", key)
        if not file_id:
            return web.json_response({"ok": False, "error": "product_file_unavailable"}, status=409)
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))", str(user_id), idem)
            existing = await conn.fetchrow(
                "SELECT o.id,o.payment_method,o.total_amount FROM miniapp_idempotency_keys k JOIN store_orders o ON o.id=k.order_id WHERE k.user_id=$1 AND k.idempotency_key=$2",
                user_id, idem
            )
            if existing:
                if existing["payment_method"] == "balance":
                    bal = await conn.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", user_id)
                    return web.json_response({"ok": True, "method": "balance", "order_id": int(existing["id"]), "balance": int(bal or 0), "total": int(existing["total_amount"])})
                return web.json_response({"ok": True, "method": "bank", "order_id": int(existing["id"]), "total": int(existing["total_amount"]), "bank": bank_details})
            if method == "balance":
                await conn.execute("INSERT INTO user_balances(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING", user_id)
                new_balance = await conn.fetchval(
                    "UPDATE user_balances SET balance=balance-$2,updated_at=NOW() WHERE user_id=$1 AND balance >= $2 RETURNING balance",
                    user_id, item["price"]
                )
                if new_balance is None:
                    bal = await conn.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", user_id)
                    return web.json_response({"ok": False, "error": "insufficient_balance", "balance": int(bal or 0), "total": item["price"]}, status=409)
                order_id = await conn.fetchval(
                    """INSERT INTO store_orders(user_id,product_key,product_name,status,payment_method,paid_at,quantity,subtotal_amount,discount_amount,total_amount)
                       VALUES($1,$2,$3,'new','balance',NOW(),1,$4::BIGINT,0,$4::BIGINT) RETURNING id""",
                    user_id, key, item["name"], item["price"]
                )
                await conn.execute(
                    """INSERT INTO balance_transactions(user_id,amount,transaction_type,status,description,completed_at)
                       VALUES($1,$2,'purchase','completed',$3,NOW())""",
                    user_id, item["price"], f"Покупка {item['name']} · заказ №{order_id}"
                )
            else:
                order_id = await conn.fetchval(
                    """INSERT INTO store_orders(user_id,product_key,product_name,payment_method,quantity,subtotal_amount,discount_amount,total_amount)
                       VALUES($1,$2,$3,'bank',1,$4::BIGINT,0,$4::BIGINT) RETURNING id""",
                    user_id, key, item["name"], item["price"]
                )
            await conn.execute("INSERT INTO miniapp_idempotency_keys(user_id,idempotency_key,order_id) VALUES($1,$2,$3)", user_id, idem, order_id)
            await conn.execute("INSERT INTO store_order_status_history(order_id,status) VALUES($1,'new')", order_id)
    if method == "balance":
        await fulfill_paid_order(order_id)
        return web.json_response({"ok": True, "method": "balance", "order_id": order_id, "balance": int(new_balance), "total": item["price"]})
    return web.json_response({"ok": True, "method": "bank", "order_id": order_id, "total": item["price"], "bank": bank_details})


async def miniapp_vip_order_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    method = data.get("method")
    idempotency_key = data.get("idempotency_key")
    if method not in ("balance", "bank") or not isinstance(idempotency_key, str) or not 16 <= len(idempotency_key) <= 80:
        return web.json_response({"ok": False, "error": "invalid_order"}, status=400)

    order_id = None
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))",
                str(user_id), idempotency_key
            )
            existing = await conn.fetchrow("""
                SELECT o.id,o.payment_method
                FROM miniapp_idempotency_keys k
                JOIN store_orders o ON o.id=k.order_id
                WHERE k.user_id=$1 AND k.idempotency_key=$2
            """, user_id, idempotency_key)
            if existing:
                order_id = int(existing["id"])
                method = existing["payment_method"]
            else:
                await conn.execute(
                    "INSERT INTO user_profiles(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING",
                    user_id
                )
                if method == "balance":
                    await conn.execute(
                        "INSERT INTO user_balances(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING",
                        user_id
                    )
                    new_balance = await conn.fetchval("""
                        UPDATE user_balances SET balance=balance-350,updated_at=NOW()
                        WHERE user_id=$1 AND balance>=350 RETURNING balance
                    """, user_id)
                    if new_balance is None:
                        available = await conn.fetchval(
                            "SELECT balance FROM user_balances WHERE user_id=$1", user_id
                        )
                        return web.json_response({
                            "ok": False, "error": "insufficient_balance",
                            "balance": int(available or 0), "total": 350
                        }, status=409)
                order_id = await conn.fetchval("""
                    INSERT INTO store_orders(
                        user_id,product_key,product_name,status,payment_method,
                        paid_at,quantity,subtotal_amount,discount_amount,total_amount
                    )
                    VALUES($1,'vip_7d','VIP-аккаунт на 7 дней',
                           'new',$2,CASE WHEN $2='balance' THEN NOW() ELSE NULL END,
                           1,350,0,350)
                    RETURNING id
                """, user_id, method)
                await conn.execute("""
                    INSERT INTO miniapp_idempotency_keys(user_id,idempotency_key,order_id)
                    VALUES($1,$2,$3)
                """, user_id, idempotency_key, order_id)
                await conn.execute("""
                    INSERT INTO store_order_status_history(order_id,status)
                    VALUES($1,'new')
                """, order_id)
                if method == "balance":
                    await conn.execute("""
                        INSERT INTO balance_transactions(
                            user_id,amount,transaction_type,status,description,completed_at
                        )
                        VALUES($1,350,'purchase','completed',$2,NOW())
                    """, user_id, f"Покупка VIP-аккаунта по заказу №{order_id}")

    if method == "balance":
        await fulfill_paid_order(int(order_id))
        await notify_admins(
            f"👑 ПОКУПКА VIP-АККАУНТА\nЗаказ №{order_id}\nПокупатель: {user_id}\nСумма: 350 ₽\nОплата: внутренний баланс"
        )
        balance_now = await pool.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", user_id)
        return web.json_response({
            "ok": True, "method": "balance", "order_id": int(order_id),
            "balance": int(balance_now or 0), "total": 350
        })
    return web.json_response({
        "ok": True, "method": "bank", "order_id": int(order_id),
        "subtotal": 350, "discount": 0, "total": 350,
        "bank": {"name": "АЛЬФА БАНК", "card": TOPUP_CARD_NUMBER or "Реквизиты не настроены", "recipient": "IVAN IVANOV"}
    })


async def miniapp_tokens_import_api(request):
    reader = await request.multipart()
    user_id = validate_telegram_init_data(request.query.get("initData", ""))
    uploaded = None
    while True:
        part = await reader.next()
        if part is None:
            break
        if part.name == "file":
            uploaded = part
            break
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if user_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    if uploaded is None or not (uploaded.filename or "").lower().endswith(".txt"):
        return web.json_response({"ok": False, "error": "upload_txt_file"}, status=400)
    raw = await uploaded.read(decode=False)
    if len(raw) > 256 * 1024:
        return web.json_response({"ok": False, "error": "file_too_large"}, status=413)
    try:
        content = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        return web.json_response({"ok": False, "error": "file_must_be_utf8"}, status=400)
    raw_lines = [line.strip() for line in content.splitlines() if line.strip()]
    if not raw_lines or len(raw_lines) > 100 or any(len(token) > 4096 for token in raw_lines):
        return web.json_response({"ok": False, "error": "invalid_token_file"}, status=400)
    # Safe dry-run: validate file without storing tokens or fulfilling orders.
    if request.query.get("dryRun") == "1":
        fingerprints = [hashlib.sha256(token.encode("utf-8")).hexdigest() for token in raw_lines]
        async with pool.acquire() as conn:
            existing = await conn.fetch("SELECT token_fingerprint FROM codex_tokens WHERE token_fingerprint = ANY($1::text[])", fingerprints)
            existing_set = {row["token_fingerprint"] for row in existing}
            duplicates = sum(1 for fingerprint in fingerprints if fingerprint in existing_set)
            available = await conn.fetchval("SELECT COUNT(*) FROM codex_tokens WHERE status=$1", "available")
        return web.json_response({
            "ok": True, "dry_run": True,
            "new_tokens": len(raw_lines) - duplicates,
            "duplicates": duplicates,
            "available": int(available or 0),
            "retried_orders": 0
        })
    try:
        cipher = token_cipher()
    except Exception:
        logging.exception("Token encryption is not configured")
        return web.json_response({"ok": False, "error": "encryption_not_configured"}, status=503)
    inserted = 0
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                for token in raw_lines:
                    fingerprint = hashlib.sha256(token.encode("utf-8")).hexdigest()
                    result = await conn.fetchval(
                        "INSERT INTO codex_tokens (token_ciphertext, token_fingerprint) "
                        "VALUES ($1, $2) ON CONFLICT (token_fingerprint) DO NOTHING RETURNING id",
                        cipher.encrypt(token.encode("utf-8")).decode("ascii"), fingerprint
                    )
                    if result:
                        inserted += 1
                if inserted:
                    await conn.execute(
                        "UPDATE product_inventory SET stock=stock+$1, updated_at=NOW() WHERE product_key='codex'",
                        inserted
                    )
        await audit_admin_action(user_id, "codex_tokens_import", f"added={inserted}; duplicates={len(raw_lines)-inserted}")
    except Exception:
        logging.exception("Codex token file import failed")
        return web.json_response({"ok": False, "error": "import_failed"}, status=500)
    pending = []
    async with pool.acquire() as conn:
        pending = await conn.fetch(
            "SELECT id FROM store_orders WHERE paid_at IS NOT NULL AND product_key='codex' "
            "AND status IN ('paid','processing','new') "
            "AND id NOT IN (SELECT order_id FROM order_deliveries) ORDER BY id LIMIT 50"
        )
    retried = 0
    retry_errors = 0
    for order in pending:
        try:
            if await fulfill_paid_order(int(order["id"])):
                retried += 1
        except Exception:
            retry_errors += 1
            logging.exception("Token import: fulfillment retry failed for order %s", order["id"])
    async with pool.acquire() as conn:
        available = await conn.fetchval("SELECT COUNT(*) FROM codex_tokens WHERE status='available'")
    return web.json_response({
        "ok": True, "added": inserted, "duplicates": len(raw_lines)-inserted,
        "available": int(available or 0), "retried_orders": retried,
        "retry_errors": retry_errors
    })


async def miniapp_balance_topup_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if not TOPUP_CARD_NUMBER:
        return web.json_response({"ok": False, "error": "topup_card_not_configured"}, status=503)
    try:
        amount = int(data.get("amount"))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_amount"}, status=400)
    if amount < 100 or amount > 1000000:
        return web.json_response({"ok": False, "error": "invalid_amount"}, status=400)
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock($1)", int(user_id))
                pending = await conn.fetchrow("""
                    SELECT id, amount, bonus_amount, credited_amount, bonus_multiplier
                    FROM balance_transactions
                    WHERE user_id=$1 AND transaction_type='deposit' AND status='pending'
                    ORDER BY id DESC LIMIT 1
                """, user_id)
                if pending:
                    return web.json_response({
                        "ok": True, "pending": True, "transaction_id": int(pending["id"]),
                        "amount": int(pending["amount"]), "bonus_amount": int(pending["bonus_amount"] or 0),
                        "credited_amount": int(pending["credited_amount"] or pending["amount"]),
                        "multiplier": float(pending["bonus_multiplier"] or 1),
                        "bank": TOPUP_BANK_NAME, "card_number": TOPUP_CARD_NUMBER,
                        "recipient_name": TOPUP_RECIPIENT_NAME
                    })
                lifetime_spent = int(await conn.fetchval("""
                    SELECT COALESCE(SUM(total_amount),0) FROM store_orders
                    WHERE user_id=$1 AND paid_at IS NOT NULL
                """, user_id) or 0)
                tier_name, multiplier = (
                    ("Platinum", 1.50) if lifetime_spent >= 15000 else
                    ("Gold", 1.40) if lifetime_spent >= 7500 else
                    ("Silver", 1.30) if lifetime_spent >= 3000 else
                    ("Bronze", 1.20)
                )
                vip_active = bool(await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM user_profiles WHERE user_id=$1 AND vip_until>NOW())",
                    user_id
                ))
                if vip_active:
                    multiplier += 0.15
                credited_amount = int(amount * multiplier)
                bonus_amount = credited_amount - amount
                transaction_id = await conn.fetchval("""
                    INSERT INTO balance_transactions
                        (user_id, amount, bonus_amount, credited_amount, bonus_multiplier,
                         transaction_type, status, description)
                    VALUES ($1, $2, $3, $4, $5, 'deposit', 'pending', $6)
                    RETURNING id
                """, user_id, amount, bonus_amount, credited_amount, multiplier,
                    "Пополнение баланса из Mini App")
    except Exception:
        logging.exception("Mini App balance top-up request failed for user %s", user_id)
        return web.json_response({"ok": False, "error": "topup_request_failed"}, status=500)
    await notify_admins(
        "🆕 Создана заявка на пополнение из Mini App.\n"
        f"Заявка №{transaction_id} · пользователь {user_id} · перевод {amount} ₽ · "
        f"бонус {bonus_amount} ₽ · к зачислению {credited_amount} ₽ (x{multiplier:g}).\n"
        "Ожидается чек; проверьте его в разделе «Заявки на пополнение»."
    )
    return web.json_response({
        "ok": True, "pending": False, "transaction_id": int(transaction_id),
        "amount": amount, "bonus_amount": bonus_amount, "credited_amount": credited_amount,
        "multiplier": multiplier, "tier": tier_name, "vip": vip_active,
        "bank": TOPUP_BANK_NAME, "card_number": TOPUP_CARD_NUMBER,
        "recipient_name": TOPUP_RECIPIENT_NAME
    })

async def miniapp_balance_topup_cancel_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    try:
        transaction_id = int(data.get("transaction_id"))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_transaction_id"}, status=400)
    if transaction_id <= 0:
        return web.json_response({"ok": False, "error": "invalid_transaction_id"}, status=400)
    async with pool.acquire() as conn:
        cancelled = await conn.fetchrow("""
            UPDATE balance_transactions
            SET status='cancelled'
            WHERE id=$1 AND user_id=$2
              AND transaction_type='deposit' AND status='pending'
            RETURNING id
        """, transaction_id, user_id)
    if not cancelled:
        return web.json_response({"ok": False, "error": "topup_not_pending"}, status=409)
    return web.json_response({"ok": True, "transaction_id": int(cancelled["id"]), "status": "cancelled"})


async def miniapp_balance_topup_status_api(request):
    user_id = validate_telegram_init_data(request.query.get("initData", ""))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    try:
        transaction_id = int(request.query.get("transaction_id", "0"))
    except (TypeError, ValueError):
        transaction_id = 0
    if transaction_id <= 0:
        return web.json_response({"ok": False, "error": "invalid_transaction_id"}, status=400)
    async with pool.acquire() as conn:
        tx = await conn.fetchrow("""
            SELECT id, amount, bonus_amount, credited_amount, status
            FROM balance_transactions
            WHERE id=$1 AND user_id=$2 AND transaction_type='deposit'
        """, transaction_id, user_id)
        balance = await conn.fetchval(
            "SELECT balance FROM user_balances WHERE user_id=$1", user_id
        )
    if not tx:
        return web.json_response({"ok": False, "error": "topup_not_found"}, status=404)
    return web.json_response({
        "ok": True, "transaction_id": int(tx["id"]),
        "amount": int(tx["amount"]), "bonus_amount": int(tx["bonus_amount"] or 0),
        "credited_amount": int(tx["credited_amount"] or tx["amount"]),
        "status": tx["status"], "balance": int(balance or 0)
    })


async def miniapp_balance_topup_receipt_api(request):
    user_id = validate_telegram_init_data(request.query.get("initData", ""))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    try:
        reader = await request.multipart()
        transaction_id = None
        upload = None
        while True:
            part = await reader.next()
            if part is None:
                break
            if part.name == "transaction_id":
                transaction_id = int((await part.text()).strip())
            elif part.name == "file":
                upload = part
                break
        if not transaction_id or upload is None:
            return web.json_response({"ok": False, "error": "missing_receipt"}, status=400)
        filename = os.path.basename(upload.filename or "receipt")
        content_type = (upload.headers.get("Content-Type") or "").lower()
        if content_type not in {"image/jpeg", "image/png", "image/webp", "application/pdf"}:
            return web.json_response({"ok": False, "error": "unsupported_file_type"}, status=400)
        chunks = []
        total = 0
        while True:
            chunk = await upload.read_chunk(size=64 * 1024)
            if not chunk:
                break
            total += len(chunk)
            if total > 5 * 1024 * 1024:
                return web.json_response({"ok": False, "error": "file_too_large"}, status=413)
            chunks.append(chunk)
        file_data = b"".join(chunks)
        if not file_data:
            return web.json_response({"ok": False, "error": "empty_file"}, status=400)
    except Exception:
        logging.exception("Invalid Mini App top-up receipt upload")
        return web.json_response({"ok": False, "error": "invalid_upload"}, status=400)
    async with pool.acquire() as conn:
        tx = await conn.fetchrow("""
            SELECT id, amount FROM balance_transactions
            WHERE id=$1 AND user_id=$2 AND transaction_type='deposit' AND status='pending'
        """, transaction_id, user_id)
    if not tx:
        return web.json_response({"ok": False, "error": "topup_not_pending"}, status=404)
    sent = 0
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_document(
                admin_id,
                BufferedInputFile(file_data, filename=filename),
                caption=(
                    f"🧾 ЧЕК К ЗАЯВКЕ НА ПОПОЛНЕНИЕ №{transaction_id}\n"
                    f"👤 Пользователь: {user_id}\n💰 Сумма: {tx['amount']} ₽\n"
                    "Проверьте перевод и подтвердите заявку в Mini App → Админ → Заявки на пополнение."
                )
            )
            sent += 1
        except Exception:
            logging.exception("Could not send top-up receipt to admin %s", admin_id)
    if not sent:
        return web.json_response({"ok": False, "error": "receipt_delivery_failed"}, status=502)
    async with pool.acquire() as conn:
        await conn.execute("""
            UPDATE balance_transactions SET receipt_submitted_at=NOW()
            WHERE id=$1 AND user_id=$2 AND status='pending'
        """, transaction_id, user_id)
    return web.json_response({"ok": True, "transaction_id": transaction_id})


async def miniapp_admin_balance_credit_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)

    try:
        target_value = str(data.get("user_id", "")).strip()
        amount = int(data.get("amount"))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_user_or_amount"}, status=400)
    operation_key = data.get("operation_key")
    description = data.get("description", "")
    target_user_id = None
    if target_value.startswith("@"):
        username = target_value[1:].strip().lstrip("@")
        if not username or len(username) > 32:
            return web.json_response({"ok": False, "error": "invalid_user_or_amount"}, status=400)
        async with pool.acquire() as conn:
            target_user_id = await conn.fetchval(
                "SELECT user_id FROM telegram_users WHERE LOWER(username)=LOWER($1)", username
            )
        if target_user_id is None:
            return web.json_response({"ok": False, "error": "username_not_found"}, status=404)
    else:
        try:
            target_user_id = int(target_value)
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": "invalid_user_or_amount"}, status=400)
    if target_user_id <= 0 or amount < 1 or amount > 1000000:
        return web.json_response({"ok": False, "error": "invalid_user_or_amount"}, status=400)
    if not isinstance(operation_key, str) or not (16 <= len(operation_key) <= 100):
        return web.json_response({"ok": False, "error": "invalid_operation_key"}, status=400)
    if not isinstance(description, str) or len(description) > 200:
        return web.json_response({"ok": False, "error": "invalid_description"}, status=400)

    description = description.strip() or "Ручное начисление администратором"
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                inserted = await conn.fetchval("""
                    INSERT INTO admin_balance_adjustments
                        (operation_key, admin_id, target_user_id, amount, description)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (operation_key) DO NOTHING
                    RETURNING id
                """, operation_key, admin_id, target_user_id, amount, description)
                if not inserted:
                    current_balance = await conn.fetchval(
                        "SELECT balance FROM user_balances WHERE user_id=$1",
                        target_user_id
                    )
                    return web.json_response({
                        "ok": True, "duplicate": True,
                        "balance": int(current_balance or 0),
                        "user_id": target_user_id
                    })

                await conn.execute("""
                    INSERT INTO user_balances (user_id, balance)
                    VALUES ($1, 0)
                    ON CONFLICT (user_id) DO NOTHING
                """, target_user_id)
                new_balance = await conn.fetchval("""
                    UPDATE user_balances
                    SET balance = balance + $2, updated_at = NOW()
                    WHERE user_id = $1
                    RETURNING balance
                """, target_user_id, amount)
                await conn.execute("""
                    INSERT INTO balance_transactions
                        (user_id, amount, transaction_type, status, description, completed_at)
                    VALUES ($1, $2, 'deposit', 'completed', $3, NOW())
                """, target_user_id, amount, description)
                await conn.execute("""
                    INSERT INTO admin_audit_log (admin_id, action, details)
                    VALUES ($1, $2, $3)
                """, admin_id, "balance_manual_credit",
                    f"user_id={target_user_id}; amount={amount}; operation={operation_key}")
    except Exception:
        logging.exception("Admin balance credit failed")
        return web.json_response({"ok": False, "error": "credit_failed"}, status=500)

    try:
        await bot.send_message(
            target_user_id,
            f"💰 На твой баланс DIGITAL AI начислено {amount} ₽.\n"
            f"Комментарий: {description}\n"
            f"Текущий баланс: {int(new_balance)} ₽"
        )
    except Exception:
        logging.exception("Could not notify user %s about manual balance credit", target_user_id)

    return web.json_response({
        "ok": True, "duplicate": False,
        "user_id": target_user_id, "amount": amount,
        "balance": int(new_balance)
    })




async def run_broadcast_job(job_id: int):
    try:
        async with pool.acquire() as conn:
            job = await conn.fetchrow("SELECT message FROM admin_broadcast_jobs WHERE id=$1", job_id)
            users = await conn.fetch("SELECT user_id FROM telegram_users ORDER BY user_id")
            await conn.execute(
                "UPDATE admin_broadcast_jobs SET status='running', total=$2 WHERE id=$1",
                job_id, len(users)
            )
        sent_count = 0
        failed_count = 0
        for row in users:
            try:
                await bot.send_message(int(row["user_id"]), job["message"])
                sent_count += 1
            except Exception as exc:
                failed_count += 1
                logging.info("Broadcast %s failed for user %s: %s", job_id, row["user_id"], exc)
            if (sent_count + failed_count) % 20 == 0:
                async with pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE admin_broadcast_jobs SET sent=$2, failed=$3 WHERE id=$1",
                        job_id, sent_count, failed_count
                    )
            await asyncio.sleep(0.05)
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE admin_broadcast_jobs
                SET status='done', sent=$2, failed=$3, finished_at=NOW()
                WHERE id=$1
            """, job_id, sent_count, failed_count)
    except Exception:
        logging.exception("Broadcast job %s failed", job_id)
        try:
            async with pool.acquire() as conn:
                await conn.execute(
                    "UPDATE admin_broadcast_jobs SET status='failed', sent=$2, failed=$3, finished_at=NOW() WHERE id=$1",
                    job_id, sent_count if 'sent_count' in locals() else 0,
                    failed_count if 'failed_count' in locals() else 0
                )
        except Exception:
            logging.exception("Could not mark broadcast job %s failed", job_id)


async def miniapp_admin_broadcast_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    message_text = data.get("message")
    if not isinstance(message_text, str) or not message_text.strip() or len(message_text.strip()) > 3000:
        return web.json_response({"ok": False, "error": "invalid_message"}, status=400)
    async with pool.acquire() as conn:
        recipients = await conn.fetchval("SELECT COUNT(*) FROM telegram_users")
        if not recipients:
            return web.json_response({"ok": False, "error": "no_recipients"}, status=409)
        job_id = await conn.fetchval("""
            INSERT INTO admin_broadcast_jobs(admin_id, message, total)
            VALUES($1, $2, $3) RETURNING id
        """, admin_id, message_text.strip(), int(recipients))
    task = asyncio.create_task(run_broadcast_job(int(job_id)))
    broadcast_tasks.add(task)
    task.add_done_callback(broadcast_tasks.discard)
    return web.json_response({"ok": True, "job_id": int(job_id), "total": int(recipients)})


async def miniapp_admin_broadcast_status_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    try:
        job_id = int(request.query.get("job_id", "0"))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_job_id"}, status=400)
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT id, status, total, sent, failed
            FROM admin_broadcast_jobs WHERE id=$1 AND admin_id=$2
        """, job_id, admin_id)
    if not row:
        return web.json_response({"ok": False, "error": "job_not_found"}, status=404)
    return web.json_response({
        "ok": True, "job_id": int(row["id"]), "status": row["status"],
        "total": int(row["total"]), "sent": int(row["sent"]), "failed": int(row["failed"])
    })


async def run_pr_scheduler():
    """Publish scheduled PR campaigns to the own channel and explicitly approved chats."""
    while True:
        try:
            async with pool.acquire() as conn:
                due = await conn.fetchrow("""
                    UPDATE pr_campaigns
                    SET status='publishing', updated_at=NOW()
                    WHERE id=(
                        SELECT id FROM pr_campaigns
                        WHERE status='scheduled' AND scheduled_at<=NOW()
                        ORDER BY scheduled_at,id
                        LIMIT 1
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING id,title,message,tracking_code
                """)
            if not due:
                await asyncio.sleep(15)
                continue
            try:
                post_text = (
                    f"{due['title']}\n\n{due['message']}\n\n"
                    f"🔗 Открыть DIGITAL AI: {PUBLIC_URL}/pr/{due['tracking_code']}"
                )
                channel_sent = await bot.send_message(
                    PR_CHANNEL_ID, post_text, disable_web_page_preview=False
                )
                async with pool.acquire() as conn:
                    targets = await conn.fetch("""
                        SELECT chat_id,title FROM pr_chat_targets
                        WHERE is_active=TRUE AND permission_confirmed=TRUE
                        ORDER BY created_at,chat_id
                        LIMIT 200
                    """)
                sent_count = 0
                failed_count = 0
                for target in targets:
                    async with pool.acquire() as conn:
                        claimed = await conn.fetchval("""
                            INSERT INTO pr_chat_deliveries(campaign_id,chat_id,status)
                            VALUES($1,$2,'sending')
                            ON CONFLICT(campaign_id,chat_id) DO NOTHING
                            RETURNING chat_id
                        """, due["id"], target["chat_id"])
                    if not claimed:
                        continue
                    try:
                        delivered = await bot.send_message(
                            int(target["chat_id"]), post_text,
                            disable_web_page_preview=False
                        )
                        async with pool.acquire() as conn:
                            await conn.execute("""
                                UPDATE pr_chat_deliveries
                                SET status='sent',telegram_message_id=$3,error=NULL,updated_at=NOW()
                                WHERE campaign_id=$1 AND chat_id=$2
                            """, due["id"], target["chat_id"], delivered.message_id)
                        sent_count += 1
                    except Exception as chat_exc:
                        async with pool.acquire() as conn:
                            await conn.execute("""
                                UPDATE pr_chat_deliveries
                                SET status='failed',error=$3,updated_at=NOW()
                                WHERE campaign_id=$1 AND chat_id=$2
                            """, due["id"], target["chat_id"], str(chat_exc)[:400])
                        failed_count += 1
                        logging.warning(
                            "PR campaign %s failed for chat %s: %s",
                            due["id"], target["chat_id"], str(chat_exc)[:300]
                        )
                    await asyncio.sleep(1.2)
                summary = f"Чаты: успешно {sent_count}, ошибок {failed_count}"
                async with pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE pr_campaigns
                        SET status='published', published_at=NOW(),
                            telegram_message_id=$2, last_error=$3, updated_at=NOW()
                        WHERE id=$1 AND status='publishing'
                    """, due["id"], channel_sent.message_id, summary if failed_count else None)
                logging.info(
                    "PR campaign %s published to channel and %s approved chats (%s failed)",
                    due["id"], sent_count, failed_count
                )
            except Exception as exc:
                logging.exception("PR campaign %s publication failed", due["id"])
                async with pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE pr_campaigns
                        SET status='failed', last_error=$2, updated_at=NOW()
                        WHERE id=$1 AND status='publishing'
                    """, due["id"], str(exc)[:500])
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.exception("PR scheduler loop failed")
            await asyncio.sleep(15)


async def pr_campaign_redirect(request):
    code = request.match_info.get("code", "")[:32]
    async with pool.acquire() as conn:
        campaign = await conn.fetchrow("""
            UPDATE pr_campaigns SET clicks=clicks+1, updated_at=NOW()
            WHERE tracking_code=$1 AND status IN ('scheduled','publishing','published')
            RETURNING tracking_code
        """, code)
    if not campaign or not BOT_USERNAME:
        raise web.HTTPNotFound(text="Campaign link not found")
    raise web.HTTPFound(location=f"https://t.me/{BOT_USERNAME}?start=pr_{campaign['tracking_code']}")


async def miniapp_admin_pr_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id,title,message,status,scheduled_at,published_at,
                   tracking_code,clicks,starts,last_error,created_at,
                   (SELECT COUNT(*) FROM pr_chat_deliveries d
                    WHERE d.campaign_id=pr_campaigns.id AND d.status='sent') AS chat_sent,
                   (SELECT COUNT(*) FROM pr_chat_deliveries d
                    WHERE d.campaign_id=pr_campaigns.id AND d.status='failed') AS chat_failed
            FROM pr_campaigns
            WHERE admin_id=$1
            ORDER BY created_at DESC
            LIMIT 50
        """, admin_id)
    return web.json_response({"ok": True, "channel": PR_CHANNEL_ID, "campaigns": [
        {
            "id": int(row["id"]), "title": row["title"], "message": row["message"],
            "status": row["status"],
            "scheduled_at": row["scheduled_at"].isoformat() if row["scheduled_at"] else None,
            "published_at": row["published_at"].isoformat() if row["published_at"] else None,
            "tracking_code": row["tracking_code"],
            "tracking_url": f"{PUBLIC_URL}/pr/{row['tracking_code']}",
            "clicks": int(row["clicks"]), "starts": int(row["starts"]),
            "chat_sent": int(row["chat_sent"]), "chat_failed": int(row["chat_failed"]),
            "last_error": row["last_error"],
            "created_at": row["created_at"].isoformat() if row["created_at"] else None
        } for row in rows
    ]})


async def miniapp_admin_pr_discover_api(request):
    """Search a public, read-only Telegram directory; never auto-join or auto-post."""
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)

    # Telediscover documents an anonymous, read-only public directory API.
    # Each search returns up to eight listings; no account or API key is required.
    queries = [
        "взаимный пиар",
        "взаимная реклама",
        "взаимопиар",
        "реклама продвижение",
        "mutual promotion",
        "telegram advertising",
    ]
    found = {}
    diagnostics = []
    timeout = aiohttp.ClientTimeout(total=30, connect=8)
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; DIGITAL-AI-PR-Machine/1.0)",
        "Accept": "application/json",
    }
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            for query in queries:
                stat = {"query": query, "http_status": None, "received": 0, "accepted": 0, "error": None}
                url = "https://telediscover.com/api/v1/search/" + quote(query, safe="")
                try:
                    async with session.get(url, allow_redirects=True) as response:
                        stat["http_status"] = response.status
                        if response.status == 404:
                            diagnostics.append(stat)
                            continue
                        if response.status != 200:
                            stat["error"] = "HTTP " + str(response.status)
                            diagnostics.append(stat)
                            if response.status == 429:
                                break
                            continue
                        payload = await response.json(content_type=None)
                    if not isinstance(payload, list):
                        stat["error"] = "Unexpected JSON format"
                        diagnostics.append(stat)
                        continue
                    stat["received"] = len(payload)
                    for item in payload:
                        if not isinstance(item, dict):
                            continue
                        username = str(item.get("username") or "").strip().lstrip("@")
                        if not re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
                            continue
                        # The discovery feature is specifically for group chats,
                        # not broadcast channels. The directory marks these as supergroup.
                        if item.get("type") != "supergroup":
                            continue
                        language = str(item.get("language") or "").strip().lower()
                        if language and language not in ("ru", "rus", "russian", "русский"):
                            continue
                        key = username.lower()
                        if key in found:
                            continue
                        name = str(item.get("name") or item.get("clean_name") or username)
                        description = str(item.get("short_description") or "")
                        category = str(item.get("category") or "")
                        members = item.get("total_members")
                        member_text = ""
                        if isinstance(members, (int, float)) and members >= 0:
                            member_text = " · участников: " + str(int(members))
                        found[key] = {
                            "username": username,
                            "url": "https://t.me/" + username,
                            "source": "Telediscover · " + (category or "публичный каталог"),
                            "description": (name + (" · " + description if description else "") + member_text)[:360]
                        }
                        stat["accepted"] += 1
                        if len(found) >= 60:
                            break
                except Exception as source_exc:
                    stat["error"] = str(source_exc)[:220]
                    logging.warning("PR discovery query %r failed: %s", query, stat["error"])
                diagnostics.append(stat)
                if len(found) >= 60:
                    break
    except Exception as exc:
        logging.exception("PR discovery request failed")
        return web.json_response({"ok": False, "error": "discovery_unavailable",
            "detail": str(exc)[:220]}, status=502)

    candidates = list(found.values())[:60]
    return web.json_response({
        "ok": True,
        "source_count": len(diagnostics),
        "count": len(candidates),
        "candidates": candidates,
        "diagnostics": diagnostics,
        "notice": "Это публичные кандидаты из каталога, а не подтверждённые рекламные площадки. Проверь правила и получи согласие администратора."
    })


async def miniapp_admin_pr_chats_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT chat_id,title,username,chat_type,is_active,permission_confirmed,created_at
            FROM pr_chat_targets ORDER BY created_at DESC LIMIT 300
        """)
        stats = await conn.fetchrow("""
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE is_active AND permission_confirmed) AS active
            FROM pr_chat_targets
        """)
    return web.json_response({"ok": True, "total": int(stats["total"]),
        "active": int(stats["active"]), "chats": [{
            "chat_id": int(row["chat_id"]), "title": row["title"],
            "username": row["username"], "chat_type": row["chat_type"],
            "is_active": bool(row["is_active"]),
            "permission_confirmed": bool(row["permission_confirmed"]),
            "created_at": row["created_at"].isoformat() if row["created_at"] else None
        } for row in rows]})


async def miniapp_admin_pr_chats_manage_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)

    action = data.get("action")
    if action == "add":
        chat_ref = str(data.get("chat_ref", "")).strip()
        if "t.me/" in chat_ref:
            public_part = chat_ref.split("t.me/", 1)[1].split("?", 1)[0].strip("/")
            if public_part.startswith("+") or public_part.startswith("joinchat/"):
                return web.json_response({"ok": False, "error": "invite_link_not_supported_add_bot_first"}, status=400)
            chat_ref = "@" + public_part.split("/", 1)[0].lstrip("@")
        if not chat_ref or len(chat_ref) > 100:
            return web.json_response({"ok": False, "error": "chat_reference_required"}, status=400)
        if data.get("permission_confirmed") is not True:
            return web.json_response({"ok": False, "error": "permission_confirmation_required"}, status=400)
        try:
            chat = await bot.get_chat(chat_ref)
            me = await bot.get_me()
            member = await bot.get_chat_member(chat.id, me.id)
        except Exception as exc:
            return web.json_response({"ok": False, "error": "chat_check_failed",
                "detail": str(exc)[:250]}, status=400)
        chat_type = chat.type.value if hasattr(chat.type, "value") else str(chat.type)
        if chat_type == "channel":
            # In broadcast channels Telegram requires the bot to be an admin
            # with the explicit right to publish messages.
            if member.status not in ("administrator", "creator"):
                return web.json_response({"ok": False, "error": "bot_must_be_channel_admin"}, status=400)
            if not getattr(member, "can_post_messages", False):
                return web.json_response({"ok": False, "error": "channel_post_permission_required"}, status=400)
        else:
            # In groups/supergroups a bot may post as an ordinary member.
            # It only needs to be present and not restricted from sending messages.
            if member.status == "left" or member.status == "kicked":
                return web.json_response({"ok": False, "error": "bot_must_be_added_to_group"}, status=400)
            if member.status == "restricted" and not getattr(member, "can_send_messages", False):
                return web.json_response({"ok": False, "error": "bot_cannot_send_messages"}, status=400)
            if member.status not in ("member", "administrator", "creator", "restricted"):
                return web.json_response({"ok": False, "error": "bot_must_be_added_to_group"}, status=400)
        title = (chat.title or chat.username or str(chat.id))[:200]
        username = chat.username
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO pr_chat_targets(chat_id,title,username,chat_type,is_active,
                    permission_confirmed,added_by)
                VALUES($1,$2,$3,$4,TRUE,TRUE,$5)
                ON CONFLICT(chat_id) DO UPDATE SET
                    title=EXCLUDED.title,username=EXCLUDED.username,chat_type=EXCLUDED.chat_type,
                    is_active=TRUE,permission_confirmed=TRUE,added_by=EXCLUDED.added_by,
                    updated_at=NOW()
            """, chat.id, title, username, chat_type, admin_id)
        return web.json_response({"ok": True, "chat_id": int(chat.id), "title": title})

    if action in ("toggle", "delete"):
        try:
            chat_id = int(data.get("chat_id", 0))
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": "invalid_chat_id"}, status=400)
        async with pool.acquire() as conn:
            if action == "delete":
                changed = await conn.fetchval(
                    "DELETE FROM pr_chat_targets WHERE chat_id=$1 RETURNING chat_id", chat_id
                )
            else:
                changed = await conn.fetchval("""
                    UPDATE pr_chat_targets SET is_active=NOT is_active,updated_at=NOW()
                    WHERE chat_id=$1 RETURNING chat_id
                """, chat_id)
        if not changed:
            return web.json_response({"ok": False, "error": "chat_not_found"}, status=404)
        return web.json_response({"ok": True, "chat_id": int(changed)})
    return web.json_response({"ok": False, "error": "invalid_action"}, status=400)


async def miniapp_admin_pr_manage_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)

    action = data.get("action")
    if action == "create":
        title = data.get("title")
        message_text = data.get("message")
        scheduled_raw = data.get("scheduled_at")
        if not isinstance(title, str) or not title.strip() or len(title.strip()) > 100:
            return web.json_response({"ok": False, "error": "title_required_max_100"}, status=400)
        if not isinstance(message_text, str) or not message_text.strip() or len(message_text.strip()) > 3000:
            return web.json_response({"ok": False, "error": "message_required_max_3000"}, status=400)
        if not isinstance(scheduled_raw, str):
            return web.json_response({"ok": False, "error": "scheduled_at_required"}, status=400)
        try:
            scheduled_at = datetime.fromisoformat(scheduled_raw.replace("Z", "+00:00"))
            if scheduled_at.tzinfo is None:
                raise ValueError("timezone_required")
            scheduled_at = scheduled_at.astimezone(timezone.utc)
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": "invalid_scheduled_at"}, status=400)
        now = datetime.now(timezone.utc)
        if scheduled_at < now - timedelta(minutes=1) or scheduled_at > now + timedelta(days=90):
            return web.json_response({"ok": False, "error": "schedule_must_be_within_90_days"}, status=400)
        code = secrets.token_urlsafe(8).replace("-", "").replace("_", "")[:10].lower()
        async with pool.acquire() as conn:
            campaign_id = await conn.fetchval("""
                INSERT INTO pr_campaigns(admin_id,title,message,tracking_code,status,scheduled_at)
                VALUES($1,$2,$3,$4,'scheduled',$5) RETURNING id
            """, admin_id, title.strip(), message_text.strip(), code, scheduled_at)
        return web.json_response({"ok": True, "campaign_id": int(campaign_id)})

    if action == "cancel":
        try:
            campaign_id = int(data.get("campaign_id", 0))
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": "invalid_campaign_id"}, status=400)
        async with pool.acquire() as conn:
            changed = await conn.fetchval("""
                UPDATE pr_campaigns SET status='cancelled',updated_at=NOW()
                WHERE id=$1 AND admin_id=$2 AND status='scheduled' RETURNING id
            """, campaign_id, admin_id)
        if not changed:
            return web.json_response({"ok": False, "error": "campaign_not_cancellable"}, status=409)
        return web.json_response({"ok": True, "campaign_id": int(changed)})

    return web.json_response({"ok": False, "error": "invalid_action"}, status=400)


async def miniapp_support_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    message_text = data.get("message")
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if not isinstance(message_text, str) or not message_text.strip() or len(message_text.strip()) > 3000:
        return web.json_response({"ok": False, "error": "invalid_message"}, status=400)
    ticket_id = data.get("ticket_id")
    if ticket_id is not None:
        try:
            ticket_id = int(ticket_id)
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": "invalid_ticket_id"}, status=400)
    async with pool.acquire() as conn:
        vip_priority = bool(await conn.fetchval(
            """SELECT (
                EXISTS(SELECT 1 FROM user_profiles WHERE user_id=$1 AND vip_until > NOW())
                OR COALESCE((SELECT SUM(total_amount) FROM store_orders
                             WHERE user_id=$1 AND paid_at IS NOT NULL),0) >= 15000
            )""",
            user_id
        ))
        if ticket_id is None:
            ticket_id = await conn.fetchval(
                "INSERT INTO support_tickets (user_id, message, priority) VALUES ($1, $2, $3) RETURNING id",
                user_id, message_text.strip(), vip_priority
            )
            is_new_ticket = True
        else:
            owned_ticket = await conn.fetchrow(
                "SELECT id, status FROM support_tickets WHERE id=$1 AND user_id=$2",
                ticket_id, user_id
            )
            if not owned_ticket:
                return web.json_response({"ok": False, "error": "ticket_not_found"}, status=404)
            if owned_ticket["status"] != "open":
                return web.json_response({"ok": False, "error": "ticket_closed"}, status=409)
            is_new_ticket = False
        await conn.execute(
            "INSERT INTO support_messages (ticket_id, sender_type, sender_id, message) VALUES ($1, 'user', $2, $3)",
            ticket_id, user_id, message_text.strip()
        )
        await conn.execute("UPDATE support_tickets SET updated_at=NOW() WHERE id=$1", ticket_id)
        priority = bool(await conn.fetchval("SELECT priority FROM support_tickets WHERE id=$1", ticket_id))
    priority_label = "⭐ VIP-ПРИОРИТЕТ · " if priority else ""
    if is_new_ticket:
        await add_user_notification(user_id, "💬 Обращение отправлено", f"Обращение №{ticket_id} передано поддержке.")
    for admin_id in ADMIN_IDS:
        try:
            admin_message = await bot.send_message(
                admin_id,
                f"{priority_label}💬 {'НОВОЕ ОБРАЩЕНИЕ' if is_new_ticket else 'СООБЩЕНИЕ В ОБРАЩЕНИИ'} №{ticket_id}\n"
                f"Покупатель: {user_id}\n\n{message_text.strip()}\n\n"
                "Ответь через функцию «Ответить» на это сообщение — ответ появится в чате Mini App."
            )
            async with pool.acquire() as conn:
                await conn.execute(
                    "INSERT INTO support_message_links (admin_message_id, user_id, ticket_id) VALUES ($1, $2, $3) "
                    "ON CONFLICT (admin_message_id) DO UPDATE SET user_id=EXCLUDED.user_id, ticket_id=EXCLUDED.ticket_id",
                    admin_message.message_id, user_id, ticket_id
                )
        except Exception:
            logging.exception("Не удалось уведомить администратора о сообщении поддержки")
    return web.json_response({"ok": True, "ticket_id": ticket_id, "created": is_new_ticket})

async def miniapp_support_chat_api(request):
    user_id = validate_telegram_init_data(request.query.get("initData", ""))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    try:
        ticket_id = int(request.query.get("ticket_id", "0"))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_ticket_id"}, status=400)
    async with pool.acquire() as conn:
        ticket = await conn.fetchrow(
            "SELECT id, status, priority, message, created_at FROM support_tickets WHERE id=$1 AND user_id=$2",
            ticket_id, user_id
        )
        if not ticket:
            return web.json_response({"ok": False, "error": "ticket_not_found"}, status=404)
        rows = await conn.fetch("""
            SELECT id, sender_type, message, created_at
            FROM support_messages WHERE ticket_id=$1 ORDER BY id ASC LIMIT 200
        """, ticket_id)
    messages = [{
        "id": row["id"], "sender": row["sender_type"],
        "message": row["message"],
        "created_at": row["created_at"].isoformat() if row["created_at"] else None
    } for row in rows]
    if not messages and ticket["message"]:
        messages.append({
            "id": 0, "sender": "user", "message": ticket["message"],
            "created_at": ticket["created_at"].isoformat() if ticket["created_at"] else None
        })
    return web.json_response({
        "ok": True, "ticket_id": ticket_id, "status": ticket["status"],
        "priority": bool(ticket["priority"]), "messages": messages
    })


async def miniapp_order_cancel_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    try:
        order_id = int(data.get("order_id", 0))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_order_id"}, status=400)
    if order_id <= 0:
        return web.json_response({"ok": False, "error": "invalid_order_id"}, status=400)

    async with pool.acquire() as conn:
        async with conn.transaction():
            order = await conn.fetchrow("""
                SELECT id, product_key, quantity, promo_code, status, payment_method,
                       paid_at, receipt_file_id, receipt_submitted_at
                FROM store_orders
                WHERE id=$1 AND user_id=$2
                FOR UPDATE
            """, order_id, user_id)
            if not order:
                return web.json_response({"ok": False, "error": "order_not_found"}, status=404)
            if order["status"] == "cancelled":
                return web.json_response({"ok": True, "order_id": order_id, "already_cancelled": True})
            if (order["payment_method"] != "bank" or order["status"] != "new"
                    or order["paid_at"] is not None or order["receipt_file_id"] is not None
                    or order["receipt_submitted_at"] is not None):
                return web.json_response({"ok": False, "error": "order_cannot_be_cancelled"}, status=409)

            await conn.execute("""
                UPDATE store_orders
                SET status='cancelled', updated_at=NOW()
                WHERE id=$1
            """, order_id)
            await conn.execute("""
                INSERT INTO store_order_status_history(order_id, status)
                VALUES($1, 'cancelled')
            """, order_id)

            if order["product_key"] == "codex":
                await conn.execute("""
                    UPDATE product_inventory
                    SET stock=stock+$2, updated_at=NOW()
                    WHERE product_key=$1
                """, order["product_key"], int(order["quantity"] or 0))

            if order["promo_code"]:
                await conn.execute("""
                    DELETE FROM promo_redemptions
                    WHERE order_id=$1 AND user_id=$2
                """, order_id, user_id)
                await conn.execute("""
                    UPDATE promo_codes
                    SET uses_count=GREATEST(uses_count-1, 0)
                    WHERE code=$1
                """, order["promo_code"])

    return web.json_response({"ok": True, "order_id": order_id})


async def miniapp_receipt_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)

    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)

    try:
        order_id = int(data.get("order_id", 0))
        encoded = data.get("image", "")
        filename = data.get("filename", "receipt.jpg")
        if not isinstance(encoded, str) or "," not in encoded:
            raise ValueError("invalid_image")
        if not isinstance(filename, str):
            filename = "receipt.jpg"
        filename = os.path.basename(filename)[:100] or "receipt.jpg"
        raw_image = base64.b64decode(encoded.split(",", 1)[1], validate=True)
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_image"}, status=400)

    if not raw_image or len(raw_image) > 8 * 1024 * 1024:
        return web.json_response({"ok": False, "error": "image_too_large"}, status=400)

    async with pool.acquire() as conn:
        order = await conn.fetchrow("""
            SELECT id, product_name, quantity, total_amount
            FROM store_orders
            WHERE id = $1 AND user_id = $2
              AND payment_method = 'bank'
              AND status = 'new' AND receipt_file_id IS NULL
        """, order_id, user_id)

    if not order:
        return web.json_response({"ok": False, "error": "order_not_found"}, status=404)

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="✅ Подтвердить оплату",
            callback_data=f"receipt_approve:{order_id}"
        )],
        [InlineKeyboardButton(
            text="❌ Отклонить чек",
            callback_data=f"receipt_reject:{order_id}"
        )]
    ])
    caption = (
        f"🧾 ЧЕК ИЗ MINI APP\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"Заказ №{order_id}\n"
        f"Покупатель: {user_id}\n"
        f"Товар: {order['product_name']}\n"
        f"Количество: {order['quantity']} шт.\n"
        f"Сумма: {order['total_amount']} ₽"
    )

    sent_file_id = None
    for admin_id in ADMIN_IDS:
        try:
            sent = await bot.send_document(
                admin_id,
                BufferedInputFile(raw_image, filename=filename),
                caption=caption,
                reply_markup=keyboard
            )
            if sent.document:
                sent_file_id = sent.document.file_id
        except Exception:
            logging.exception("Mini App: не удалось отправить чек администратору %s", admin_id)

    if not sent_file_id:
        return web.json_response({"ok": False, "error": "admin_delivery_failed"}, status=502)

    async with pool.acquire() as conn:
        updated = await conn.fetchval("""
            UPDATE store_orders
            SET receipt_file_id = $1,
                receipt_submitted_at = NOW(),
                updated_at = NOW()
            WHERE id = $2 AND user_id = $3
              AND status = 'new' AND receipt_file_id IS NULL
            RETURNING id
        """, sent_file_id, order_id, user_id)

    if not updated:
        return web.json_response({"ok": False, "error": "receipt_already_sent"}, status=409)

    return web.json_response({"ok": True, "order_id": order_id})




async def miniapp_admin_analytics_api(request):
    admin_id=validate_telegram_init_data(request.query.get("initData",""))
    if admin_id is None:return web.json_response({"ok":False,"error":"telegram_auth_failed"},status=401)
    if admin_id not in ADMIN_IDS:return web.json_response({"ok":False,"error":"forbidden"},status=403)
    async with pool.acquire() as conn:
        row=await conn.fetchrow("""
        SELECT
        (SELECT COUNT(*) FROM store_orders) orders_all,
        (SELECT COUNT(*) FROM store_orders WHERE status='done') orders_done,
        (SELECT COUNT(*) FROM store_orders WHERE status='new') orders_new,
        (SELECT COUNT(*) FROM store_orders WHERE status='processing') orders_processing,
        (SELECT COUNT(*) FROM store_orders WHERE status='ready') orders_ready,
        (SELECT COUNT(*) FROM store_orders WHERE status='cancelled') orders_cancelled,
        (SELECT COALESCE(SUM(total_amount),0) FROM store_orders WHERE paid_at IS NOT NULL) revenue_all,
        (SELECT COALESCE(SUM(total_amount),0) FROM store_orders WHERE paid_at>=CURRENT_DATE) revenue_today,
        (SELECT COALESCE(SUM(total_amount),0) FROM store_orders WHERE paid_at>=NOW()-INTERVAL '7 days') revenue_week,
        (SELECT COALESCE(SUM(total_amount),0) FROM store_orders WHERE paid_at>=NOW()-INTERVAL '30 days') revenue_month,
        (SELECT COUNT(*) FROM store_orders WHERE paid_at>=CURRENT_DATE) sales_today,
        (SELECT COUNT(*) FROM store_orders WHERE paid_at>=NOW()-INTERVAL '7 days') sales_week,
        (SELECT COUNT(*) FROM store_orders WHERE paid_at>=NOW()-INTERVAL '30 days') sales_month,
        (SELECT COALESCE(AVG(total_amount),0) FROM store_orders WHERE paid_at IS NOT NULL) average_check,
        (SELECT COUNT(*) FROM telegram_users) users,
        (SELECT COUNT(*) FROM user_profiles WHERE vip_until>NOW()) vip_users,
        (SELECT COALESCE(SUM(balance),0) FROM user_balances) balances_total,
        (SELECT COALESCE(SUM(points),0) FROM loyalty_accounts) points_total,
        (SELECT COUNT(*) FROM user_profiles WHERE referred_by IS NOT NULL) referrals,
        (SELECT COUNT(*) FROM user_profiles WHERE referral_rewarded=TRUE) rewarded_referrals,
        (SELECT COUNT(*) FROM promo_codes) promos_total,
        (SELECT COUNT(*) FROM promo_codes WHERE is_active=TRUE) promos_active,
        (SELECT COALESCE(SUM(uses_count),0) FROM promo_codes) promo_uses,
        (SELECT COUNT(*) FROM reviews) reviews_total,
        (SELECT COALESCE(AVG(rating),0) FROM reviews) review_rating,
        (SELECT COUNT(*) FROM case_openings) cases_opened,
        (SELECT COUNT(*) FROM codex_tokens WHERE status='available') stock_available,
        (SELECT COUNT(*) FROM codex_tokens WHERE status='delivered') stock_delivered
        """)
        settings=await conn.fetchrow("SELECT (SELECT setting_value FROM store_settings WHERE setting_key='codex_price') price,(SELECT setting_value FROM store_settings WHERE setting_key='sales_enabled') sales_enabled")
    fields=["orders_all","orders_done","orders_new","orders_processing","orders_ready","orders_cancelled","revenue_all","revenue_today","revenue_week","revenue_month","sales_today","sales_week","sales_month","users","vip_users","balances_total","points_total","referrals","rewarded_referrals","promos_total","promos_active","promo_uses","reviews_total","cases_opened","stock_available","stock_delivered"]
    result={k:int(row[k] or 0) for k in fields}
    result["average_check"]=round(float(row["average_check"] or 0),2)
    result["review_rating"]=round(float(row["review_rating"] or 0),2)
    result["price"]=int(settings["price"] or PRODUCTS["codex"]["rub_price"])
    result["sales_enabled"]=str(settings["sales_enabled"] or "true").lower()=="true"
    return web.json_response({"ok":True,"analytics":result})


async def miniapp_admin_system_api(request):
    global LAST_CPU_SAMPLE
    admin_id=validate_telegram_init_data(request.query.get("initData",""))
    if admin_id is None:return web.json_response({"ok":False,"error":"telegram_auth_failed"},status=401)
    if admin_id not in ADMIN_IDS:return web.json_response({"ok":False,"error":"forbidden"},status=403)
    started=time.monotonic()
    try:
        async with pool.acquire() as conn:
            metrics=await conn.fetchrow("""
                SELECT
                    (SELECT COUNT(*) FROM system_health_events
                     WHERE status IN ('error','failed','critical')
                       AND created_at>=NOW()-INTERVAL '24 hours') AS errors,
                    (SELECT COUNT(*) FROM store_orders
                     WHERE status='new' AND payment_method='bank'
                       AND receipt_file_id IS NOT NULL) AS receipts,
                    (SELECT COUNT(*) FROM store_orders
                     WHERE paid_at IS NOT NULL
                       AND status IN ('paid','processing','ready')) AS pending,
                    (SELECT COUNT(*) FROM order_deliveries
                     WHERE delivery_status='failed') AS failed_deliveries,
                    (SELECT COUNT(*) FROM order_deliveries
                     WHERE delivery_status='sending'
                       AND created_at<NOW()-INTERVAL '10 minutes') AS stuck_deliveries,
                    (SELECT COUNT(*) FROM codex_tokens
                     WHERE status='available') AS stock,
                    (SELECT component FROM system_health_events
                     ORDER BY id DESC LIMIT 1) AS latest_component,
                    (SELECT status FROM system_health_events
                     ORDER BY id DESC LIMIT 1) AS latest_status,
                    (SELECT details FROM system_health_events
                     ORDER BY id DESC LIMIT 1) AS latest_details,
                    (SELECT created_at FROM system_health_events
                     ORDER BY id DESC LIMIT 1) AS latest_created_at
            """)
            db_ms=round((time.monotonic()-started)*1000,1)
            latest=({
                "component":metrics["latest_component"],
                "status":metrics["latest_status"],
                "details":metrics["latest_details"],
                "created_at":metrics["latest_created_at"],
            } if metrics["latest_created_at"] else None)
            recent_errors=await conn.fetch("""
                SELECT component,status,details,created_at
                FROM system_health_events
                WHERE status IN ('error','failed','critical')
                ORDER BY id DESC LIMIT 15
            """)
            errors=metrics["errors"]
            receipts=metrics["receipts"]
            pending=metrics["pending"]
            failed_deliveries=metrics["failed_deliveries"]
            stuck_deliveries=metrics["stuck_deliveries"]
            stock=metrics["stock"]
        now_mono = time.monotonic()
        usage = resource.getrusage(resource.RUSAGE_SELF)
        cpu_seconds = usage.ru_utime + usage.ru_stime
        cpu_percent = None
        if LAST_CPU_SAMPLE is not None:
            previous_time, previous_cpu = LAST_CPU_SAMPLE
            elapsed = now_mono - previous_time
            if elapsed > 0:
                cpu_percent = round(min(100.0, max(0.0, (cpu_seconds - previous_cpu) / elapsed / max(1, os.cpu_count() or 1) * 100)), 1)
        LAST_CPU_SAMPLE = (now_mono, cpu_seconds)
        try:
            load_average = round(os.getloadavg()[0], 2)
        except (AttributeError, OSError):
            load_average = None
        memory = read_system_memory()
        return web.json_response({"ok":True,"service":"online","database":"connected","db_ms":db_ms,"uptime_seconds":int(time.time()-PROCESS_STARTED_AT),"pool_size":pool.get_size(),"pool_idle":pool.get_idle_size(),"pool_max":pool.get_max_size(),"cpu_percent":cpu_percent,"process_memory_mb":read_process_memory_mb(),"system_memory":memory,"cpu_cores":os.cpu_count() or 1,"load_average_1m":load_average,"event_loop_lag_ms":EVENT_LOOP_LAG_MS,"bot_username":BOT_USERNAME,"stock":int(stock or 0),"pending_receipts":int(receipts or 0),"pending_paid":int(pending or 0),"failed_deliveries":int(failed_deliveries or 0),"stuck_deliveries":int(stuck_deliveries or 0),"errors_24h":int(errors or 0),"recent_errors":[{"component":r["component"],"status":r["status"],"details":r["details"],"created_at":r["created_at"].isoformat() if r["created_at"] else None} for r in recent_errors],"last_event":({"component":latest["component"],"status":latest["status"],"details":latest["details"],"created_at":latest["created_at"].isoformat() if latest["created_at"] else None} if latest else None),"checked_at":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime())})
    except Exception:
        logging.exception("Admin system status check failed")
        return web.json_response({"ok":False,"service":"degraded","database":"unavailable"},status=503)


async def miniapp_admin_clear_errors_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)

    async with pool.acquire() as conn:
        async with conn.transaction():
            deleted = await conn.fetchval("""
                WITH removed AS (
                    DELETE FROM system_health_events
                    WHERE status IN ('error', 'failed', 'critical')
                    RETURNING id
                )
                SELECT COUNT(*) FROM removed
            """)
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1, 'clear_error_log', $2)",
                admin_id, f"Удалено записей журнала ошибок: {int(deleted or 0)}"
            )

    return web.json_response({"ok": True, "deleted": int(deleted or 0)})


async def miniapp_admin_settings_api(request):
    try:data=await request.json()
    except Exception:return web.json_response({"ok":False,"error":"invalid_json"},status=400)
    if not isinstance(data,dict):return web.json_response({"ok":False,"error":"invalid_payload"},status=400)
    admin_id=validate_telegram_init_data(data.get("initData"))
    if admin_id is None:return web.json_response({"ok":False,"error":"telegram_auth_failed"},status=401)
    if admin_id not in ADMIN_IDS:return web.json_response({"ok":False,"error":"forbidden"},status=403)
    price=data.get("price");enabled=data.get("sales_enabled")
    if not isinstance(price,int) or isinstance(price,bool) or not 1<=price<=1000000:return web.json_response({"ok":False,"error":"invalid_price"},status=400)
    if not isinstance(enabled,bool):return web.json_response({"ok":False,"error":"invalid_sales_enabled"},status=400)
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO store_settings(setting_key,setting_value) VALUES('codex_price',$1) ON CONFLICT(setting_key) DO UPDATE SET setting_value=EXCLUDED.setting_value",str(price))
        await conn.execute("INSERT INTO store_settings(setting_key,setting_value) VALUES('sales_enabled',$1) ON CONFLICT(setting_key) DO UPDATE SET setting_value=EXCLUDED.setting_value","true" if enabled else "false")
        await conn.execute("INSERT INTO admin_audit_log(admin_id,action,details) VALUES($1,'miniapp_store_settings',$2)",admin_id,f"price={price}; sales_enabled={enabled}")
    return web.json_response({"ok":True,"price":price,"sales_enabled":enabled})




async def miniapp_admin_users_api(request):
    owner_id = validate_telegram_init_data(request.query.get("initData", ""))
    if owner_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if owner_id != OWNER_ADMIN_ID:
        return web.json_response({"ok": False, "error": "owner_only"}, status=403)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT a.user_id, a.role, a.created_at,
                   t.username, t.first_name, t.last_name
            FROM admin_users a
            LEFT JOIN telegram_users t ON t.user_id=a.user_id
            ORDER BY CASE WHEN a.role='owner' THEN 0 ELSE 1 END, a.created_at
        """)
    return web.json_response({"ok": True, "admins": [
        {
            "user_id": int(row["user_id"]),
            "role": row["role"],
            "label": ("@" + row["username"]) if row["username"] else
                     (" ".join(x for x in (row["first_name"], row["last_name"]) if x) or "Пользователь"),
            "created_at": row["created_at"].isoformat() if row["created_at"] else None
        } for row in rows
    ]})


async def miniapp_admin_customers_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    query = str(request.query.get("q", "")).strip()
    if len(query) < 2:
        return web.json_response({"ok": True, "users": []})
    async with pool.acquire() as conn:
        if query.startswith("@"):
            username = query[1:].strip().lstrip("@")
            rows = await conn.fetch("""
                SELECT t.user_id, t.username, t.first_name, t.last_name,
                       COALESCE(b.balance,0) AS balance,
                       COALESCE(l.points,0) AS points, p.vip_until,
                       bu.user_id IS NOT NULL AS is_blocked,
                       (SELECT COUNT(*) FROM store_orders o WHERE o.user_id=t.user_id) AS orders_count,
                       (SELECT COALESCE(SUM(o.total_amount),0) FROM store_orders o WHERE o.user_id=t.user_id AND o.paid_at IS NOT NULL) AS spent
                FROM telegram_users t
                LEFT JOIN user_balances b ON b.user_id=t.user_id
                LEFT JOIN loyalty_accounts l ON l.user_id=t.user_id
                LEFT JOIN user_profiles p ON p.user_id=t.user_id
                LEFT JOIN blocked_users bu ON bu.user_id=t.user_id
                WHERE LOWER(t.username) LIKE LOWER($1)
                ORDER BY t.updated_at DESC LIMIT 20
            """, username + "%")
        else:
            try:
                target_id = int(query)
            except ValueError:
                return web.json_response({"ok": False, "error": "invalid_query"}, status=400)
            rows = await conn.fetch("""
                SELECT x.user_id, u.username, u.first_name, u.last_name,
                       COALESCE(b.balance,0) AS balance,
                       COALESCE(l.points,0) AS points, p.vip_until,
                       bu.user_id IS NOT NULL AS is_blocked,
                       (SELECT COUNT(*) FROM store_orders o WHERE o.user_id=x.user_id) AS orders_count,
                       (SELECT COALESCE(SUM(o.total_amount),0) FROM store_orders o WHERE o.user_id=x.user_id AND o.paid_at IS NOT NULL) AS spent
                FROM (SELECT $1::BIGINT AS user_id) x
                LEFT JOIN telegram_users u ON u.user_id=x.user_id
                LEFT JOIN user_balances b ON b.user_id=x.user_id
                LEFT JOIN loyalty_accounts l ON l.user_id=x.user_id
                LEFT JOIN user_profiles p ON p.user_id=x.user_id
                LEFT JOIN blocked_users bu ON bu.user_id=x.user_id
                WHERE u.user_id IS NOT NULL OR b.user_id IS NOT NULL OR p.user_id IS NOT NULL
                   OR EXISTS(SELECT 1 FROM store_orders WHERE user_id=x.user_id)
            """, target_id)
    return web.json_response({"ok": True, "users": [{
        "user_id": int(r["user_id"]),
        "username": r["username"],
        "name": " ".join(x for x in (r["first_name"], r["last_name"]) if x),
        "balance": int(r["balance"] or 0),
        "points": int(r["points"] or 0),
        "vip_until": r["vip_until"].isoformat() if r["vip_until"] else None,
        "is_blocked": bool(r["is_blocked"]),
        "orders_count": int(r["orders_count"] or 0),
        "spent": int(r["spent"] or 0)
    } for r in rows]})


async def miniapp_admin_customer_manage_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    try:
        target_id = int(data.get("user_id", 0))
    except (TypeError, ValueError):
        target_id = 0
    action = data.get("action")
    if target_id <= 0 or action not in ("block", "unblock", "edit"):
        return web.json_response({"ok": False, "error": "invalid_request"}, status=400)
    is_protected_account = target_id == OWNER_ADMIN_ID or target_id in ADMIN_IDS
    is_owner_editing_self = (
        action == "edit"
        and int(admin_id) == OWNER_ADMIN_ID
        and target_id == OWNER_ADMIN_ID
    )
    if is_protected_account and not is_owner_editing_self:
        return web.json_response({"ok": False, "error": "cannot_change_admin"}, status=400)

    if action == "edit":
        try:
            balance_delta = int(data.get("balance_delta", 0))
            points_value = data.get("points")
            vip_days = data.get("vip_days")
            points_value = None if points_value in (None, "") else int(points_value)
            vip_days = None if vip_days in (None, "") else int(vip_days)
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": "invalid_edit_values"}, status=400)
        if abs(balance_delta) > 1000000:
            return web.json_response({"ok": False, "error": "invalid_balance_delta"}, status=400)
        if points_value is not None and not 0 <= points_value <= 1000000000:
            return web.json_response({"ok": False, "error": "invalid_points"}, status=400)
        if vip_days is not None and not 0 <= vip_days <= 365:
            return web.json_response({"ok": False, "error": "invalid_vip_days"}, status=400)
        if balance_delta == 0 and points_value is None and vip_days is None:
            return web.json_response({"ok": False, "error": "nothing_to_update"}, status=400)
        operation_key = data.get("operation_key")
        if balance_delta and (not isinstance(operation_key, str) or not 16 <= len(operation_key) <= 100):
            return web.json_response({"ok": False, "error": "invalid_operation_key"}, status=400)

        new_balance = None
        new_points = None
        vip_until = None
        async with pool.acquire() as conn:
            async with conn.transaction():
                if balance_delta:
                    await conn.execute("""
                        INSERT INTO user_balances(user_id, balance)
                        VALUES($1, 0) ON CONFLICT(user_id) DO NOTHING
                    """, target_id)
                    current_balance = await conn.fetchval(
                        "SELECT balance FROM user_balances WHERE user_id=$1 FOR UPDATE",
                        target_id
                    )
                    if int(current_balance or 0) + balance_delta < 0:
                        return web.json_response({"ok": False, "error": "insufficient_balance"}, status=400)
                    inserted = await conn.fetchval("""
                        INSERT INTO admin_balance_adjustments
                            (operation_key, admin_id, target_user_id, amount, description)
                        VALUES ($1, $2, $3, $4, $5)
                        ON CONFLICT (operation_key) DO NOTHING
                        RETURNING id
                    """, operation_key, int(admin_id), target_id, abs(balance_delta),
                         "Корректировка баланса администратором")
                    if not inserted:
                        return web.json_response({"ok": False, "error": "duplicate_operation"}, status=409)
                    new_balance = await conn.fetchval("""
                        UPDATE user_balances
                        SET balance=balance+$2, updated_at=NOW()
                        WHERE user_id=$1
                        RETURNING balance
                    """, target_id, balance_delta)
                    await conn.execute("""
                        INSERT INTO balance_transactions
                            (user_id, amount, transaction_type, status, description, completed_at)
                        VALUES($1, $2, $3, 'completed', $4, NOW())
                    """, target_id, balance_delta,
                         "deposit" if balance_delta > 0 else "refund",
                         "Ручная корректировка баланса администратором")
                if points_value is not None:
                    await conn.execute("""
                        INSERT INTO loyalty_accounts(user_id, points)
                        VALUES($1, 0) ON CONFLICT(user_id) DO NOTHING
                    """, target_id)
                    old_points = await conn.fetchval(
                        "SELECT points FROM loyalty_accounts WHERE user_id=$1 FOR UPDATE",
                        target_id
                    )
                    points_change = points_value - int(old_points or 0)
                    await conn.execute("""
                        UPDATE loyalty_accounts SET points=$2, updated_at=NOW()
                        WHERE user_id=$1
                    """, target_id, points_value)
                    if points_change:
                        await conn.execute("""
                            INSERT INTO loyalty_transactions
                                (user_id, points, transaction_type, description)
                            VALUES($1, $2, 'admin', $3)
                        """, target_id, points_change,
                             "Изменение бонусных баллов администратором")
                    new_points = points_value
                    if points_change:
                        await conn.execute(
                            "INSERT INTO user_notifications(user_id, title, body) VALUES($1, $2, $3)",
                            target_id, "⭐ Изменены бонусные баллы",
                            f"Администратор обновил количество бонусных баллов. Текущий баланс: {points_value}."
                        )
                if vip_days is not None:
                    await conn.execute("""
                        INSERT INTO user_profiles(user_id)
                        VALUES($1) ON CONFLICT(user_id) DO NOTHING
                    """, target_id)
                    vip_until = await conn.fetchval("""
                        UPDATE user_profiles
                        SET vip_until=CASE WHEN $2=0 THEN NULL
                                           ELSE NOW()+make_interval(days=>$2) END
                        WHERE user_id=$1
                        RETURNING vip_until
                    """, target_id, vip_days)
                    vip_text = (
                        "VIP-статус отключён."
                        if vip_until is None
                        else f"VIP активен до {vip_until.strftime('%d.%m.%Y %H:%M')} UTC."
                    )
                    await conn.execute(
                        "INSERT INTO user_notifications(user_id, title, body) VALUES($1, $2, $3)",
                        target_id, "⭐ Обновлён VIP-статус", vip_text
                    )
                if balance_delta:
                    await conn.execute(
                        "INSERT INTO user_notifications(user_id, title, body) VALUES($1, $2, $3)",
                        target_id, "💰 Изменён баланс",
                        ("Баланс изменён на " + ("+" if balance_delta > 0 else "") +
                         f"{balance_delta} ₽. Текущий баланс: {int(new_balance)} ₽.")
                    )
                await conn.execute(
                    "INSERT INTO admin_audit_log(admin_id,action,details) VALUES($1,'customer_edited',$2)",
                    int(admin_id),
                    f"user_id={target_id}; balance_delta={balance_delta}; points={points_value}; vip_days={vip_days}"
                )
        if balance_delta:
            try:
                await bot.send_message(
                    target_id,
                    ("💰 Баланс изменён администратором на " +
                     ("+" if balance_delta > 0 else "") + f"{balance_delta} ₽. " +
                     f"Текущий баланс: {int(new_balance)} ₽.")
                )
            except Exception:
                logging.exception("Could not notify customer %s about balance adjustment", target_id)
        return web.json_response({
            "ok": True, "action": "edit", "user_id": target_id,
            "balance": int(new_balance) if new_balance is not None else None,
            "points": new_points,
            "vip_until": vip_until.isoformat() if vip_until else None
        })

    async with pool.acquire() as conn:
        async with conn.transaction():
            if action == "block":
                await conn.execute("""
                    INSERT INTO blocked_users(user_id, blocked_by, reason)
                    VALUES($1,$2,$3)
                    ON CONFLICT(user_id) DO UPDATE SET blocked_by=EXCLUDED.blocked_by,
                        reason=EXCLUDED.reason, created_at=NOW()
                """, target_id, int(admin_id), str(data.get("reason", ""))[:300])
            else:
                await conn.execute("DELETE FROM blocked_users WHERE user_id=$1", target_id)
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id,action,details) VALUES($1,$2,$3)",
                int(admin_id), "customer_" + action, f"user_id={target_id}"
            )
    return web.json_response({"ok": True, "action": action, "user_id": target_id})


async def miniapp_admin_users_manage_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    owner_id = validate_telegram_init_data(data.get("initData"))
    if owner_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if owner_id != OWNER_ADMIN_ID:
        return web.json_response({"ok": False, "error": "owner_only"}, status=403)
    action = data.get("action")
    target_value = str(data.get("user_id", "")).strip()
    if target_value.startswith("@"):
        username = target_value[1:].strip()
        if not username or not username.replace("_", "").isalnum() or not 5 <= len(username) <= 32:
            return web.json_response({"ok": False, "error": "invalid_user_id"}, status=400)
        async with pool.acquire() as conn:
            target_id = await conn.fetchval(
                "SELECT user_id FROM telegram_users WHERE LOWER(username)=LOWER($1)",
                username
            )
        if not target_id:
            return web.json_response({"ok": False, "error": "username_not_found"}, status=404)
        target_id = int(target_id)
    else:
        try:
            target_id = int(target_value)
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": "invalid_user_id"}, status=400)
    if target_id <= 0:
        return web.json_response({"ok": False, "error": "invalid_user_id"}, status=400)
    if target_id == OWNER_ADMIN_ID:
        return web.json_response({"ok": False, "error": "cannot_change_owner"}, status=400)
    async with pool.acquire() as conn:
        if action == "add":
            await conn.execute("""
                INSERT INTO admin_users(user_id, role, added_by)
                VALUES($1, 'admin', $2)
                ON CONFLICT(user_id) DO NOTHING
            """, target_id, owner_id)
            ADMIN_IDS.add(target_id)
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1, 'admin_added', $2)",
                owner_id, f"target_user_id={target_id}"
            )
        elif action == "remove":
            await conn.execute("DELETE FROM admin_users WHERE user_id=$1 AND role='admin'", target_id)
            ADMIN_IDS.discard(target_id)
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1, 'admin_removed', $2)",
                owner_id, f"target_user_id={target_id}"
            )
        else:
            return web.json_response({"ok": False, "error": "invalid_action"}, status=400)
    return web.json_response({"ok": True, "action": action, "user_id": target_id})




async def miniapp_admin_support_tickets_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    status_filter = request.query.get("status", "all")
    if status_filter not in ("all", "open", "closed"):
        status_filter = "all"
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT st.id, st.user_id, st.message, st.status, st.priority,
                   st.created_at, st.updated_at, st.closed_at, st.closed_by,
                   tu.username, tu.first_name, tu.last_name,
                   last_msg.message AS last_message,
                   last_msg.sender_type AS last_sender
            FROM support_tickets st
            LEFT JOIN telegram_users tu ON tu.user_id=st.user_id
            LEFT JOIN LATERAL (
                SELECT message, sender_type
                FROM support_messages
                WHERE ticket_id=st.id
                ORDER BY id DESC LIMIT 1
            ) last_msg ON TRUE
            WHERE ($1='all' OR st.status=$1)
            ORDER BY (st.status='open') DESC, st.priority DESC,
                     st.updated_at DESC NULLS LAST, st.id DESC
            LIMIT 100
        """, status_filter)
    return web.json_response({"ok": True, "tickets": [{
        "id": int(r["id"]), "user_id": int(r["user_id"]),
        "username": r["username"],
        "name": " ".join(x for x in (r["first_name"], r["last_name"]) if x),
        "status": r["status"], "priority": bool(r["priority"]),
        "created_at": r["created_at"].isoformat() if r["created_at"] else None,
        "updated_at": r["updated_at"].isoformat() if r["updated_at"] else None,
        "closed_at": r["closed_at"].isoformat() if r["closed_at"] else None,
        "closed_by": int(r["closed_by"]) if r["closed_by"] else None,
        "last_message": r["last_message"] or r["message"] or "",
        "last_sender": r["last_sender"] or "user"
    } for r in rows]})


async def miniapp_admin_support_ticket_action_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    try:
        ticket_id = int(data.get("ticket_id", 0))
    except (TypeError, ValueError):
        ticket_id = 0
    action = data.get("action")
    if ticket_id <= 0 or action not in ("close", "reopen"):
        return web.json_response({"ok": False, "error": "invalid_request"}, status=400)
    target_status = "closed" if action == "close" else "open"
    async with pool.acquire() as conn:
        async with conn.transaction():
            ticket = await conn.fetchrow("""
                UPDATE support_tickets
                SET status=$1,
                    closed_at=CASE WHEN $1='closed' THEN NOW() ELSE NULL END,
                    closed_by=CASE WHEN $1='closed' THEN $2::BIGINT ELSE NULL END,
                    updated_at=NOW()
                WHERE id=$3 AND status IS DISTINCT FROM $1
                RETURNING id, user_id
            """, target_status, int(admin_id), ticket_id)
            if not ticket:
                exists = await conn.fetchval("SELECT EXISTS(SELECT 1 FROM support_tickets WHERE id=$1)", ticket_id)
                if not exists:
                    return web.json_response({"ok": False, "error": "ticket_not_found"}, status=404)
                return web.json_response({"ok": False, "error": "already_in_this_status"}, status=409)
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1,$2,$3)",
                int(admin_id), "support_ticket_" + action, f"ticket_id={ticket_id}; user_id={ticket['user_id']}"
            )
    user_id = int(ticket["user_id"])
    if action == "close":
        title, body = "Обращение закрыто", f"Обращение №{ticket_id} закрыто поддержкой. Если вопрос не решён, можно написать в поддержку и создать новое обращение."
        telegram_text = f"✅ Обращение №{ticket_id} закрыто поддержкой. Если вопрос не решён, создай новое обращение в Mini App."
    else:
        title, body = "Обращение возобновлено", f"Обращение №{ticket_id} снова открыто. Поддержка продолжит работу."
        telegram_text = f"↩️ Обращение №{ticket_id} снова открыто. Можешь продолжить переписку в Mini App."
    try:
        await add_user_notification(user_id, title, body)
    except Exception:
        logging.exception("Не удалось создать уведомление о статусе обращения")
    try:
        await bot.send_message(user_id, telegram_text)
    except Exception:
        logging.info("Не удалось отправить Telegram-уведомление о статусе обращения пользователю %s", user_id)
    return web.json_response({"ok": True, "ticket_id": ticket_id, "status": target_status})


async def miniapp_admin_topups_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, user_id, amount, bonus_amount, credited_amount, bonus_multiplier, status, description, created_at, completed_at, receipt_submitted_at
            FROM balance_transactions
            WHERE transaction_type='deposit'
            ORDER BY id DESC
            LIMIT 100
        """)
    return web.json_response({"ok": True, "topups": [
        {"id": int(r["id"]), "user_id": int(r["user_id"]),
         "amount": int(r["amount"]), "bonus_amount": int(r["bonus_amount"] or 0),
         "credited_amount": int(r["credited_amount"] or r["amount"]),
         "bonus_multiplier": float(r["bonus_multiplier"] or 1), "status": r["status"],
         "description": r["description"] or "",
         "created_at": r["created_at"].isoformat() if r["created_at"] else None,
         "completed_at": r["completed_at"].isoformat() if r["completed_at"] else None,
         "receipt_submitted_at": r["receipt_submitted_at"].isoformat() if r["receipt_submitted_at"] else None}
        for r in rows
    ]})


async def miniapp_admin_topup_action_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    try:
        transaction_id = int(data.get("transaction_id", 0))
    except (TypeError, ValueError):
        transaction_id = 0
    action = data.get("action")
    if transaction_id <= 0 or action not in ("approve", "reject"):
        return web.json_response({"ok": False, "error": "invalid_request"}, status=400)
    async with pool.acquire() as conn:
        async with conn.transaction():
            if action == "approve":
                tx = await conn.fetchrow("""
                    UPDATE balance_transactions
                    SET status='completed', completed_at=NOW()
                    WHERE id=$1 AND transaction_type='deposit' AND status='pending'
                      AND (description IS DISTINCT FROM 'Пополнение баланса из Mini App'
                           OR receipt_submitted_at IS NOT NULL)
                    RETURNING user_id, amount, bonus_amount, credited_amount
                """, transaction_id)
                if tx:
                    await conn.execute("""
                        INSERT INTO user_balances(user_id) VALUES($1)
                        ON CONFLICT(user_id) DO NOTHING
                    """, tx["user_id"])
                    new_balance = await conn.fetchval("""
                        UPDATE user_balances SET balance=balance+$2, updated_at=NOW()
                        WHERE user_id=$1 RETURNING balance
                    """, tx["user_id"], int(tx["credited_amount"] or tx["amount"]))
            else:
                tx = await conn.fetchrow("""
                    UPDATE balance_transactions SET status='rejected'
                    WHERE id=$1 AND transaction_type='deposit' AND status='pending'
                    RETURNING user_id, amount, bonus_amount, credited_amount
                """, transaction_id)
                new_balance = None
            if not tx:
                return web.json_response({"ok": False, "error": "already_processed_or_not_found"}, status=409)
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1,$2,$3)",
                admin_id, "topup_" + action, f"transaction_id={transaction_id}; user_id={tx['user_id']}; amount={tx['amount']}; bonus={tx['bonus_amount'] or 0}; credited={int(tx['credited_amount'] or tx['amount'])}"
            )
    try:
        if action == "approve":
            await bot.send_message(tx["user_id"], f"✅ Заявка №{transaction_id} одобрена. Перевод: {tx['amount']} ₽, бонус: {tx['bonus_amount'] or 0} ₽. Зачислено {int(tx['credited_amount'] or tx['amount'])} ₽. Новый баланс: {new_balance} ₽.")
        else:
            await bot.send_message(tx["user_id"], f"❌ Заявка №{transaction_id} на {tx['amount']} ₽ отклонена.")
    except Exception:
        logging.exception("Could not notify user about top-up moderation")
    return web.json_response({"ok": True, "action": action, "transaction_id": transaction_id})


async def miniapp_faq_api(request):
    user_id = validate_telegram_init_data(request.query.get("initData", ""))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, category, question, answer
            FROM faq_items
            WHERE is_active=TRUE
            ORDER BY sort_order ASC, id ASC
        """)
    return web.json_response({"ok": True, "items": [
        {"id": int(row["id"]), "category": row["category"],
         "question": row["question"], "answer": row["answer"]}
        for row in rows
    ]})


async def miniapp_refund_request_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    user_id = validate_telegram_init_data(data.get("initData"))
    if user_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    try:
        order_id = int(data.get("order_id", 0))
    except (TypeError, ValueError):
        order_id = 0
    reason = str(data.get("reason", "")).strip()
    details = str(data.get("details", "")).strip()
    allowed_reasons = ("Не получил товар", "Техническая проблема", "Оплатил по ошибке", "Другое")
    if order_id <= 0 or reason not in allowed_reasons or len(details) > 1500:
        return web.json_response({"ok": False, "error": "invalid_request"}, status=400)
    async with pool.acquire() as conn:
        async with conn.transaction():
            order = await conn.fetchrow("""
                SELECT id, user_id, product_key, product_name, total_amount, payment_method, paid_at
                FROM store_orders WHERE id=$1 AND user_id=$2 FOR UPDATE
            """, order_id, user_id)
            if not order or not order["paid_at"] or order["payment_method"] not in ("balance", "bank") or order["product_key"] == "vip_7d":
                return web.json_response({"ok": False, "error": "order_not_eligible"}, status=409)
            existing = await conn.fetchrow("""
                SELECT id, status FROM refund_requests
                WHERE order_id=$1 AND status IN ('pending','approved','refunded')
                ORDER BY id DESC LIMIT 1
            """, order_id)
            if existing:
                return web.json_response({"ok": False, "error": "refund_already_exists",
                                          "request_id": int(existing["id"]),
                                          "status": existing["status"]}, status=409)
            request_id = await conn.fetchval("""
                INSERT INTO refund_requests(order_id,user_id,reason,details)
                VALUES($1,$2,$3,$4) RETURNING id
            """, order_id, user_id, reason, details)
    await notify_admins(
        f"↩️ Новая заявка на возврат №{request_id}\n"
        f"Заказ №{order_id} · пользователь {user_id} · {int(order['total_amount'] or 0)} ₽\n"
        f"Причина: {reason}\n{details[:700]}\n"
        "Откройте Центр управления → Возвраты."
    )
    return web.json_response({"ok": True, "request_id": int(request_id)})


async def miniapp_admin_refunds_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    status_filter = request.query.get("status", "pending")
    if status_filter not in ("pending", "approved", "rejected", "refunded", "all"):
        status_filter = "pending"
    async with pool.acquire() as conn:
        if status_filter == "all":
            rows = await conn.fetch("""
                SELECT rr.id,rr.order_id,rr.user_id,rr.reason,rr.details,rr.status,
                       rr.admin_comment,rr.created_at,rr.updated_at,rr.refunded_at,
                       o.product_name,o.total_amount,o.payment_method,o.paid_at,
                       u.username,u.first_name,u.last_name
                FROM refund_requests rr JOIN store_orders o ON o.id=rr.order_id
                LEFT JOIN telegram_users u ON u.user_id=rr.user_id
                ORDER BY rr.id DESC LIMIT 100
            """)
        else:
            rows = await conn.fetch("""
                SELECT rr.id,rr.order_id,rr.user_id,rr.reason,rr.details,rr.status,
                       rr.admin_comment,rr.created_at,rr.updated_at,rr.refunded_at,
                       o.product_name,o.total_amount,o.payment_method,o.paid_at,
                       u.username,u.first_name,u.last_name
                FROM refund_requests rr JOIN store_orders o ON o.id=rr.order_id
                LEFT JOIN telegram_users u ON u.user_id=rr.user_id
                WHERE rr.status=$1 ORDER BY rr.id DESC LIMIT 100
            """, status_filter)
    return web.json_response({"ok": True, "requests": [{
        "id": int(x["id"]), "order_id": int(x["order_id"]),
        "user_id": int(x["user_id"]), "reason": x["reason"],
        "details": x["details"] or "", "status": x["status"],
        "admin_comment": x["admin_comment"] or "",
        "created_at": x["created_at"].isoformat() if x["created_at"] else None,
        "refunded_at": x["refunded_at"].isoformat() if x["refunded_at"] else None,
        "product": x["product_name"], "amount": int(x["total_amount"] or 0),
        "payment_method": x["payment_method"],
        "username": x["username"] or "",
        "name": " ".join(y for y in (x["first_name"],x["last_name"]) if y) or ""
    } for x in rows]})


async def miniapp_admin_refund_action_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    try:
        request_id = int(data.get("request_id", 0))
    except (TypeError, ValueError):
        request_id = 0
    action = data.get("action")
    comment = str(data.get("comment", "")).strip()
    if request_id <= 0 or action not in ("approve", "reject", "mark_refunded") or len(comment) > 500:
        return web.json_response({"ok": False, "error": "invalid_request"}, status=400)
    async with pool.acquire() as conn:
        async with conn.transaction():
            rr = await conn.fetchrow("""
                SELECT rr.id,rr.order_id,rr.user_id,rr.status,o.total_amount,o.payment_method,
                       o.points_redeemed
                FROM refund_requests rr JOIN store_orders o ON o.id=rr.order_id
                WHERE rr.id=$1 FOR UPDATE OF rr
            """, request_id)
            if not rr:
                return web.json_response({"ok": False, "error": "refund_not_found"}, status=404)
            if action == "reject":
                if rr["status"] != "pending":
                    return web.json_response({"ok": False, "error": "already_processed"}, status=409)
                await conn.execute("""
                    UPDATE refund_requests SET status='rejected',admin_id=$2,
                        admin_comment=$3,updated_at=NOW() WHERE id=$1
                """, request_id, admin_id, comment)
                await conn.execute("""
                    INSERT INTO admin_audit_log(admin_id,action,details)
                    VALUES($1,'refund_rejected',$2)
                """, admin_id, f"refund_id={request_id}; order_id={rr['order_id']}; user_id={rr['user_id']}")
            elif action == "approve":
                if rr["status"] != "pending":
                    return web.json_response({"ok": False, "error": "already_processed"}, status=409)
                if rr["payment_method"] == "balance":
                    amount = int(rr["total_amount"] or 0)
                    if amount <= 0:
                        return web.json_response({"ok": False, "error": "invalid_refund_amount"}, status=409)
                    await conn.execute("""
                        INSERT INTO user_balances(user_id,balance) VALUES($1,0)
                        ON CONFLICT(user_id) DO NOTHING
                    """, rr["user_id"])
                    new_balance = await conn.fetchval("""
                        UPDATE user_balances SET balance=balance+$2,updated_at=NOW()
                        WHERE user_id=$1 RETURNING balance
                    """, rr["user_id"], amount)
                    await conn.execute("""
                        INSERT INTO balance_transactions
                            (user_id,amount,transaction_type,status,description,completed_at)
                        VALUES($1,$2,'refund','completed',$3,NOW())
                    """, rr["user_id"], amount, f"Возврат по заказу №{rr['order_id']}")
                    points_back = int(rr["points_redeemed"] or 0)
                    if points_back:
                        await conn.execute("""
                            INSERT INTO loyalty_accounts(user_id,points,lifetime_earned)
                            VALUES($1,$2,0)
                            ON CONFLICT(user_id) DO UPDATE
                            SET points=loyalty_accounts.points+EXCLUDED.points,
                                updated_at=NOW()
                        """, rr["user_id"], points_back)
                        await conn.execute("""
                            INSERT INTO loyalty_transactions(user_id,points,transaction_type,description)
                            VALUES($1,$2,'admin',$3)
                        """, rr["user_id"], points_back, f"Возврат баллов за заказ №{rr['order_id']}")
                    await conn.execute("""
                        UPDATE refund_requests SET status='refunded',admin_id=$2,
                            admin_comment=$3,updated_at=NOW(),refunded_at=NOW()
                        WHERE id=$1
                    """, request_id, admin_id, comment)
                    await conn.execute("""
                        INSERT INTO admin_audit_log(admin_id,action,details)
                        VALUES($1,'refund_balance', $2)
                    """, admin_id, f"refund_id={request_id}; order_id={rr['order_id']}; user_id={rr['user_id']}; amount={amount}")
                    result_status = "refunded"
                else:
                    await conn.execute("""
                        UPDATE refund_requests SET status='approved',admin_id=$2,
                            admin_comment=$3,updated_at=NOW() WHERE id=$1
                    """, request_id, admin_id, comment)
                    await conn.execute("""
                        INSERT INTO admin_audit_log(admin_id,action,details)
                        VALUES($1,'refund_approved_bank',$2)
                    """, admin_id, f"refund_id={request_id}; order_id={rr['order_id']}; user_id={rr['user_id']}")
                    result_status = "approved"
            else:
                if rr["status"] != "approved" or rr["payment_method"] != "bank":
                    return web.json_response({"ok": False, "error": "refund_not_ready_for_completion"}, status=409)
                points_back = int(rr["points_redeemed"] or 0)
                if points_back:
                    await conn.execute("""
                        INSERT INTO loyalty_accounts(user_id,points,lifetime_earned)
                        VALUES($1,$2,0)
                        ON CONFLICT(user_id) DO UPDATE
                        SET points=loyalty_accounts.points+EXCLUDED.points,
                            updated_at=NOW()
                    """, rr["user_id"], points_back)
                    await conn.execute("""
                        INSERT INTO loyalty_transactions(user_id,points,transaction_type,description)
                        VALUES($1,$2,'admin',$3)
                    """, rr["user_id"], points_back, f"Возврат баллов за заказ №{rr['order_id']}")
                await conn.execute("""
                    UPDATE refund_requests SET status='refunded',admin_id=$2,
                        admin_comment=CASE WHEN $3='' THEN admin_comment ELSE $3 END,
                        updated_at=NOW(),refunded_at=NOW() WHERE id=$1
                """, request_id, admin_id, comment)
                await conn.execute("""
                    INSERT INTO admin_audit_log(admin_id,action,details)
                    VALUES($1,'refund_bank_completed',$2)
                """, admin_id, f"refund_id={request_id}; order_id={rr['order_id']}; user_id={rr['user_id']}; amount={int(rr['total_amount'] or 0)}")
                result_status = "refunded"
    try:
        if action == "reject":
            await bot.send_message(rr["user_id"], f"❌ Заявка на возврат №{request_id} по заказу №{rr['order_id']} отклонена." + (f"\nКомментарий: {comment}" if comment else ""))
        elif action == "approve" and rr["payment_method"] == "bank":
            await bot.send_message(rr["user_id"], f"✅ Заявка на возврат №{request_id} одобрена. Возврат банковским переводом будет обработан администратором отдельно.")
        elif action in ("approve", "mark_refunded") and rr["payment_method"] == "balance":
            balance_now = await pool.fetchval("SELECT balance FROM user_balances WHERE user_id=$1", rr["user_id"])
            await bot.send_message(rr["user_id"], f"💰 Возврат по заказу №{rr['order_id']} выполнен. Сумма: {int(rr['total_amount'] or 0)} ₽. Баланс: {int(balance_now or 0)} ₽.")
        elif action == "mark_refunded":
            await bot.send_message(rr["user_id"], f"💰 Возврат по заказу №{rr['order_id']} отмечен как выполненный.")
    except Exception:
        logging.exception("Could not notify user about refund request %s", request_id)
    return web.json_response({"ok": True, "status": result_status if action != "reject" else "rejected"})


async def miniapp_admin_audit_log_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    try:
        limit = min(200, max(1, int(request.query.get("limit", "100"))))
    except (TypeError, ValueError):
        limit = 100
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, admin_id, action, details, created_at
                FROM admin_audit_log
                ORDER BY id DESC
                LIMIT $1
            """, limit)
        return web.json_response({"ok": True, "items": [
            {"id": int(row["id"]), "admin_id": int(row["admin_id"]),
             "action": row["action"], "details": row["details"] or "",
             "created_at": row["created_at"].isoformat() if row["created_at"] else None}
            for row in rows
        ]})
    except Exception:
        logging.exception("Admin audit log loading failed")
        return web.json_response({"ok": False, "error": "audit_log_load_failed"}, status=500)


async def miniapp_admin_promos_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT code, discount_percent, max_uses, uses_count, expires_at, is_active
            FROM promo_codes ORDER BY created_at DESC LIMIT 100
        """)
    return web.json_response({"ok": True, "items": [
        {"code": row["code"], "discount_percent": int(row["discount_percent"]),
         "max_uses": int(row["max_uses"]), "uses_count": int(row["uses_count"]),
         "expires_at": row["expires_at"].isoformat() if row["expires_at"] else None,
         "is_active": bool(row["is_active"])}
        for row in rows
    ]})


async def miniapp_admin_promos_manage_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)

    action = str(data.get("action", ""))
    code = str(data.get("code", "")).strip().upper()
    if not code or not code.isascii() or not code.replace("_", "").replace("-", "").isalnum() or not 3 <= len(code) <= 32:
        return web.json_response({"ok": False, "error": "invalid_code"}, status=400)

    async with pool.acquire() as conn:
        if action in ("create", "update"):
            try:
                percent = int(data.get("discount_percent"))
                max_uses = int(data.get("max_uses"))
                days = int(data.get("days", 0))
            except (TypeError, ValueError):
                return web.json_response({"ok": False, "error": "invalid_promo_values"}, status=400)
            if not 1 <= percent <= 90 or not 1 <= max_uses <= 100000 or not 0 <= days <= 3650:
                return web.json_response({"ok": False, "error": "promo_values_out_of_range"}, status=400)
            if action == "create":
                created = await conn.fetchval("""
                    INSERT INTO promo_codes(code, discount_percent, max_uses, expires_at)
                    VALUES($1, $2, $3,
                        CASE WHEN $4=0 THEN NULL ELSE NOW()+($4 * INTERVAL '1 day') END)
                    ON CONFLICT(code) DO NOTHING RETURNING code
                """, code, percent, max_uses, days)
                if not created:
                    return web.json_response({"ok": False, "error": "promo_exists"}, status=409)
                audit_action = "promo_create"
                details = f"code={code}; discount={percent}; max_uses={max_uses}; days={days}"
            else:
                updated = await conn.fetchval("""
                    UPDATE promo_codes SET discount_percent=$2, max_uses=$3,
                        expires_at=CASE WHEN $4=0 THEN NULL ELSE NOW()+($4 * INTERVAL '1 day') END
                    WHERE code=$1 RETURNING code
                """, code, percent, max_uses, days)
                if not updated:
                    return web.json_response({"ok": False, "error": "promo_not_found"}, status=404)
                audit_action = "promo_update"
                details = f"code={code}; discount={percent}; max_uses={max_uses}; days={days}"
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1,$2,$3)",
                int(admin_id), audit_action, details
            )
            return web.json_response({"ok": True, "code": code})

        if action == "delete":
            async with conn.transaction():
                exists = await conn.fetchrow(
                    "SELECT code, uses_count FROM promo_codes WHERE code=$1 FOR UPDATE",
                    code
                )
                if not exists:
                    return web.json_response({"ok": False, "error": "promo_not_found"}, status=404)
                # Keep redemption history and order promo_code snapshots after deleting the live code.
                await conn.execute(
                    "ALTER TABLE promo_redemptions DROP CONSTRAINT IF EXISTS promo_redemptions_promo_code_fkey"
                )
                await conn.execute(
                    "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1,'promo_delete',$2)",
                    int(admin_id), f"code={code}; historical_uses={int(exists['uses_count'] or 0)}"
                )
                await conn.execute("DELETE FROM promo_codes WHERE code=$1", code)
            return web.json_response({"ok": True, "code": code, "deleted": True})

        if action == "toggle":
            active = await conn.fetchval("""
                UPDATE promo_codes SET is_active=NOT is_active
                WHERE code=$1 RETURNING is_active
            """, code)
            if active is None:
                return web.json_response({"ok": False, "error": "promo_not_found"}, status=404)
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1,'promo_toggle',$2)",
                int(admin_id), f"code={code}; active={bool(active)}"
            )
            return web.json_response({"ok": True, "code": code, "is_active": bool(active)})

    return web.json_response({"ok": False, "error": "invalid_action"}, status=400)




async def miniapp_admin_faq_api(request):
    admin_id = validate_telegram_init_data(request.query.get("initData", ""))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, category, question, answer, is_active, sort_order
            FROM faq_items
            ORDER BY sort_order ASC, id ASC
        """)
    return web.json_response({"ok": True, "items": [
        {"id": int(row["id"]), "category": row["category"],
         "question": row["question"], "answer": row["answer"],
         "is_active": bool(row["is_active"]), "sort_order": int(row["sort_order"])}
        for row in rows
    ]})


async def miniapp_admin_faq_manage_api(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "invalid_json"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    admin_id = validate_telegram_init_data(data.get("initData"))
    if admin_id is None:
        return web.json_response({"ok": False, "error": "telegram_auth_failed"}, status=401)
    if admin_id not in ADMIN_IDS:
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)

    action = data.get("action")
    try:
        item_id = int(data.get("id", 0))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "error": "invalid_id"}, status=400)

    async with pool.acquire() as conn:
        if action in ("create", "update"):
            category = str(data.get("category", "")).strip()
            question = str(data.get("question", "")).strip()
            answer = str(data.get("answer", "")).strip()
            if not category or len(category) > 80:
                return web.json_response({"ok": False, "error": "category_required_max_80"}, status=400)
            if not question or len(question) > 240:
                return web.json_response({"ok": False, "error": "question_required_max_240"}, status=400)
            if not answer or len(answer) > 4000:
                return web.json_response({"ok": False, "error": "answer_required_max_4000"}, status=400)
            if action == "create":
                new_id = await conn.fetchval("""
                    INSERT INTO faq_items(category, question, answer, sort_order)
                    VALUES($1, $2, $3,
                        COALESCE((SELECT MAX(sort_order) + 1 FROM faq_items), 0))
                    RETURNING id
                """, category, question, answer)
                audit_details = f"Создан FAQ #{new_id}: {question[:120]}"
            else:
                if item_id <= 0:
                    return web.json_response({"ok": False, "error": "invalid_id"}, status=400)
                updated = await conn.fetchval("""
                    UPDATE faq_items
                    SET category=$1, question=$2, answer=$3, updated_at=NOW()
                    WHERE id=$4 RETURNING id
                """, category, question, answer, item_id)
                if not updated:
                    return web.json_response({"ok": False, "error": "faq_not_found"}, status=404)
                new_id = item_id
                audit_details = f"Изменён FAQ #{item_id}: {question[:120]}"
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1, $2, $3)",
                int(admin_id), "faq_" + action, audit_details
            )
            return web.json_response({"ok": True, "id": int(new_id)})

        if action == "toggle":
            if item_id <= 0:
                return web.json_response({"ok": False, "error": "invalid_id"}, status=400)
            active = await conn.fetchval("""
                UPDATE faq_items SET is_active=NOT is_active, updated_at=NOW()
                WHERE id=$1 RETURNING is_active
            """, item_id)
            if active is None:
                exists = await conn.fetchval("SELECT EXISTS(SELECT 1 FROM faq_items WHERE id=$1)", item_id)
                if not exists:
                    return web.json_response({"ok": False, "error": "faq_not_found"}, status=404)
                active = False
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1, 'faq_toggle', $2)",
                int(admin_id), f"FAQ #{item_id}: active={bool(active)}"
            )
            return web.json_response({"ok": True, "is_active": bool(active)})

        if action == "delete":
            if item_id <= 0:
                return web.json_response({"ok": False, "error": "invalid_id"}, status=400)
            deleted = await conn.fetchval("DELETE FROM faq_items WHERE id=$1 RETURNING id", item_id)
            if not deleted:
                return web.json_response({"ok": False, "error": "faq_not_found"}, status=404)
            await conn.execute(
                "INSERT INTO admin_audit_log(admin_id, action, details) VALUES($1, 'faq_delete', $2)",
                int(admin_id), f"Удалён FAQ #{item_id}"
            )
            return web.json_response({"ok": True, "deleted": int(deleted)})

    return web.json_response({"ok": False, "error": "invalid_action"}, status=400)


async def miniapp_admin_reviews_api(request):
    admin_id=validate_telegram_init_data(request.query.get("initData",""))
    if admin_id is None:return web.json_response({"ok":False,"error":"telegram_auth_failed"},status=401)
    if admin_id not in ADMIN_IDS:return web.json_response({"ok":False,"error":"forbidden"},status=403)
    async with pool.acquire() as conn:
        rows=await conn.fetch("""
            SELECT r.id,r.order_id,r.product_name,r.rating,r.comment,r.created_at,
                   r.user_id
            FROM reviews r
            WHERE r.is_published=FALSE
            ORDER BY r.created_at ASC
            LIMIT 50
        """)
    return web.json_response({"ok":True,"reviews":[
        {"id":int(r["id"]),"order_id":int(r["order_id"]),
         "product_name":r["product_name"],"rating":int(r["rating"]),
         "comment":r["comment"] or "","created_at":r["created_at"].isoformat() if r["created_at"] else None}
        for r in rows
    ]})


async def miniapp_admin_review_moderate_api(request):
    try:data=await request.json()
    except Exception:return web.json_response({"ok":False,"error":"invalid_json"},status=400)
    if not isinstance(data,dict):return web.json_response({"ok":False,"error":"invalid_payload"},status=400)
    admin_id=validate_telegram_init_data(data.get("initData"))
    if admin_id is None:return web.json_response({"ok":False,"error":"telegram_auth_failed"},status=401)
    if admin_id not in ADMIN_IDS:return web.json_response({"ok":False,"error":"forbidden"},status=403)
    try:review_id=int(data.get("review_id",0))
    except (TypeError,ValueError):return web.json_response({"ok":False,"error":"invalid_review"},status=400)
    action=data.get("action")
    if action not in ("approve","reject"):return web.json_response({"ok":False,"error":"invalid_action"},status=400)
    async with pool.acquire() as conn:
        async with conn.transaction():
            review=await conn.fetchrow("""
                SELECT id,user_id,order_id FROM reviews
                WHERE id=$1 AND is_published=FALSE FOR UPDATE
            """,review_id)
            if not review:return web.json_response({"ok":False,"error":"review_not_found"},status=404)
            if action=="approve":
                await conn.execute("UPDATE reviews SET is_published=TRUE WHERE id=$1",review_id)
                title="⭐ Отзыв опубликован"
                body=f"Твой отзыв на заказ №{review['order_id']} одобрен и теперь виден в магазине. Спасибо!"
                audit_action="review_approved"
            else:
                await conn.execute("DELETE FROM reviews WHERE id=$1",review_id)
                title="Отзыв не прошёл модерацию"
                body=f"Отзыв на заказ №{review['order_id']} не был опубликован. Ты можешь отправить новый отзыв."
                audit_action="review_rejected"
            await conn.execute("INSERT INTO user_notifications(user_id,title,body) VALUES($1,$2,$3)",review["user_id"],title,body)
            await conn.execute("INSERT INTO admin_audit_log(admin_id,action,details) VALUES($1,$2,$3)",admin_id,audit_action,f"review_id={review_id}; order_id={review['order_id']}")
    return web.json_response({"ok":True,"action":action,"review_id":review_id})

async def miniapp_review_submit_api(request):
    try:data=await request.json()
    except Exception:return web.json_response({"ok":False,"error":"invalid_json"},status=400)
    if not isinstance(data,dict):return web.json_response({"ok":False,"error":"invalid_payload"},status=400)
    user_id=validate_telegram_init_data(data.get("initData"))
    if user_id is None:return web.json_response({"ok":False,"error":"telegram_auth_failed"},status=401)
    try:order_id=int(data.get("order_id",0));rating=int(data.get("rating",0))
    except (TypeError,ValueError):return web.json_response({"ok":False,"error":"invalid_review"},status=400)
    comment=data.get("comment","")
    if not 1<=rating<=5 or not isinstance(comment,str) or len(comment.strip())>1000:return web.json_response({"ok":False,"error":"invalid_review"},status=400)
    async with pool.acquire() as conn:
        order=await conn.fetchrow("SELECT id,product_key,product_name,status FROM store_orders WHERE id=$1 AND user_id=$2",order_id,user_id)
        if not order or order["status"]!="done":return web.json_response({"ok":False,"error":"order_not_completed"},status=409)
        review_id=await conn.fetchval("INSERT INTO reviews(order_id,user_id,product_key,product_name,rating,comment) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(order_id) DO NOTHING RETURNING id",order_id,user_id,order["product_key"],order["product_name"],rating,comment.strip())
        if not review_id:return web.json_response({"ok":False,"error":"review_exists"},status=409)
        await award_achievement(conn,user_id,"first_review","Первый отзыв",25)
        await conn.execute("INSERT INTO user_notifications(user_id,title,body) VALUES($1,'⭐ Отзыв отправлен на модерацию',$2)",user_id,f"Спасибо за отзыв на заказ №{order_id}! После проверки он появится в магазине.")
    for admin_id in ADMIN_IDS:
        try:await bot.send_message(admin_id,f"⭐ Новый отзыв на модерации\nЗаказ №{order_id}\nОценка: {'⭐'*rating}\nКомментарий: {comment.strip() or 'Без комментария'}")
        except Exception:logging.exception("Could not notify admin about review")
    return web.json_response({"ok":True,"review_id":int(review_id)})


async def health(request):
    return web.Response(text="DIGITAL AI is running")


async def health_check(request):
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return web.json_response({"ok": True, "database": "connected", "service": "DIGITAL AI"})
    except Exception:
        logging.exception("Health check failed")
        return web.json_response({"ok": False, "database": "unavailable"}, status=503)


async def on_startup(app):
    global BOT_USERNAME, PERFORMANCE_MONITOR_TASK, PR_SCHEDULER_TASK
    startup_started = time.monotonic()
    logging.info("STARTUP: начало запуска приложения")

    stage_started = time.monotonic()
    await init_db()
    logging.info("STARTUP: init_db завершён за %.2f сек. (общее %.2f сек.)",
                 time.monotonic() - stage_started,
                 time.monotonic() - startup_started)

    PERFORMANCE_MONITOR_TASK = asyncio.create_task(monitor_event_loop())
    PR_SCHEDULER_TASK = asyncio.create_task(run_pr_scheduler())

    stage_started = time.monotonic()
    me = await bot.get_me()
    BOT_USERNAME = me.username or ""

    menu_button_started = time.monotonic()
    await bot.set_chat_menu_button(
        menu_button=MenuButtonWebApp(
            text="🎄 DIGITAL AI",
            web_app=WebAppInfo(url=f"{PUBLIC_URL}/app")
        )
    )
    logging.info("STARTUP: кнопка Mini App настроена за %.2f сек.",
                 time.monotonic() - menu_button_started)
    logging.info("STARTUP: bot.get_me завершён за %.2f сек. (общее %.2f сек.)",
                 time.monotonic() - stage_started,
                 time.monotonic() - startup_started)

    stage_started = time.monotonic()
    await bot.set_webhook(
        f"{PUBLIC_URL}/telegram/{WEBHOOK_SECRET}",
        secret_token=WEBHOOK_SECRET,
        allowed_updates=dp.resolve_used_update_types()
    )
    logging.info("STARTUP: bot.set_webhook завершён за %.2f сек. (общее %.2f сек.)",
                 time.monotonic() - stage_started,
                 time.monotonic() - startup_started)
    logging.info("STARTUP: приложение готово за %.2f сек.",
                 time.monotonic() - startup_started)


async def on_shutdown(app):
    global PERFORMANCE_MONITOR_TASK, PR_SCHEDULER_TASK
    if PR_SCHEDULER_TASK is not None:
        PR_SCHEDULER_TASK.cancel()
        try:
            await PR_SCHEDULER_TASK
        except asyncio.CancelledError:
            pass
        PR_SCHEDULER_TASK = None
    if PERFORMANCE_MONITOR_TASK is not None:
        PERFORMANCE_MONITOR_TASK.cancel()
        try:
            await PERFORMANCE_MONITOR_TASK
        except asyncio.CancelledError:
            pass
        PERFORMANCE_MONITOR_TASK = None
    if pool:
        await pool.close()

    await bot.session.close()


async def telegram_webhook(request):
    if request.headers.get(
        "X-Telegram-Bot-Api-Secret-Token"
    ) != WEBHOOK_SECRET:
        raise web.HTTPUnauthorized()

    data = await request.json()
    update = Update.model_validate(data, context={"bot": bot})

    start_time = time.monotonic()

    logging.info(
        "Получен update_id=%s, тип=%s",
        update.update_id,
        update.event_type
    )

    # aiogram Update не содержит event_from_user.
    # Получаем объект события по event_type и извлекаем отправителя безопасно.
    event_type = getattr(update, "event_type", None)
    event = getattr(update, event_type, None) if event_type else None
    event_user = (
        getattr(event, "from_user", None)
        or getattr(event, "user", None)
    )

    if event_user and event_user.id not in ADMIN_IDS:
        async with pool.acquire() as conn:
            blocked = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM blocked_users WHERE user_id=$1)",
                event_user.id
            )
        if blocked:
            return web.Response(text="OK")
    await dp.feed_update(bot, update)

    duration = time.monotonic() - start_time
    logging.info(
        "UPDATE %s обработан за %.2f сек.",
        update.update_id,
        duration
    )

    return web.Response(text="OK")


@web.middleware
async def customer_access_middleware(request, handler):
    if request.path.startswith("/miniapp/") and "/admin/" not in request.path:
        init_data = request.query.get("initData", "")
        if request.method == "POST" and not init_data:
            try:
                payload = await request.json()
                if isinstance(payload, dict):
                    init_data = payload.get("initData", "")
            except Exception:
                pass
        user_id = validate_telegram_init_data(init_data)
        if user_id and user_id not in ADMIN_IDS:
            async with pool.acquire() as conn:
                blocked = await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM blocked_users WHERE user_id=$1)", user_id
                )
            if blocked:
                return web.json_response({"ok": False, "error": "account_blocked"}, status=403)
    safe_path = "/telegram/[redacted]" if request.path.startswith("/telegram/") else request.path
    try:
        response = await handler(request)
        if response.status >= 500 and request.path not in ("/", "/health"):
            await record_system_event("http", "error", f"{request.method} {safe_path} returned HTTP {response.status}")
        return response
    except web.HTTPException:
        raise
    except Exception as exc:
        try:
            await record_system_event("http", "critical", f"{request.method} {safe_path}: {type(exc).__name__}: {str(exc)[:500]}")
        except Exception:
            logging.exception("Could not persist HTTP error event")
        raise


app = web.Application(client_max_size=12 * 1024 * 1024, middlewares=[customer_access_middleware])
app.router.add_get("/", health)
app.router.add_get("/health", health_check)
app.router.add_get("/miniapp/data", miniapp_data_api)
app.router.add_get("/miniapp/pass", miniapp_pass_api)
app.router.add_post("/miniapp/pass/reward/claim", miniapp_pass_reward_claim_api)
app.router.add_post("/miniapp/pass/premium/purchase", miniapp_pass_premium_purchase_api)
app.router.add_get("/miniapp/admin/analytics", miniapp_admin_analytics_api)
app.router.add_get("/miniapp/admin/pr", miniapp_admin_pr_api)
app.router.add_post("/miniapp/admin/pr/manage", miniapp_admin_pr_manage_api)
app.router.add_get("/miniapp/admin/pr/discover", miniapp_admin_pr_discover_api)
app.router.add_get("/miniapp/admin/pr/chats", miniapp_admin_pr_chats_api)
app.router.add_post("/miniapp/admin/pr/chats/manage", miniapp_admin_pr_chats_manage_api)
app.router.add_get("/pr/{code}", pr_campaign_redirect)
app.router.add_get("/miniapp/admin/system", miniapp_admin_system_api)
app.router.add_get("/miniapp/admin/audit-log", miniapp_admin_audit_log_api)
app.router.add_post("/miniapp/admin/system/clear-errors", miniapp_admin_clear_errors_api)
app.router.add_post("/miniapp/admin/settings", miniapp_admin_settings_api)
app.router.add_post("/miniapp/reviews", miniapp_review_submit_api)
app.router.add_get("/miniapp/admin/users", miniapp_admin_users_api)
app.router.add_get("/miniapp/admin/customers", miniapp_admin_customers_api)
app.router.add_post("/miniapp/admin/customers/manage", miniapp_admin_customer_manage_api)
app.router.add_post("/miniapp/admin/users/manage", miniapp_admin_users_manage_api)
app.router.add_get("/miniapp/admin/support/tickets", miniapp_admin_support_tickets_api)
app.router.add_post("/miniapp/admin/support/tickets/action", miniapp_admin_support_ticket_action_api)
app.router.add_get("/miniapp/admin/topups", miniapp_admin_topups_api)
app.router.add_post("/miniapp/admin/topups/action", miniapp_admin_topup_action_api)
app.router.add_post("/miniapp/refunds", miniapp_refund_request_api)
app.router.add_get("/miniapp/admin/refunds", miniapp_admin_refunds_api)
app.router.add_post("/miniapp/admin/refunds/action", miniapp_admin_refund_action_api)
app.router.add_get("/miniapp/faq", miniapp_faq_api)
app.router.add_get("/miniapp/admin/promos", miniapp_admin_promos_api)
app.router.add_post("/miniapp/admin/promos/manage", miniapp_admin_promos_manage_api)
app.router.add_get("/miniapp/admin/faq", miniapp_admin_faq_api)
app.router.add_post("/miniapp/admin/faq/manage", miniapp_admin_faq_manage_api)
app.router.add_get("/miniapp/admin/reviews", miniapp_admin_reviews_api)
app.router.add_post("/miniapp/admin/reviews/moderate", miniapp_admin_review_moderate_api)
app.router.add_post("/miniapp/notifications/read", miniapp_notifications_read_api)
app.router.add_post("/miniapp/admin/offers", miniapp_admin_offer_create_api)
app.router.add_post("/miniapp/admin/offers/toggle", miniapp_admin_offer_toggle_api)
app.router.add_post("/miniapp/promo", miniapp_promo_api)
app.router.add_post("/miniapp/order", miniapp_order_api)
app.router.add_post("/miniapp/order/cancel", miniapp_order_cancel_api)
app.router.add_post("/miniapp/digital-product/order", miniapp_digital_product_order_api)
app.router.add_post("/miniapp/vip/order", miniapp_vip_order_api)
app.router.add_post("/miniapp/receipt", miniapp_receipt_api)
app.router.add_post("/miniapp/support", miniapp_support_api)
app.router.add_get("/miniapp/support/chat", miniapp_support_chat_api)
app.router.add_post("/miniapp/tokens/import", miniapp_tokens_import_api)
app.router.add_post("/miniapp/balance/topup", miniapp_balance_topup_api)
app.router.add_post("/miniapp/balance/topup/cancel", miniapp_balance_topup_cancel_api)
app.router.add_get("/miniapp/balance/topup/status", miniapp_balance_topup_status_api)
app.router.add_post("/miniapp/balance/topup/receipt", miniapp_balance_topup_receipt_api)
app.router.add_post("/miniapp/admin/balance-credit", miniapp_admin_balance_credit_api)
app.router.add_post("/miniapp/admin/broadcast", miniapp_admin_broadcast_api)
app.router.add_get("/miniapp/admin/broadcast/status", miniapp_admin_broadcast_status_api)
app.router.add_post("/miniapp/cases/open", miniapp_cases_open_api)
app.router.add_post("/miniapp/club/redeem", miniapp_club_redeem_api)
app.router.add_get(
    "/app",
    lambda request: web.FileResponse(os.path.join(os.path.dirname(__file__), "miniapp", "index.html"))
)
app.router.add_post(
    f"/telegram/{WEBHOOK_SECRET}",
    telegram_webhook
)

app.on_startup.append(on_startup)
app.on_shutdown.append(on_shutdown)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=PORT)