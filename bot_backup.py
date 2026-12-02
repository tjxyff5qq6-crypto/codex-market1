import os
import logging
from decimal import Decimal
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart, Command
from aiogram.types import (
    Message, CallbackQuery, LabeledPrice, PreCheckoutQuery,
    InlineKeyboardMarkup, InlineKeyboardButton, Update
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from anthropic import AsyncAnthropic
import asyncpg

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("claude-store")

BOT_TOKEN = os.environ["BOT_TOKEN"]
ANTHROPIC_API_KEY = os.environ["ANTHROPIC_API_KEY"]
DATABASE_URL = os.environ["DATABASE_URL"]
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
PUBLIC_URL = os.environ["PUBLIC_URL"].rstrip("/")
PORT = int(os.getenv("PORT", "10000"))

# Telegram requires Stars (XTR) for digital services sold inside Telegram.
# RUB amounts below are display estimates only. The actual invoice uses Stars.
PACKAGES = {
    "starter": {"title": "Старт", "rub": 99, "stars": 75, "credits": 100},
    "plus": {"title": "Плюс", "rub": 299, "stars": 225, "credits": 350},
    "max": {"title": "Максимум", "rub": 699, "stars": 525, "credits": 900},
}
CREDITS_PER_REQUEST = 1
MODEL = os.getenv("CLAUDE_MODEL", "claude-haiku-4-5-20251001")

bot = Bot(BOT_TOKEN)
dp = Dispatcher()
claude = AsyncAnthropic(api_key=ANTHROPIC_API_KEY)
pool = None

def main_menu():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🛍 Купить кредиты", callback_data="shop")],
        [InlineKeyboardButton(text="💬 Написать Claude", callback_data="chat")],
        [InlineKeyboardButton(text="👤 Мой баланс", callback_data="balance")],
        [InlineKeyboardButton(text="ℹ️ Помощь", callback_data="help")],
    ])

def shop_menu():
    rows = []
    for key, p in PACKAGES.items():
        rows.append([InlineKeyboardButton(
            text=f'{p["title"]} — около {p["rub"]} ₽ ({p["credits"]} кредитов)',
            callback_data=f"buy:{key}"
        )])
    rows.append([InlineKeyboardButton(text="⬅️ В меню", callback_data="home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

async def init_db():
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    async with pool.acquire() as conn:
        await conn.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id BIGINT PRIMARY KEY,
            credits INTEGER NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS payments (
            charge_id TEXT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            package TEXT NOT NULL,
            stars INTEGER NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS chats (
            user_id BIGINT NOT NULL,
            role TEXT NOT NULL,
            content TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        """)
        await conn.execute("CREATE INDEX IF NOT EXISTS chats_user_idx ON chats(user_id, created_at DESC)")

async def ensure_user(user_id):
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO users(user_id) VALUES($1) ON CONFLICT DO NOTHING", user_id)

async def get_credits(user_id):
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT credits FROM users WHERE user_id=$1", user_id)
        return row["credits"] if row else 0

@dp.message(CommandStart())
async def start(message: Message):
    await ensure_user(message.from_user.id)
    await message.answer(
        "👋 Добро пожаловать в Claude Store!\n\n"
        "Покупай кредиты и используй AI-ассистента прямо здесь.\n"
        "Цены в рублях показаны ориентировочно; оплата внутри Telegram — Stars.",
        reply_markup=main_menu()
    )

@dp.message(Command("admin"))
async def admin(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        return await message.answer("Нет доступа.")
    async with pool.acquire() as conn:
        users = await conn.fetchval("SELECT COUNT(*) FROM users")
        sold = await conn.fetchval("SELECT COUNT(*) FROM payments")
        credits = await conn.fetchval("SELECT COALESCE(SUM(credits),0) FROM users")
    await message.answer(f"Админ-статистика\nПользователей: {users}\nПлатежей: {sold}\nКредитов на балансах: {credits}")

@dp.callback_query(F.data == "home")
async def home(c: CallbackQuery):
    await c.message.edit_text("Главное меню Claude Store", reply_markup=main_menu())
    await c.answer()

@dp.callback_query(F.data == "shop")
async def shop(c: CallbackQuery):
    await c.message.edit_text(
        "Выбери пакет. Списание Stars происходит через Telegram.",
        reply_markup=shop_menu()
    )
    await c.answer()

@dp.callback_query(F.data == "balance")
async def balance(c: CallbackQuery):
    await ensure_user(c.from_user.id)
    credits = await get_credits(c.from_user.id)
    await c.message.answer(f"Твой баланс: {credits} кредитов.")
    await c.answer()

@dp.callback_query(F.data == "chat")
async def chat(c: CallbackQuery):
    await c.message.answer("Напиши сообщение, и я передам его Claude. Один запрос стоит 1 кредит.")
    await c.answer()

@dp.callback_query(F.data == "help")
async def help_cb(c: CallbackQuery):
    await c.message.answer("Команды:\n/start — меню\n/balance — баланс\n/admin — статистика для администратора")
    await c.answer()

@dp.message(Command("balance"))
async def balance_cmd(message: Message):
    await ensure_user(message.from_user.id)
    await message.answer(f"Баланс: {await get_credits(message.from_user.id)} кредитов.")

@dp.callback_query(F.data.startswith("buy:"))
async def buy(c: CallbackQuery):
    key = c.data.split(":", 1)[1]
    p = PACKAGES.get(key)
    if not p:
        await c.answer("Пакет не найден", show_alert=True)
        return
    await bot.send_invoice(
        chat_id=c.from_user.id,
        title=f'Claude Store — {p["title"]}',
        description=f'{p["credits"]} кредитов для AI-запросов. Ориентир цены: {p["rub"]} RUB.',
        payload=f'credits:{key}:{c.from_user.id}',
        currency="XTR",
        prices=[LabeledPrice(label=f'{p["credits"]} кредитов', amount=p["stars"])],
        provider_token=""
    )
    await c.answer()

@dp.pre_checkout_query()
async def pre_checkout(query: PreCheckoutQuery):
    try:
        payload = query.invoice_payload.split(":")
        valid = len(payload) == 3 and payload[0] == "credits" and int(payload[2]) == query.from_user.id and payload[1] in PACKAGES
    except Exception:
        valid = False
    await query.answer(ok=valid, error_message=None if valid else "Не удалось проверить заказ. Попробуй снова.")

@dp.message(F.successful_payment)
async def successful_payment(message: Message):
    payment = message.successful_payment
    try:
        _, key, uid = payment.invoice_payload.split(":")
        uid = int(uid)
        p = PACKAGES[key]
        if uid != message.from_user.id or payment.currency != "XTR" or payment.total_amount != p["stars"]:
            raise ValueError("Payment payload mismatch")
        async with pool.acquire() as conn:
            async with conn.transaction():
                inserted = await conn.fetchval("""
                    INSERT INTO payments(charge_id,user_id,package,stars)
                    VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING charge_id
                """, payment.telegram_payment_charge_id, uid, key, payment.total_amount)
                if inserted:
                    await conn.execute("UPDATE users SET credits=credits+$1 WHERE user_id=$2", p["credits"], uid)
        await message.answer(f'✅ Оплата получена! Начислено {p["credits"]} кредитов.')
    except Exception:
        log.exception("Could not process successful payment")
        await message.answer("Платёж получен, но возникла ошибка начисления. Напиши администратору.")

@dp.message(F.text)
async def ask_claude(message: Message):
    text = (message.text or "").strip()
    if not text or text.startswith("/"):
        return
    await ensure_user(message.from_user.id)
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("SELECT credits FROM users WHERE user_id=$1 FOR UPDATE", message.from_user.id)
            if not row or row["credits"] < CREDITS_PER_REQUEST:
                await message.answer("Недостаточно кредитов. Открой магазин: /start")
                return
            await conn.execute("UPDATE users SET credits=credits-$1 WHERE user_id=$2", CREDITS_PER_REQUEST, message.from_user.id)
            history = await conn.fetch("""
                SELECT role, content FROM chats WHERE user_id=$1
                ORDER BY created_at DESC LIMIT 10
            """, message.from_user.id)
    history = list(reversed(history))
    messages = [{"role": r["role"], "content": r["content"]} for r in history]
    messages.append({"role": "user", "content": text})
    try:
        response = await claude.messages.create(
            model=MODEL,
            max_tokens=700,
            messages=messages
        )
        answer = "".join(block.text for block in response.content if getattr(block, "type", "") == "text")
        if not answer:
            answer = "Не удалось получить текстовый ответ."
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO chats(user_id,role,content) VALUES($1,'user',$2),($1,'assistant',$3)",
                message.from_user.id, text, answer
            )
        await message.answer(answer[:4000])
    except Exception:
        log.exception("Claude API error")
        async with pool.acquire() as conn:
            await conn.execute("UPDATE users SET credits=credits+$1 WHERE user_id=$2", CREDITS_PER_REQUEST, message.from_user.id)
        await message.answer("Claude временно недоступен. Кредит возвращён.")

async def health(request):
    return web.Response(text="Claude Store is running")

async def on_startup(app):
    await init_db()
    await bot.set_webhook(
        f"{PUBLIC_URL}/telegram/{WEBHOOK_SECRET}",
        secret_token=WEBHOOK_SECRET,
        allowed_updates=dp.resolve_used_update_types()
    )

async def on_shutdown(app):
    if pool:
        await pool.close()
    await bot.session.close()

async def telegram_webhook(request):
    if request.headers.get("X-Telegram-Bot-Api-Secret-Token") != WEBHOOK_SECRET:
        raise web.HTTPUnauthorized()
    data = await request.json()
    update = Update.model_validate(data, context={"bot": bot})
    await dp.feed_update(bot, update)
    return web.Response(text="OK")

app = web.Application()
app.router.add_get("/", health)
app.router.add_post(f"/telegram/{WEBHOOK_SECRET}", telegram_webhook)
app.on_startup.append(on_startup)
app.on_shutdown.append(on_shutdown)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=PORT)
