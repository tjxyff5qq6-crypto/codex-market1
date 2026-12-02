
import os
import logging
import asyncpg

from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart, Command
from aiogram.types import (
    Message,
    CallbackQuery,
    Update,
    InlineKeyboardMarkup,
    InlineKeyboardButton
)
from aiogram.webhook.aiohttp_server import (
    SimpleRequestHandler,
    setup_application
)

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.environ["BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
ADMIN_IDS = {
    int(x) for x in os.getenv("ADMIN_IDS", "").split(",")
    if x.strip()
}
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
PUBLIC_URL = os.environ["PUBLIC_URL"].rstrip("/")
PORT = int(os.getenv("PORT", "10000"))

bot = Bot(BOT_TOKEN)
dp = Dispatcher()
pool = None

PRODUCTS = {
    "chatgpt": {
        "name": "ChatGPT Plus",
        "description": "Официальные варианты подписки и доступа."
    },
    "claude": {
        "name": "Claude Code",
        "description": "Информация об официальных способах доступа."
    },
    "telegram": {
        "name": "Telegram Premium",
        "description": "Официальные варианты подписки или подарка."
    }
}


def main_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="🛍 Каталог товаров",
            callback_data="catalog"
        )],
        [InlineKeyboardButton(
            text="📦 Мои заказы",
            callback_data="orders"
        )],
        [InlineKeyboardButton(
            text="ℹ️ Помощь",
            callback_data="help"
        )]
    ])


def catalog_keyboard():
    buttons = []

    for key, product in PRODUCTS.items():
        buttons.append([
            InlineKeyboardButton(
                text=product["name"],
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


async def init_db():
    global pool

    pool = await asyncpg.create_pool(DATABASE_URL)

    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS store_orders (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                product_key TEXT NOT NULL,
                product_name TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at TIMESTAMPTZ DEFAULT NOW()
            )
        """)


@dp.message(CommandStart())
async def start(message: Message):
    await message.answer(
        "👋 Добро пожаловать в Digital Store AI!\n\n"
        "Здесь можно посмотреть каталог и оформить "
        "тестовый заказ.\n\n"
        "Платежи пока отключены.",
        reply_markup=main_keyboard()
    )


@dp.message(Command("admin"))
async def admin(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        await message.answer("Нет доступа.")
        return

    async with pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT COUNT(*) FROM store_orders"
        )

    await message.answer(
        f"⚙️ Панель администратора\n\n"
        f"Всего заказов: {count}"
    )


@dp.callback_query(F.data == "home")
async def home(callback: CallbackQuery):
    await callback.message.edit_text(
        "🏠 Главное меню Digital Store AI",
        reply_markup=main_keyboard()
    )
    await callback.answer()


@dp.callback_query(F.data == "catalog")
async def catalog(callback: CallbackQuery):
    await callback.message.edit_text(
        "🛍 Каталог Digital Store AI\n\n"
        "Выбери интересующий товар:",
        reply_markup=catalog_keyboard()
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("product:"))
async def product(callback: CallbackQuery):
    key = callback.data.split(":", 1)[1]

    if key not in PRODUCTS:
        await callback.answer("Товар не найден.")
        return

    item = PRODUCTS[key]

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="📝 Оформить тестовый заказ",
            callback_data=f"order:{key}"
        )],
        [InlineKeyboardButton(
            text="⬅️ К каталогу",
            callback_data="catalog"
        )]
    ])

    await callback.message.edit_text(
        f"📦 {item['name']}\n\n"
        f"{item['description']}\n\n"
        "Стоимость и оплата пока не настроены. "
        "Можно оформить только тестовый заказ.",
        reply_markup=keyboard
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("order:"))
async def create_order(callback: CallbackQuery):
    key = callback.data.split(":", 1)[1]

    if key not in PRODUCTS:
        await callback.answer("Товар не найден.")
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

    await callback.message.edit_text(
        f"✅ Тестовый заказ №{order_id} создан!\n\n"
        f"Товар: {item['name']}\n"
        "Статус: ожидает проверки администратора.\n"
        "Оплата не производилась."
    )

    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(
                admin_id,
                f"📦 Новый тестовый заказ №{order_id}\n"
                f"Товар: {item['name']}\n"
                f"Пользователь: {callback.from_user.id}"
            )
        except Exception:
            logging.exception("Не удалось уведомить администратора")

    await callback.answer("Тестовый заказ создан!")


@dp.callback_query(F.data == "orders")
async def orders(callback: CallbackQuery):
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, product_name, status
            FROM store_orders
            WHERE user_id = $1
            ORDER BY id DESC
            LIMIT 10
        """, callback.from_user.id)

    if not rows:
        result = "У тебя пока нет заказов."
    else:
        result = "📦 Твои последние заказы:\n\n"
        for row in rows:
            result += (
                f"№{row['id']} — {row['product_name']}\n"
                f"Статус: {row['status']}\n\n"
            )

    await callback.message.edit_text(
        result,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(
                text="⬅️ Назад",
                callback_data="home"
            )]
        ])
    )
    await callback.answer()


@dp.callback_query(F.data == "help")
async def help_menu(callback: CallbackQuery):
    await callback.message.edit_text(
        "ℹ️ Помощь\n\n"
        "Выбери товар в каталоге и создай тестовый заказ.\n"
        "Если возникнут вопросы, напиши администратору.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(
                text="⬅️ Назад",
                callback_data="home"
            )]
        ])
    )
    await callback.answer()


@dp.message()
async def other_messages(message: Message):
    await message.answer(
        "Используй кнопки меню или команду /start."
    )


async def health(request):
    return web.Response(text="Digital Store AI is running")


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
    if (
        request.headers.get(
            "X-Telegram-Bot-Api-Secret-Token"
        ) != WEBHOOK_SECRET
    ):
        raise web.HTTPUnauthorized()

    data = await request.json()

    update = Update.model_validate(
        data,
        context={"bot": bot}
    )

    await dp.feed_update(bot, update)

    return web.Response(text="OK")


app = web.Application()
app.router.add_get("/", health)
app.router.add_post(
    f"/telegram/{WEBHOOK_SECRET}",
    telegram_webhook
)

app.on_startup.append(on_startup)
app.on_shutdown.append(on_shutdown)

if __name__ == "__main__":
    web.run_app(
        app,
        host="0.0.0.0",
        port=PORT
    )
