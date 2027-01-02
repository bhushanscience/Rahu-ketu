import asyncio
import importlib.util
import sys
import types
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]


def _load_bot_isolated():
    """Load root bot.py in isolation, stubbing optional runtime deps only if missing."""
    stubs = {}

    if importlib.util.find_spec("asyncpg") is None:
        m = types.ModuleType("asyncpg")
        m.Pool = object
        m.Connection = object
        stubs["asyncpg"] = m

    if importlib.util.find_spec("telegram") is None:
        tg = types.ModuleType("telegram")
        tg.BotCommand = lambda *a, **kw: SimpleNamespace(command=a[0], description=a[1])

        class _Btn:
            def __init__(self, text, callback_data=None, style=None):
                self.text = text
                self.callback_data = callback_data
                self.style = style

        class _Markup:
            def __init__(self, inline_keyboard):
                self.inline_keyboard = inline_keyboard

        class _Update:
            ALL_TYPES = []

        tg.InlineKeyboardButton = _Btn
        tg.InlineKeyboardMarkup = _Markup
        tg.Update = _Update

        tg_const = types.ModuleType("telegram.constants")
        tg_const.ParseMode = SimpleNamespace(HTML="HTML")

        tg_err = types.ModuleType("telegram.error")

        class TelegramError(Exception):
            pass

        class BadRequest(TelegramError):
            pass

        tg_err.TelegramError = TelegramError
        tg_err.BadRequest = BadRequest

        tg_ext = types.ModuleType("telegram.ext")

        class ApplicationHandlerStop(Exception):
            pass

        tg_ext.ApplicationHandlerStop = ApplicationHandlerStop
        tg_ext.AIORateLimiter = object
        tg_ext.Application = object
        tg_ext.CallbackQueryHandler = object
        tg_ext.CommandHandler = object
        tg_ext.ContextTypes = SimpleNamespace(DEFAULT_TYPE=object)
        tg_ext.MessageHandler = object
        tg_ext.TypeHandler = object
        tg_ext.filters = SimpleNamespace(
            TEXT=1, PHOTO=2, Document=SimpleNamespace(ALL=4), COMMAND=8, ChatType=SimpleNamespace(PRIVATE=16)
        )

        stubs.update(
            {
                "telegram": tg,
                "telegram.constants": tg_const,
                "telegram.error": tg_err,
                "telegram.ext": tg_ext,
            }
        )

    if importlib.util.find_spec("aiohttp") is None:
        aiohttp_mod = types.ModuleType("aiohttp")
        aiohttp_mod.web = SimpleNamespace(
            AppRunner=object,
            Application=object,
            TCPSite=object,
            json_response=lambda data, **kw: data,
        )
        stubs["aiohttp"] = aiohttp_mod

    env = {
        "BOT_TOKEN": "123456:TEST_TOKEN",
        "DATABASE_URL": "postgresql://test:test@127.0.0.1:5432/test",
        "OWNER_ID": "999",
    }

    with patch.dict("os.environ", env, clear=False), patch.dict(sys.modules, stubs, clear=False):
        spec = importlib.util.spec_from_file_location("_bot_stock_test", ROOT / "bot.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod


class _FakeFile:
    def __init__(self, data: bytes):
        self._data = data

    async def download_as_bytearray(self):
        return bytearray(self._data)


class _FakeDoc:
    def __init__(self, name: str, data: bytes, mime_type: str = "text/plain", file_size: int | None = None):
        self.file_name = name
        self._data = data
        self.mime_type = mime_type
        self.file_size = len(data) if file_size is None else file_size

    async def get_file(self):
        return _FakeFile(self._data)


class _FakeMessage:
    def __init__(self, *, text=None, document=None, photo=None, chat_id=1):
        self.text = text
        self.document = document
        self.photo = photo
        self.chat_id = chat_id
        self.replies = []
        self._next_id = 100

    async def reply_text(self, text, parse_mode=None, reply_markup=None):
        self._next_id += 1
        entry = SimpleNamespace(message_id=self._next_id, text=text, reply_markup=reply_markup)
        self.replies.append(entry)
        return entry


class _FakeCallbackQuery:
    def __init__(self, data="a:usave"):
        self.data = data
        self.answers = []
        self.edited = []
        self.message = _FakeMessage()

    async def answer(self, text=None, show_alert=False):
        self.answers.append((text, show_alert))

    async def edit_message_text(self, text, parse_mode=None, reply_markup=None):
        self.edited.append((text, reply_markup))


class _FakeBot:
    def __init__(self):
        self.deleted = []

    async def delete_message(self, chat_id, message_id):
        self.deleted.append((chat_id, message_id))


class _FakeTx:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class _FakeConn:
    def __init__(self, rows_sink, fail=False):
        self.rows_sink = rows_sink
        self.fail = fail

    def transaction(self):
        return _FakeTx()

    async def executemany(self, sql, rows):
        if self.fail:
            raise RuntimeError("db boom")
        self.rows_sink.extend(rows)


class _FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class _FakePool:
    def __init__(self, fail_insert=False):
        self.inserted = []
        self.fail_insert = fail_insert

    def acquire(self):
        return _FakeAcquire(_FakeConn(self.inserted, fail=self.fail_insert))

    async def fetchrow(self, sql, *args):
        return {"id": args[0], "name": "Demo Product"}

    async def fetchval(self, sql, *args):
        if "FROM settings" in sql:
            return "1"
        return False


def test_parse_stock_items_modes_and_duplicates():
    bot = _load_bot_isolated()

    # line mode preserves duplicates and drops blank lines
    assert bot.parse_stock_items("a\r\n\r\nb\na\n  \n", "line") == ["a", "b", "a"]

    # para mode splits on blank lines, preserves internal newlines and duplicates
    para = "user1\npass1\n\nuser2\npass2\n\nuser1\npass1"
    assert bot.parse_stock_items(para, "para") == [
        "user1\npass1",
        "user2\npass2",
        "user1\npass1",
    ]

    # sep mode keeps blank lines inside a paragraph intact
    sep = "Title 1\n\nDetail 1\n---\nTitle 2\n\nDetail 2\n  ----  \nTitle 1\n\nDetail 1"
    assert bot.parse_stock_items(sep, "sep") == [
        "Title 1\n\nDetail 1",
        "Title 2\n\nDetail 2",
        "Title 1\n\nDetail 1",
    ]

    # file mode keeps everything as one single item
    whole = "Line 1\n\nLine 2\n---\nLine 3"
    assert bot.parse_stock_items(whole, "file") == [whole]
    assert bot.parse_stock_items("   \n\n  ", "file") == []


def test_decode_stock_bytes_and_binary_detection():
    bot = _load_bot_isolated()

    assert bot.decode_stock_bytes("\ufeffhello\nworld".encode("utf-8")) == "hello\nworld"
    assert bot.decode_stock_bytes("héllo".encode("utf-16")) == "héllo"
    assert bot.decode_stock_bytes("café".encode("latin-1")) == "café"

    assert bot.is_binary_stock_file(SimpleNamespace(mime_type="application/pdf"), b"%PDF-1.7")
    assert bot.is_binary_stock_file(SimpleNamespace(mime_type="image/png"), b"\x89PNG")
    assert bot.is_binary_stock_file(SimpleNamespace(mime_type="text/plain"), b"abc\x00def")
    assert not bot.is_binary_stock_file(SimpleNamespace(mime_type="text/plain"), b"line1\nline2")
    assert not bot.is_binary_stock_file(SimpleNamespace(mime_type="text/plain"), "utf16 ok".encode("utf-16"))


def test_multi_file_and_text_batch_session_keeps_await_and_saves_all():
    bot = _load_bot_isolated()
    fake_pool = _FakePool()
    bot.pool = fake_pool

    async def run():
        ctx = SimpleNamespace(user_data={}, bot=_FakeBot())
        q_mode = _FakeCallbackQuery("a:um:7:sep")
        upd_mode = SimpleNamespace(callback_query=q_mode, effective_user=SimpleNamespace(id=999))
        await bot.a_um(upd_mode, ctx, ["7", "sep"])
        assert ctx.user_data["await"] == ("stock", 7)

        # Upload 2 files and 1 text message, plus 1 invalid binary file and 1 oversized file
        doc1 = _FakeDoc("batch1.txt", b"para 1\n\nline b\n---\npara 2")
        doc2 = _FakeDoc("batch2.txt", b"para 3\n---\npara 1\n\nline b")
        bad_bin = _FakeDoc("archive.zip", b"PK\x03\x04\x00\x00", mime_type="application/zip")
        too_big = _FakeDoc("huge.txt", b"x", file_size=6_000_000)

        for payload in (
            {"document": doc1},
            {"document": doc2},
            {"document": bad_bin},
            {"document": too_big},
            {"text": "pasted 1\n---\npasted 2"},
        ):
            msg = _FakeMessage(**payload)
            upd = SimpleNamespace(message=msg, effective_user=SimpleNamespace(id=999))
            try:
                await bot.on_message(upd, ctx)
            except bot.ApplicationHandlerStop:
                pass
            # Upload session must stay active across every file/message
            assert ctx.user_data["await"] == ("stock", 7)

        sess = ctx.user_data["stock_session"]
        assert sess["files"] == 2
        assert sess["messages"] == 1
        assert len(sess["items"]) == 6  # duplicates intentionally preserved
        assert len(ctx.bot.deleted) == 2  # previous status cards replaced cleanly

        # Save once
        q_save = _FakeCallbackQuery("a:usave")
        upd_save = SimpleNamespace(callback_query=q_save, effective_user=SimpleNamespace(id=999))
        await bot.a_usave(upd_save, ctx, [])
        assert "stock_session" not in ctx.user_data
        assert "await" not in ctx.user_data
        assert fake_pool.inserted == [
            (7, "para 1\n\nline b"),
            (7, "para 2"),
            (7, "para 3"),
            (7, "para 1\n\nline b"),
            (7, "pasted 1"),
            (7, "pasted 2"),
        ]

        # Re-clicking save does nothing
        await bot.a_usave(upd_save, ctx, [])
        assert len(fake_pool.inserted) == 6

    asyncio.run(run())


def test_db_failure_preserves_batch_session_and_cancel_discards():
    bot = _load_bot_isolated()
    bot.pool = _FakePool(fail_insert=True)

    async def run():
        ctx = SimpleNamespace(user_data={}, bot=_FakeBot())
        await bot.a_um(
            SimpleNamespace(callback_query=_FakeCallbackQuery(), effective_user=SimpleNamespace(id=999)),
            ctx,
            ["3", "file"],
        )
        upd = SimpleNamespace(message=_FakeMessage(document=_FakeDoc("one.txt", b"full\n\ncontent")), effective_user=SimpleNamespace(id=999))
        try:
            await bot.on_message(upd, ctx)
        except bot.ApplicationHandlerStop:
            pass

        failed = False
        try:
            await bot.finalize_stock_session(
                SimpleNamespace(callback_query=_FakeCallbackQuery(), effective_user=SimpleNamespace(id=999)),
                ctx,
            )
        except RuntimeError:
            failed = True
        assert failed
        assert ctx.user_data["stock_session"]["items"] == ["full\n\ncontent"]
        assert ctx.user_data["stock_session"]["saving"] is False

        # Cancel clears both await and buffered items
        msg = _FakeMessage(text="/cancel")
        await bot.cancel(SimpleNamespace(message=msg, effective_user=SimpleNamespace(id=999)), ctx)
        assert "stock_session" not in ctx.user_data
        assert "await" not in ctx.user_data
        assert "1 unsaved" in msg.replies[0].text

    asyncio.run(run())


def test_admin_bypasses_rate_limit_for_multi_file_upload():
    bot = _load_bot_isolated()
    bot.pool = _FakePool()

    async def run():
        ctx = SimpleNamespace(bot_data={})
        admin_upd = SimpleNamespace(effective_user=SimpleNamespace(id=999, username="owner", first_name="Owner", is_bot=False))
        for _ in range(25):
            await bot.pre_process(admin_upd, ctx)

        user_upd = SimpleNamespace(
            effective_user=SimpleNamespace(id=111, username="u", first_name="User", is_bot=False),
            effective_message=None,
            callback_query=None,
        )
        blocked = False
        for _ in range(15):
            try:
                await bot.pre_process(user_upd, ctx)
            except bot.ApplicationHandlerStop:
                blocked = True
                break
        assert blocked

    asyncio.run(run())
