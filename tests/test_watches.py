from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

import config
from opencode_client.client import OpenCodeClient
from telegram_bot import database, watches


def answer(mid, text):
    return {"id": mid, "type": "assistant", "time": {"completed": 12},
            "content": [{"type": "reasoning", "text": "PRIVATE"},
                        {"type": "text", "text": text}]}


@pytest.fixture
def box(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "watch.db")
    database.init_db()
    database.seed_admin(config.ADMIN_USER_ID)
    client = AsyncMock()
    client.base_url = "http://localhost:49374"
    client.get_session.return_value = {"title": "Trial", "location": {"directory": "/work/example"}}
    client.watch_page.return_value = ([answer("old", "historical")], None)
    return watches.Watches(AsyncMock(), client)


@pytest.mark.asyncio
async def test_direct_then_background_reboot(box):
    await box.subscribe("ses_vm")
    box.record_direct("ses_vm", ["initial"])
    database.init_db()
    restarted = watches.Watches(box.bot, box.client)
    restarted.client.watch_page.return_value = ([
        {"type": "idle", "id": "end"},
        answer("result", "VM timed out"),
        {"type": "tool", "id": "shell", "text": "sensitive"},
        {"type": "idle", "id": "pause"},
        answer("initial", "Launched"),
        {"type": "user", "id": "request", "text": "run VM"},
        answer("old", "historical")], None)
    assert await restarted.refresh() == (1, 0)
    assert await watches.Watches(box.bot, box.client).refresh() == (0, 0)
    box.bot.send_message.assert_awaited_once()
    body = box.bot.send_message.await_args.kwargs
    assert body["chat_id"] == config.ADMIN_USER_ID
    assert body["text"].endswith("VM timed out")
    assert all(s not in body["text"] for s in ["historical", "sensitive", "PRIVATE", "Launched"])


@pytest.mark.asyncio
async def test_unwatch_sticky_and_rewatch_starts_now(box):
    await box.subscribe("ses_a")
    await box.unwatch("ses_a")
    again = watches.Watches(box.bot, box.client)
    assert not await again.subscribe("ses_a")
    assert not again.rows()
    box.client.watch_page.return_value = ([answer("cut", "not for telegram")], None)
    assert await again.subscribe("ses_a", explicit=True)
    assert await again.refresh() == (0, 0)
    box.bot.send_message.assert_not_called()


@pytest.mark.asyncio
async def test_two_sessions_streaming_and_pages(box):
    await box.subscribe("ses_a")
    await box.subscribe("ses_b")
    partial = answer("partial", "draft")
    partial["time"] = {}
    async def page(sid, cursor=None):
        if cursor:
            return [answer("1", "first"), answer("old", "old")], None
        return [partial, answer("2", "second")], "more"
    box.client.watch_page.side_effect = page
    async with box.locks["ses_b"]:
        assert await box.refresh() == (2, 0)
    texts = [call.kwargs["text"].splitlines()[-1] for call in box.bot.send_message.await_args_list]
    assert texts == ["first", "second"]
    partial["time"]["completed"] = 17
    assert await box.refresh() == (4, 0)
    assert await box.refresh() == (0, 0)


@pytest.mark.asyncio
async def test_failed_chunk_resumes_without_repeating_first(box):
    await box.subscribe("ses_a")
    box.client.watch_page.return_value = ([answer("new", "x"*1850 + "last"),
                                         answer("old", "old")], None)
    box.bot.send_message.side_effect = [None, RuntimeError("offline"), None]
    assert await box.refresh() == (0, 1)
    assert await watches.Watches(box.bot, box.client).refresh() == (1, 0)
    assert box.bot.send_message.await_args.kwargs["text"].endswith("\nlast")


@pytest.mark.asyncio
async def test_missing_anchor_does_not_dump_archive(box):
    await box.subscribe("ses_a")
    box.client.watch_page.return_value = ([answer("m", "wrong archive")], None)
    await box.refresh()
    assert not box.rows()
    assert "wrong archive" not in box.bot.send_message.await_args.kwargs["text"]
    assert "paused" in box.bot.send_message.await_args.kwargs["text"]


@pytest.mark.asyncio
async def test_page_protocol_and_turn_boundary():
    rows = [{"id": "end", "type": "idle"}, answer("extra", "guest results"),
            {"type": "idle", "id": "idle"}, answer("a", "initial"),
            {"type": "user", "id": "u", "text": "run"}]
    def api(req):
        if req.url.path.endswith("/prompt"):
            return httpx.Response(200, json={"data": {"id": "u"}})
        if req.url.path.endswith("/wait"):
            return httpx.Response(204)
        if req.url.params.get("cursor"):
            assert "order" not in req.url.params
            return httpx.Response(200, json={"data": []})
        assert req.url.params["order"] == "desc"
        return httpx.Response(200, json={"data": rows, "cursor": {"next": "older"}})
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as http:
        c = OpenCodeClient(client=http)
        assert await c.watch_page("ses_a") == (rows, "older")
        assert await c.watch_page("ses_a", "older") == ([], None)
        response = await c.send_prompt("ses_a", "run")
        assert response == "initial" and response.message_ids == ("a",)


@pytest.mark.asyncio
async def test_watch_by_id_does_not_change_focus(box):
    server = database.ensure_default_server(box.base)
    user = database.get_user_by_telegram_id(box.owner)
    database.set_opencode_session(user["id"], "ses_current", "/work", server["id"])
    msg = SimpleNamespace(text="/watch", reply_text=AsyncMock())
    ctx = SimpleNamespace(bot_data={"watches": box, "inbox": SimpleNamespace(private=lambda u: True)},
                          args=["ses_vm"])
    await watches.command(SimpleNamespace(effective_message=msg), ctx)
    assert box.current() == "ses_current"
    assert box.get("ses_vm")["enabled"]
    assert watches.Watches(box.bot, SimpleNamespace(base_url="http://other")).rows() == []
