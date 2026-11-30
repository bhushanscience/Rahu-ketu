import base64
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import zoner_ai


@pytest.fixture(autouse=True)
def reset_provider_state():
    zoner_ai._route_counter = 0
    for state in zoner_ai._states.values():
        state.failures = 0
        state.open_until = 0
        state.latency = 999.0
        state.successes = 0
    zoner_ai._model_cache.clear()
    yield


def test_configured_accepts_either_provider(monkeypatch):
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setenv("GROQ_API_KEY", "test-groq-key")
    assert zoner_ai.configured()


def test_gemini_parts_include_audio_and_context():
    audio = b"sample-audio"
    parts = zoner_ai._gemini_parts("summarize", "read-only context", audio, "audio/ogg")
    assert parts[0]["text"] == "summarize"
    assert "read-only context" in parts[1]["text"]
    assert parts[2]["inlineData"]["data"] == base64.b64encode(audio).decode("ascii")


@pytest.mark.asyncio
async def test_ask_fails_over_from_gemini_to_groq(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")
    monkeypatch.setenv("GROQ_API_KEY", "test-groq-key")

    async def fail_gemini(*args, **kwargs):
        raise zoner_ai.ZonerAIError("temporary 503")

    async def good_groq(*args, **kwargs):
        return "Groq response"

    monkeypatch.setattr(zoner_ai, "_call_gemini", fail_gemini)
    monkeypatch.setattr(zoner_ai, "_call_groq", good_groq)
    result = await zoner_ai.ask("hello")
    assert result == "Groq response"
    assert zoner_ai._states["gemini"].failures == 1
    assert zoner_ai._states["groq"].successes == 1


@pytest.mark.asyncio
async def test_ask_rejects_empty_request(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    with pytest.raises(zoner_ai.ZonerAIError, match="khali"):
        await zoner_ai.ask("   ")


@pytest.mark.asyncio
async def test_ask_reports_missing_provider_keys(monkeypatch):
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    with pytest.raises(zoner_ai.ZonerAIError, match="API_KEY"):
        await zoner_ai.ask("hello")


@pytest.mark.asyncio
async def test_circuit_breaker_opens_after_repeated_failures():
    for _ in range(zoner_ai.FAILURES_TO_OPEN):
        await zoner_ai._record("gemini", 0.0, False)
    assert zoner_ai._states["gemini"].open_until > 0
    assert "gemini" not in await zoner_ai._choose_providers()


def test_health_snapshot_never_exposes_credentials(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "do-not-leak-this")
    status = zoner_ai.health_snapshot()
    assert status["gemini"]["configured"] is True
    assert "do-not-leak-this" not in repr(status)
