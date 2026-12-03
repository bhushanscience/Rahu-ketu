import time

import pytest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from swiggy_palace import zoner_ai


@pytest.fixture(autouse=True)
def reset_provider_state(monkeypatch):
    monkeypatch.setenv("AI_PROVIDER_STRATEGY", "both_equal")
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini")
    monkeypatch.setenv("GROQ_API_KEY", "test-groq")
    monkeypatch.setenv("REFUSELESS_API_KEY", "test-refuseless")
    zoner_ai._PROVIDER_TURN = 0
    for state in zoner_ai._PROVIDER_STATES.values():
        state.failures = 0
        state.open_until = 0.0
        state.latency = 999.0
        state.successes = 0
    yield


@pytest.mark.asyncio
async def test_ai_fails_over_to_next_configured_provider(monkeypatch):
    async def fail_gemini(*args, **kwargs):
        raise zoner_ai.ZonerAIError("temporary 503")

    async def good_groq(*args, **kwargs):
        return "Groq response"

    monkeypatch.setattr(zoner_ai, "_gemini", fail_gemini)
    monkeypatch.setattr(zoner_ai, "_groq", good_groq)
    result = await zoner_ai.ask("hello")
    assert result == "Groq response"
    assert zoner_ai._PROVIDER_STATES["gemini"].failures == 1
    assert zoner_ai._PROVIDER_STATES["groq"].successes == 1


@pytest.mark.asyncio
async def test_circuit_breaker_opens_after_repeated_provider_failures():
    for _ in range(zoner_ai.CIRCUIT_FAILURE_THRESHOLD):
        await zoner_ai._record_provider("gemini", time.monotonic(), False)
    state = zoner_ai.health_snapshot()["gemini"]
    assert state["failures"] == zoner_ai.CIRCUIT_FAILURE_THRESHOLD
    assert state["available"] is False


def test_provider_health_does_not_expose_api_keys():
    status = zoner_ai.health_snapshot()
    assert status["gemini"]["configured"] is True
    assert "test-gemini" not in repr(status)
    assert "test-groq" not in repr(status)
    assert "test-refuseless" not in repr(status)
