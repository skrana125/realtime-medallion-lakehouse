import urllib.error

import llm


def _alert():
    return {
        "category": "gaming",
        "alert_reason": "HIGH_Z_SCORE_SPIKE",
        "user_id": "user_1",
        "amount": 900,
        "baseline_avg": 60,
        "z_score": 6.1,
    }


def test_uses_gemini_when_available(monkeypatch):
    monkeypatch.setattr(llm, "call_gemini", lambda p, k=None, timeout=20: "gemini says hi")
    monkeypatch.setattr(llm, "call_ollama", lambda p, k=None, timeout=60: "ollama")
    assert llm.explain_alert(_alert()) == ("gemini says hi", "gemini")


def test_falls_back_to_ollama_when_gemini_missing_or_failing(monkeypatch):
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setattr(llm, "call_ollama", lambda p, k=None, timeout=60: "ollama says hi")
    assert llm.explain_alert(_alert()) == ("ollama says hi", "ollama")

    def boom(p, k=None, timeout=20):
        raise urllib.error.URLError("down")

    monkeypatch.setattr(llm, "call_gemini", boom)
    assert llm.explain_alert(_alert())[1] == "ollama"


def test_rule_based_when_both_down(monkeypatch):
    def boom(*a, **k):
        raise urllib.error.URLError("down")

    monkeypatch.setattr(llm, "call_gemini", boom)
    monkeypatch.setattr(llm, "call_ollama", boom)
    text, provider = llm.explain_alert(_alert())
    assert provider == "none" and "HIGH_Z_SCORE_SPIKE" in text


def test_gemini_tries_next_model_when_first_fails(monkeypatch):
    calls = []

    def fake_once(prompt, key, model, timeout):
        calls.append(model)
        if model == "m1":
            raise llm.LLMUnavailable("503")
        return "ok from " + model

    monkeypatch.setenv("GEMINI_MODELS", "m1, m2")
    monkeypatch.setattr(llm, "_gemini_once", fake_once)
    assert llm.call_gemini("p", "key") == "ok from m2"
    assert calls == ["m1", "m2"]
