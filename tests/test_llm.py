import os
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


# ---------------------------------------------------------------------------------------- multiple providers
KEY_VARS = [p.key_env for p in llm.PROVIDERS.values()]


def _clean_env(monkeypatch):
    for var in [*KEY_VARS, "LLM_PROVIDER", "OPENAI_BASE_URL", "OPENAI_MODEL", "ANTHROPIC_MODEL", "GEMINI_MODELS"]:
        monkeypatch.delenv(var, raising=False)
    llm._LAST_GOOD.clear()


def test_auto_skips_providers_without_a_key_and_uses_the_first_that_has_one(monkeypatch):
    _clean_env(monkeypatch)
    monkeypatch.setattr(llm, "call_anthropic", lambda p, k=None, **kw: f"claude {k}")
    monkeypatch.setattr(llm, "call_ollama", lambda p, k=None, **kw: "ollama")
    text, who = llm.explain_alert(_alert(), keys={"anthropic": "sk-ant-x"})
    assert (text, who) == ("claude sk-ant-x", "anthropic")


def test_named_provider_is_the_only_one_tried(monkeypatch):
    _clean_env(monkeypatch)
    calls = []
    monkeypatch.setattr(llm, "call_gemini", lambda p, k=None, **kw: calls.append("gemini") or "g")
    monkeypatch.setattr(llm, "call_ollama", lambda p, k=None, **kw: calls.append("ollama") or "o")
    assert llm.explain_alert(_alert(), provider="ollama") == ("o", "ollama")
    assert calls == ["ollama"]


def test_named_provider_without_key_explains_what_to_add(monkeypatch):
    _clean_env(monkeypatch)
    text, who = llm.explain_alert(_alert(), provider="openai")
    assert who == "none"
    assert "OpenAI" in text and "OPENAI_API_KEY" in text


def test_failure_message_names_each_provider_that_failed(monkeypatch):
    _clean_env(monkeypatch)

    def refuse(*a, **k):
        raise llm.LLMUnavailable("HTTP 401: bad key")

    monkeypatch.setattr(llm, "call_openai_compatible", refuse)
    text, who = llm.explain_alert(_alert(), keys={"openai": "bad"})
    assert who == "none" and "OpenAI: HTTP 401: bad key" in text


def test_env_provider_choice_is_respected(monkeypatch):
    _clean_env(monkeypatch)
    monkeypatch.setenv("LLM_PROVIDER", "ollama")
    monkeypatch.setattr(llm, "call_ollama", lambda p, k=None, **kw: "local")
    assert llm.explain_alert(_alert(), keys={"gemini": "ignored"}) == ("local", "ollama")


def test_openai_compatible_request_shape_and_per_provider_base_url(monkeypatch):
    _clean_env(monkeypatch)
    seen = {}

    def fake_post(url, body, headers, timeout):
        seen.update(url=url, body=body, headers=headers)
        return {"choices": [{"message": {"content": " groq answer "}}]}

    monkeypatch.setattr(llm, "_post", fake_post)
    assert llm.call_openai_compatible("groq", "why?", "gk") == "groq answer"
    assert seen["url"] == "https://api.groq.com/openai/v1/chat/completions"
    assert seen["headers"] == {"Authorization": "Bearer gk"}
    assert seen["body"] == {"model": "llama-3.3-70b-versatile", "messages": [{"role": "user", "content": "why?"}]}

    monkeypatch.setenv("OPENAI_BASE_URL", "http://localhost:1234/v1/")
    monkeypatch.setenv("OPENAI_MODEL", "my-local-model")
    llm.call_openai_compatible("openai", "why?", "k")
    assert seen["url"] == "http://localhost:1234/v1/chat/completions"
    assert seen["body"]["model"] == "my-local-model"


def test_anthropic_request_shape_and_text_blocks(monkeypatch):
    _clean_env(monkeypatch)
    seen = {}

    def fake_post(url, body, headers, timeout):
        seen.update(url=url, body=body, headers=headers)
        return {
            "content": [{"type": "text", "text": "Hello "}, {"type": "tool_use"}, {"type": "text", "text": "there"}]
        }

    monkeypatch.setattr(llm, "_post", fake_post)
    assert llm.call_anthropic("why?", "sk-ant") == "Hello there"
    assert seen["url"] == "https://api.anthropic.com/v1/messages"
    assert seen["headers"] == {"x-api-key": "sk-ant", "anthropic-version": "2023-06-01"}
    assert seen["body"]["messages"] == [{"role": "user", "content": "why?"}] and seen["body"]["max_tokens"] > 0


def test_empty_answers_count_as_failures(monkeypatch):
    _clean_env(monkeypatch)
    monkeypatch.setattr(llm, "_post", lambda *a, **k: {"choices": [{"message": {"content": "  "}}]})
    try:
        llm.call_openai_compatible("openai", "p", "k")
    except llm.LLMUnavailable as exc:
        assert "empty" in str(exc)
    else:
        raise AssertionError("expected LLMUnavailable")


def test_model_that_worked_is_tried_first_next_time(monkeypatch):
    _clean_env(monkeypatch)
    tried = []

    def fake_once(prompt, key, model, timeout):
        tried.append(model)
        if model != "m3":
            raise llm.LLMUnavailable("quota")
        return "ok"

    monkeypatch.setenv("GEMINI_MODELS", "m1,m2,m3")
    monkeypatch.setattr(llm, "_gemini_once", fake_once)
    llm.call_gemini("p", "k")
    tried.clear()
    llm.call_gemini("p", "k")
    assert tried == ["m3"]


def test_check_provider_reports_the_providers_own_error(monkeypatch):
    _clean_env(monkeypatch)
    ok, msg = llm.check_provider("openai")
    assert not ok and "OPENAI_API_KEY" in msg
    monkeypatch.setattr(llm, "_post", lambda *a, **k: {"choices": [{"message": {"content": "OK"}}]})
    assert llm.check_provider("groq", "k") == (True, "OK")
    assert llm.check_provider("nope")[0] is False


def test_has_key_looks_at_session_keys_and_environment(monkeypatch):
    _clean_env(monkeypatch)
    assert not llm.has_key("mistral")
    assert llm.has_key("mistral", {"mistral": "x"})
    monkeypatch.setenv("MISTRAL_API_KEY", "y")
    assert llm.has_key("mistral")


def test_dotenv_loader_fills_missing_values_only(tmp_path, monkeypatch):
    import config

    env = tmp_path / ".env"
    env.write_text('# comment\nFOO_A=1\nFOO_B="two"\nFOO_C=\nFOO_D=keep-me\n', encoding="utf-8")
    monkeypatch.delenv("FOO_A", raising=False)
    monkeypatch.delenv("FOO_B", raising=False)
    monkeypatch.delenv("FOO_C", raising=False)
    monkeypatch.setenv("FOO_D", "already-set")
    config._load_dotenv(env)
    assert (os.environ["FOO_A"], os.environ["FOO_B"], os.environ["FOO_D"]) == ("1", "two", "already-set")
    assert "FOO_C" not in os.environ
    for name in ("FOO_A", "FOO_B"):
        monkeypatch.delenv(name, raising=False)


# ---------------------------------------------------------------------------------------------- model lists
def test_list_models_without_a_key_shows_common_models_and_says_why(monkeypatch):
    _clean_env(monkeypatch)
    models, note = llm.list_models("openai")
    assert models == llm.SUGGESTED_MODELS["openai"]
    assert "OpenAI key" in note


def test_gemini_list_keeps_only_gemini_3_and_later_text_models(monkeypatch):
    _clean_env(monkeypatch)
    payload = {
        "models": [
            {"name": "models/gemini-2.5-flash", "supportedGenerationMethods": ["generateContent"]},
            {"name": "models/text-embedding-004", "supportedGenerationMethods": ["embedContent"]},
            {"name": "models/gemini-2.5-flash-preview-tts", "supportedGenerationMethods": ["generateContent"]},
            {"name": "models/gemini-3.1-pro-preview", "supportedGenerationMethods": ["generateContent"]},
            {"name": "models/gemini-4-hydrogen", "supportedGenerationMethods": ["generateContent"]},
            {"name": "models/gemini-helium", "supportedGenerationMethods": ["generateContent"]},
            {"name": "models/gemini-flash-latest", "supportedGenerationMethods": ["generateContent"]},
            {"name": "models/gemma-4-31b-it", "supportedGenerationMethods": ["generateContent"]},
            {"name": "models/gemini-3-pro-image", "supportedGenerationMethods": ["generateContent"]},
        ]
    }
    seen = {}
    monkeypatch.setattr(llm, "_get", lambda url, headers, timeout: seen.update(h=headers) or payload)
    models, note = llm.list_models("gemini", "k")
    assert models == ["gemini-3.1-pro-preview", "gemini-4-hydrogen", "gemini-flash-latest", "gemini-helium"]
    assert note == ""
    assert seen["h"] == {"x-goog-api-key": "k"}


def test_openai_list_is_gpt_5_and_later_on_chat_completions(monkeypatch):
    _clean_env(monkeypatch)
    ids = [
        "gpt-6.3-astra",
        "gpt-6-luna",
        "gpt-5.5",
        "gpt-5.4-mini",
        "gpt-5.6-sol",
        "gpt-5.5-pro",
        "gpt-5.2-codex",
        "gpt-6.2-cyber",
        "gpt-oss-120b",
        "chat-latest",
        "gpt-5.5-2026-04-23",
        "gpt-4o",
        "gpt-4.1",
        "o4-mini",
        "text-embedding-3-large",
        "whisper-1",
        "gpt-realtime-2.1",
        "gpt-image-2.5-flare",
    ]
    monkeypatch.setattr(llm, "_get", lambda url, headers, timeout: {"data": [{"id": i} for i in ids]})
    assert llm.list_models("openai", "k")[0] == [
        "gpt-5.4-mini",
        "gpt-5.5",
        "gpt-5.6-sol",
        "gpt-6-luna",
        "gpt-6.3-astra",
    ]


def test_other_openai_compatible_servers_are_not_filtered_by_model_family(monkeypatch):
    _clean_env(monkeypatch)
    monkeypatch.setenv("OPENAI_BASE_URL", "http://localhost:1234/v1")
    monkeypatch.setattr(llm, "_get", lambda url, headers, timeout: {"data": [{"id": "qwen2.5"}, {"id": "gpt-4o"}]})
    assert llm.list_models("openai", "k")[0] == ["gpt-4o", "qwen2.5"]
    monkeypatch.delenv("OPENAI_BASE_URL")
    monkeypatch.setattr(llm, "_get", lambda url, headers, timeout: {"data": [{"id": "whisper-1"}, {"id": "llama-3"}]})
    assert llm.list_models("groq", "k")[0] == ["llama-3"]


def test_built_in_lists_cover_the_requested_families():
    openai = llm.SUGGESTED_MODELS["openai"]
    assert all(m.startswith("gpt-5") or m.startswith("gpt-6") for m in openai)
    assert not any(any(w in m for w in ("-pro", "cyber", "codex", "oss")) for m in openai)
    assert {"gpt-6.3-astra", "gpt-5.5", "gpt-5.4-mini"} <= set(openai)
    claude = llm.SUGGESTED_MODELS["anthropic"]
    assert {"claude-fable-5-2", "claude-opus-5-6", "claude-sonnet-5-6", "claude-haiku-5-5", "claude-haiku-4-5"} <= set(
        claude
    )
    assert len(claude) == len(set(claude)) == 19
    gemini = llm.SUGGESTED_MODELS["gemini"]
    assert gemini and all(not m.startswith(("gemini-2", "gemini-1")) for m in gemini)
    assert llm.PROVIDERS["openai"].default_model.split(",")[0] in openai
    assert llm.PROVIDERS["anthropic"].default_model.split(",")[0] in claude


def test_anthropic_and_ollama_lists_use_their_own_endpoints(monkeypatch):
    _clean_env(monkeypatch)
    urls = []

    def fake_get(url, headers, timeout):
        urls.append(url)
        return {"data": [{"id": "claude-x"}]} if "anthropic" in url else {"models": [{"name": "llama3.2:latest"}]}

    monkeypatch.setattr(llm, "_get", fake_get)
    assert llm.list_models("anthropic", "k")[0] == ["claude-x"]
    assert llm.list_models("ollama")[0] == ["llama3.2:latest"]
    assert urls[0].startswith("https://api.anthropic.com/v1/models") and urls[1] == "http://localhost:11434/api/tags"


def test_failed_list_falls_back_to_common_models_with_the_reason(monkeypatch):
    _clean_env(monkeypatch)

    def refuse(*a, **k):
        raise llm.LLMUnavailable("HTTP 401: bad key")

    monkeypatch.setattr(llm, "_get", refuse)
    models, note = llm.list_models("groq", "bad")
    assert models == llm.SUGGESTED_MODELS["groq"] and "HTTP 401" in note
