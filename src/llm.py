"""LLM explanations for anomaly alerts: Gemini first, automatic fallback to local Ollama."""

import json
import os
import urllib.error
import urllib.request

GEMINI_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"


class LLMUnavailable(Exception):
    pass


def _post(url: str, body: dict, headers: dict, timeout: float) -> dict:
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", **headers},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")[:300]
        raise LLMUnavailable(f"HTTP {exc.code}: {detail}") from exc


DEFAULT_GEMINI_MODELS = "gemini-helium,gemini-4-hydrogen,gemini-3.8-flash,gemini-3.5-flash-lite"


def _gemini_once(prompt: str, api_key: str, model: str, timeout: float) -> str:
    data = _post(
        GEMINI_URL.format(model=model),
        {"contents": [{"parts": [{"text": prompt}]}]},
        {"x-goog-api-key": api_key},
        timeout,
    )
    try:
        parts = data["candidates"][0]["content"]["parts"]
        text = "".join(p.get("text", "") for p in parts)
    except (KeyError, IndexError, TypeError, AttributeError) as exc:
        raise LLMUnavailable(f"no text (blocked or empty): {exc}") from exc
    if not text.strip():
        raise LLMUnavailable("empty text")
    return text.strip()


def call_gemini(prompt: str, api_key: str | None = None, timeout: float = 20) -> str:
    """Try each model in GEMINI_MODELS (comma separated) in order; first success wins."""
    api_key = api_key or os.environ.get("GEMINI_API_KEY")
    if not api_key:
        raise LLMUnavailable("GEMINI_API_KEY not set")
    models = os.environ.get("GEMINI_MODELS") or os.environ.get("GEMINI_MODEL") or DEFAULT_GEMINI_MODELS
    errors = []
    for model in (m.strip() for m in models.split(",") if m.strip()):
        try:
            return _gemini_once(prompt, api_key, model, timeout)
        except (LLMUnavailable, urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            errors.append(f"{model}: {str(exc)[:120]}")
    raise LLMUnavailable("all Gemini models failed - " + " | ".join(errors))


def call_ollama(prompt: str, api_key: str | None = None, timeout: float = 60) -> str:
    """Use Ollama Cloud when an API key is given (OLLAMA_API_KEY), otherwise a local Ollama server."""
    api_key = api_key or os.environ.get("OLLAMA_API_KEY")
    if api_key:
        host = os.environ.get("OLLAMA_HOST", "https://ollama.com").rstrip("/")
        model = os.environ.get("OLLAMA_MODEL", "gpt-oss:20b")
        headers = {"Authorization": f"Bearer {api_key}"}
    else:
        host = os.environ.get("OLLAMA_HOST", "http://localhost:11434").rstrip("/")
        model = os.environ.get("OLLAMA_MODEL", "llama3.2")
        headers = {}
    data = _post(f"{host}/api/generate", {"model": model, "prompt": prompt, "stream": False}, headers, timeout)
    text = str(data.get("response", "")).strip()
    if not text:
        raise LLMUnavailable("Ollama returned empty text")
    return text


def build_prompt(alert: dict) -> str:
    return (
        "You are a data-quality analyst for a real-time transactions pipeline. "
        "Explain in 3 short sentences why this anomaly alert may have fired and what to check next.\n"
        f"Alert: {json.dumps(alert, default=str)}"
    )


def explain_alert(alert: dict, api_key: str | None = None, ollama_key: str | None = None) -> tuple[str, str]:
    """Return (explanation, provider). Provider is 'gemini', 'ollama' or 'none' (never raises)."""
    prompt = build_prompt(alert)
    errors = []
    for name, fn in (
        ("gemini", lambda: call_gemini(prompt, api_key)),
        ("ollama", lambda: call_ollama(prompt, ollama_key)),
    ):
        try:
            return fn(), name
        except (LLMUnavailable, urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            errors.append(f"{name}: {exc}")
    fallback = (
        f"Rule-based summary (no LLM available): {alert.get('alert_reason', 'anomaly')} in "
        f"{alert.get('category', '?')} - user {alert.get('user_id', '?')} amount {alert.get('amount')} "
        f"vs category baseline average {alert.get('baseline_avg')} (z={alert.get('z_score')}). "
        f"LLM errors: {'; '.join(errors)}"
    )
    return fallback, "none"
