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
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def call_gemini(prompt: str, api_key: str | None = None, timeout: float = 20) -> str:
    api_key = api_key or os.environ.get("GEMINI_API_KEY")
    if not api_key:
        raise LLMUnavailable("GEMINI_API_KEY not set")
    model = os.environ.get("GEMINI_MODEL", "gemini-3.5-flash-lite")
    data = _post(
        GEMINI_URL.format(model=model),
        {"contents": [{"parts": [{"text": prompt}]}]},
        {"x-goog-api-key": api_key},
        timeout,
    )
    try:
        text = data["candidates"][0]["content"]["parts"][0]["text"]
    except (KeyError, IndexError, TypeError) as exc:
        raise LLMUnavailable(f"Gemini returned no text (blocked or empty): {exc}") from exc
    if not text.strip():
        raise LLMUnavailable("Gemini returned empty text")
    return text.strip()


def call_ollama(prompt: str, timeout: float = 60) -> str:
    host = os.environ.get("OLLAMA_HOST", "http://localhost:11434").rstrip("/")
    model = os.environ.get("OLLAMA_MODEL", "llama3.2")
    data = _post(f"{host}/api/generate", {"model": model, "prompt": prompt, "stream": False}, {}, timeout)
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


def explain_alert(alert: dict, api_key: str | None = None) -> tuple[str, str]:
    """Return (explanation, provider). Provider is 'gemini', 'ollama' or 'none' (never raises)."""
    prompt = build_prompt(alert)
    errors = []
    for name, fn in (("gemini", lambda: call_gemini(prompt, api_key)), ("ollama", lambda: call_ollama(prompt))):
        try:
            return fn(), name
        except (LLMUnavailable, urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            errors.append(f"{name}: {exc}")
    fallback = (
        f"Rule-based summary (no LLM available): {alert.get('alert_reason', 'anomaly')} in "
        f"{alert.get('category', '?')} - max amount {alert.get('max_amount')} vs average "
        f"{alert.get('avg_amount')}. LLM errors: {'; '.join(errors)}"
    )
    return fallback, "none"
