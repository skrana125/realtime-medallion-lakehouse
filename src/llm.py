"""LLM explanations for anomaly alerts with a choice of providers.

Providers: Gemini, OpenAI, Anthropic, Groq, OpenRouter, Mistral and Ollama (local or cloud).
"auto" tries every provider that has a key (in PRIORITY order) and ends with Ollama; naming one provider
uses only that one. If nothing answers, a rule-based summary is returned, so the pipeline never depends on an LLM.
"""

import json
import os
import re
import urllib.error
import urllib.request
from dataclasses import dataclass

GEMINI_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
ANTHROPIC_URL = "https://api.anthropic.com/v1/messages"
DEFAULT_GEMINI_MODELS = "gemini-helium,gemini-4-hydrogen,gemini-3.8-flash,gemini-3.5-flash-lite"


class LLMUnavailable(Exception):
    pass


class MissingKey(LLMUnavailable):
    """The provider has no API key, so nothing was sent."""


@dataclass(frozen=True)
class Provider:
    label: str
    kind: str  # gemini | openai | anthropic | ollama
    key_env: str
    model_env: str
    default_model: str
    base_url: str = ""
    base_url_env: str = ""


PROVIDERS: dict[str, Provider] = {
    "gemini": Provider("Gemini", "gemini", "GEMINI_API_KEY", "GEMINI_MODELS", DEFAULT_GEMINI_MODELS),
    "openai": Provider(
        "OpenAI",
        "openai",
        "OPENAI_API_KEY",
        "OPENAI_MODEL",
        "gpt-6-luna,gpt-5.6-luna,gpt-5.4-mini",
        "https://api.openai.com/v1",
        "OPENAI_BASE_URL",
    ),
    "anthropic": Provider(
        "Anthropic (Claude)", "anthropic", "ANTHROPIC_API_KEY", "ANTHROPIC_MODEL", "claude-haiku-5-5,claude-haiku-4-5"
    ),
    "groq": Provider(
        "Groq", "openai", "GROQ_API_KEY", "GROQ_MODEL", "llama-3.3-70b-versatile", "https://api.groq.com/openai/v1"
    ),
    "openrouter": Provider(
        "OpenRouter",
        "openai",
        "OPENROUTER_API_KEY",
        "OPENROUTER_MODEL",
        "openai/gpt-4o-mini",
        "https://openrouter.ai/api/v1",
    ),
    "mistral": Provider(
        "Mistral", "openai", "MISTRAL_API_KEY", "MISTRAL_MODEL", "mistral-small-latest", "https://api.mistral.ai/v1"
    ),
    "ollama": Provider("Ollama (local or cloud)", "ollama", "OLLAMA_API_KEY", "OLLAMA_MODEL", "llama3.2"),
}
PRIORITY = ["gemini", "openai", "anthropic", "groq", "openrouter", "mistral", "ollama"]
AUTO = "auto"

# Last model that answered, per provider, so a dead first model is not retried before every request.
_LAST_GOOD: dict[str, str] = {}


def _error_text(raw: str) -> str:
    try:
        return str(json.loads(raw)["error"]["message"])[:240]
    except (ValueError, KeyError, TypeError):
        return raw.strip().replace("\n", " ")[:240]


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
        raise LLMUnavailable(f"HTTP {exc.code}: {_error_text(exc.read().decode(errors='replace'))}") from exc


def _get(url: str, headers: dict, timeout: float) -> dict:
    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        raise LLMUnavailable(f"HTTP {exc.code}: {_error_text(exc.read().decode(errors='replace'))}") from exc


_CAUGHT = (LLMUnavailable, urllib.error.URLError, TimeoutError, OSError, ValueError)

# Shown when the live list cannot be fetched (no key yet, offline, or the provider refused).
SUGGESTED_MODELS: dict[str, list[str]] = {
    # Gemini 3 and later
    "gemini": [
        "gemini-4-argon",
        "gemini-4-carbon",
        "gemini-4-helium",
        "gemini-4-hydrogen",
        "gemini-4-neon",
        "gemini-helium",
        "gemini-3.8-flash",
        "gemini-3.7-flash",
        "gemini-3.6-flash",
        "gemini-3.5-flash",
        "gemini-3.5-flash-lite",
        "gemini-3.1-pro-preview",
        "gemini-3.1-pro-preview-customtools",
        "gemini-3.1-flash-lite",
        "gemini-3.1-flash-lite-preview",
        "gemini-3-flash-preview",
        "gemini-pro-latest",
        "gemini-flash-latest",
        "gemini-flash-lite-latest",
    ],
    # GPT-5 and later that work on the Chat Completions API (the -pro, cyber and codex models are Responses-only)
    "openai": [
        "gpt-6.3-astra",
        "gpt-6.2-astra",
        "gpt-6-astra",
        "gpt-6.2-sol",
        "gpt-6.1-sol",
        "gpt-6-sol",
        "gpt-6.1-terra",
        "gpt-6-luna",
        "gpt-5.6-sol",
        "gpt-5.6-terra",
        "gpt-5.6-luna",
        "gpt-5.5",
        "gpt-5.4",
        "gpt-5.4-mini",
        "gpt-5.2",
    ],
    # every non-retired Claude model; the Mythos models are limited availability (Anthropic verification programs)
    "anthropic": [
        "claude-fable-5-2",
        "claude-opus-5-6",
        "claude-sonnet-5-6",
        "claude-haiku-5-5",
        "claude-mythos-5-2",
        "claude-fable-5-1",
        "claude-mythos-5-1",
        "claude-fable-5",
        "claude-mythos-5",
        "claude-opus-5-5",
        "claude-opus-5",
        "claude-opus-4-8",
        "claude-opus-4-7",
        "claude-opus-4-6",
        "claude-opus-4-5",
        "claude-sonnet-5-5",
        "claude-sonnet-5",
        "claude-sonnet-4-6",
        "claude-haiku-4-5",
    ],
    "groq": ["llama-3.3-70b-versatile", "llama-3.1-8b-instant", "openai/gpt-oss-20b", "openai/gpt-oss-120b"],
    "openrouter": [
        "openai/gpt-4o-mini",
        "anthropic/claude-haiku-4.5",
        "google/gemini-2.5-flash",
        "meta-llama/llama-3.3-70b-instruct",
    ],
    "mistral": ["mistral-small-latest", "mistral-medium-latest", "mistral-large-latest", "open-mistral-nemo"],
    "ollama": ["llama3.2", "qwen2.5", "mistral", "gpt-oss:20b"],
}
_NOT_FOR_TEXT = (
    "embed",
    "whisper",
    "tts",
    "moderation",
    "dall-e",
    "transcribe",
    "image",
    "audio",
    "realtime",
    "computer-use",
    "deep-research",
    "antigravity",
    "nano-banana",
    "lyria",
    "veo",
    "imagen",
    "learnlm",
)


def _major(model_id: str, prefix: str) -> int | None:
    found = re.match(rf"{prefix}-(\d+)", model_id)
    return int(found.group(1)) if found else None


def _wanted(name: str, model_id: str, base: str = "") -> bool:
    """Keep only models this app can use for text: Gemini 3 and later, OpenAI GPT-5 and later (Chat Completions)."""
    lowered = model_id.lower()
    if any(word in lowered for word in _NOT_FOR_TEXT):
        return False
    if name == "gemini":
        major = _major(lowered, "gemini")
        if major is not None:
            return major >= 3
        return lowered == "gemini-helium" or (lowered.startswith("gemini-") and lowered.endswith("-latest"))
    if name == "openai" and "api.openai.com" in base:
        major = _major(lowered, "gpt")
        responses_only = any(word in lowered for word in ("-pro", "cyber", "codex", "oss", "chat"))
        dated_snapshot = re.search(r"-\d{4}-\d{2}-\d{2}$", lowered) is not None
        return major is not None and major >= 5 and not responses_only and not dated_snapshot
    return True


def _try_models(provider: str, models: str, call) -> str:
    """Call `call(model)` for each comma-separated model, remembered-good one first; first success wins."""
    names = [m.strip() for m in models.split(",") if m.strip()]
    good = _LAST_GOOD.get(provider)
    if good in names:
        names.remove(good)
        names.insert(0, good)
    errors = []
    for model in names:
        try:
            text = call(model)
        except _CAUGHT as exc:
            errors.append(f"{model}: {str(exc)[:140]}")
            continue
        _LAST_GOOD[provider] = model
        return text
    raise LLMUnavailable("; ".join(errors) or "no model configured")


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


def call_gemini(prompt: str, api_key: str | None = None, timeout: float = 12, models: str | None = None) -> str:
    """Try each model in GEMINI_MODELS (comma separated); first success wins."""
    api_key = api_key or os.environ.get("GEMINI_API_KEY")
    if not api_key:
        raise MissingKey("GEMINI_API_KEY not set")
    models = models or os.environ.get("GEMINI_MODELS") or os.environ.get("GEMINI_MODEL") or DEFAULT_GEMINI_MODELS
    return _try_models("gemini", models, lambda m: _gemini_once(prompt, api_key, m, timeout))


def call_openai_compatible(
    provider: str, prompt: str, api_key: str | None = None, timeout: float = 30, models: str | None = None
) -> str:
    """OpenAI, Groq, OpenRouter, Mistral, or any server speaking the OpenAI chat-completions API."""
    spec = PROVIDERS[provider]
    api_key = api_key or os.environ.get(spec.key_env)
    if not api_key:
        raise MissingKey(f"{spec.key_env} not set")
    base = (os.environ.get(spec.base_url_env) if spec.base_url_env else "") or spec.base_url
    models = models or os.environ.get(spec.model_env) or spec.default_model

    def once(model: str) -> str:
        data = _post(
            f"{base.rstrip('/')}/chat/completions",
            {"model": model, "messages": [{"role": "user", "content": prompt}]},
            {"Authorization": f"Bearer {api_key}"},
            timeout,
        )
        try:
            text = data["choices"][0]["message"]["content"] or ""
        except (KeyError, IndexError, TypeError) as exc:
            raise LLMUnavailable(f"no text: {exc}") from exc
        if not text.strip():
            raise LLMUnavailable("empty text")
        return text.strip()

    return _try_models(provider, models, once)


def call_anthropic(prompt: str, api_key: str | None = None, timeout: float = 30, models: str | None = None) -> str:
    spec = PROVIDERS["anthropic"]
    api_key = api_key or os.environ.get(spec.key_env)
    if not api_key:
        raise MissingKey(f"{spec.key_env} not set")
    models = models or os.environ.get(spec.model_env) or spec.default_model

    def once(model: str) -> str:
        data = _post(
            ANTHROPIC_URL,
            {"model": model, "max_tokens": 500, "messages": [{"role": "user", "content": prompt}]},
            {"x-api-key": api_key, "anthropic-version": "2023-06-01"},
            timeout,
        )
        try:
            text = "".join(b.get("text", "") for b in data["content"] if b.get("type") == "text")
        except (KeyError, TypeError, AttributeError) as exc:
            raise LLMUnavailable(f"no text: {exc}") from exc
        if not text.strip():
            raise LLMUnavailable("empty text")
        return text.strip()

    return _try_models("anthropic", models, once)


def call_ollama(prompt: str, api_key: str | None = None, timeout: float = 60, models: str | None = None) -> str:
    """Use Ollama Cloud when an API key is given (OLLAMA_API_KEY), otherwise a local Ollama server."""
    api_key = api_key or os.environ.get("OLLAMA_API_KEY")
    if api_key:
        host = os.environ.get("OLLAMA_HOST", "https://ollama.com").rstrip("/")
        model = models or os.environ.get("OLLAMA_MODEL", "gpt-oss:20b")
        headers = {"Authorization": f"Bearer {api_key}"}
    else:
        host = os.environ.get("OLLAMA_HOST", "http://localhost:11434").rstrip("/")
        model = models or os.environ.get("OLLAMA_MODEL", "llama3.2")
        headers = {}
    data = _post(f"{host}/api/generate", {"model": model, "prompt": prompt, "stream": False}, headers, timeout)
    text = str(data.get("response", "")).strip()
    if not text:
        raise LLMUnavailable("Ollama returned empty text")
    return text


def _fetch_models(name: str, key: str | None, timeout: float) -> list[str]:
    spec = PROVIDERS[name]
    if spec.kind == "gemini":
        found = []
        url = "https://generativelanguage.googleapis.com/v1beta/models?pageSize=1000"
        for m in _get(url, {"x-goog-api-key": key}, timeout).get("models", []):
            if "generateContent" in m.get("supportedGenerationMethods", []):
                found.append(str(m["name"]).removeprefix("models/"))
        return [m for m in found if _wanted("gemini", m)]
    if spec.kind == "anthropic":
        headers = {"x-api-key": key, "anthropic-version": "2023-06-01"}
        return [m["id"] for m in _get(f"{ANTHROPIC_URL.rsplit('/', 1)[0]}/models?limit=1000", headers, timeout)["data"]]
    if spec.kind == "ollama":
        if key:
            host, headers = (
                os.environ.get("OLLAMA_HOST", "https://ollama.com").rstrip("/"),
                {"Authorization": f"Bearer {key}"},
            )
        else:
            host, headers = os.environ.get("OLLAMA_HOST", "http://localhost:11434").rstrip("/"), {}
        return [m["name"] for m in _get(f"{host}/api/tags", headers, timeout).get("models", [])]
    base = (os.environ.get(spec.base_url_env) if spec.base_url_env else "") or spec.base_url
    headers = {"Authorization": f"Bearer {key}"} if key else {}
    ids = [m["id"] for m in _get(f"{base.rstrip('/')}/models", headers, timeout)["data"]]
    return [i for i in ids if _wanted(name, i, base)]


def list_models(name: str, key: str | None = None, timeout: float = 10) -> tuple[list[str], str]:
    """Models this provider offers, as (models, note). The note is empty for a live list and otherwise says why the
    short built-in list of common models is shown instead."""
    spec = PROVIDERS[name]
    suggested = SUGGESTED_MODELS[name]
    key = key or os.environ.get(spec.key_env)
    needs_key = name not in ("ollama", "openrouter")
    if needs_key and not key:
        return suggested, f"Add your {spec.label} key to load its full model list; showing common models."
    try:
        found = sorted(set(_fetch_models(name, key, timeout)))
    except (*_CAUGHT, KeyError, TypeError) as exc:
        return suggested, f"Could not load the live {spec.label} list ({str(exc)[:120]}); showing common models."
    if not found:
        return suggested, f"{spec.label} returned no models; showing common ones."
    return found, ""


def _call(name: str, prompt: str, key: str | None, model: str | None) -> str:
    """Dispatch by provider name; module-level lookups so each backend can be replaced independently."""
    extra = {"models": model} if model else {}
    kind = PROVIDERS[name].kind
    if kind == "gemini":
        return call_gemini(prompt, key, **extra)
    if kind == "anthropic":
        return call_anthropic(prompt, key, **extra)
    if kind == "ollama":
        return call_ollama(prompt, key, **extra)
    return call_openai_compatible(name, prompt, key, **extra)


def has_key(name: str, keys: dict[str, str] | None = None) -> bool:
    return bool((keys or {}).get(name) or os.environ.get(PROVIDERS[name].key_env))


def build_prompt(alert: dict) -> str:
    return (
        "You are a data-quality analyst for a real-time transactions pipeline. "
        "Explain in 3 short sentences why this anomaly alert may have fired and what to check next.\n"
        f"Alert: {json.dumps(alert, default=str)}"
    )


def explain_alert(
    alert: dict,
    api_key: str | None = None,
    ollama_key: str | None = None,
    *,
    provider: str | None = None,
    keys: dict[str, str] | None = None,
    models: dict[str, str] | None = None,
) -> tuple[str, str]:
    """Return (explanation, provider that answered); provider is 'none' for the rule-based summary. Never raises.

    `api_key` / `ollama_key` are kept for older callers and map to the Gemini and Ollama keys.
    """
    keys = {k: v for k, v in (keys or {}).items() if v}
    if api_key:
        keys.setdefault("gemini", api_key)
    if ollama_key:
        keys.setdefault("ollama", ollama_key)
    models = {k: v for k, v in (models or {}).items() if v}
    choice = (provider or os.environ.get("LLM_PROVIDER") or AUTO).lower()
    order = [choice] if choice in PROVIDERS else PRIORITY

    prompt = build_prompt(alert)
    errors = []
    for name in order:
        try:
            return _call(name, prompt, keys.get(name), models.get(name)), name
        except MissingKey:
            continue
        except _CAUGHT as exc:
            errors.append(f"{PROVIDERS[name].label}: {exc}")
    if errors:
        reason = "LLM errors: " + " | ".join(errors)
    elif choice in PROVIDERS:
        reason = f"No {PROVIDERS[choice].label} key set (add it in the sidebar or {PROVIDERS[choice].key_env})."
    else:
        reason = "No LLM key set (add one in the sidebar), and Ollama is not running."
    fallback = (
        f"Rule-based summary (no LLM answered): {alert.get('alert_reason', 'anomaly')} in "
        f"{alert.get('category', '?')} - user {alert.get('user_id', '?')} amount {alert.get('amount')} "
        f"vs category baseline average {alert.get('baseline_avg')} (z={alert.get('z_score')}). {reason}"
    )
    return fallback, "none"


def check_provider(name: str, key: str | None = None, model: str | None = None) -> tuple[bool, str]:
    """One tiny request to confirm a key and model work. Returns (ok, message) with the provider's own error."""
    if name not in PROVIDERS:
        return False, f"Unknown provider: {name}"
    try:
        reply = _call(name, "Reply with the single word OK.", key, model)
    except _CAUGHT as exc:
        return False, str(exc)
    return True, reply[:80]
