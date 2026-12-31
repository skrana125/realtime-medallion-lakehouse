# ruff: noqa: E501
"""Visual polish for the dashboard: a hero header and soft card styling. Pure functions returning HTML strings.

Colours, fonts and radii live in .streamlit/config.toml; this file only adds what a theme cannot express (a gradient
banner, card shadows and hover lift). It never changes behaviour, only appearance.
"""

HERO_CSS = """
.ml-hero {
  position: relative; overflow: hidden; border-radius: 18px; padding: 26px 30px; color: #fff;
  background: radial-gradient(900px 260px at 100% 0%, rgba(167,139,250,.55), transparent 60%),
              radial-gradient(700px 240px at 0% 100%, rgba(56,189,248,.35), transparent 60%),
              linear-gradient(120deg, #312E81 0%, #4F46E5 55%, #7C3AED 100%);
  box-shadow: 0 12px 32px -12px rgba(79,70,229,.55);
  font-family: inherit;
}
.ml-hero::after {
  content: ""; position: absolute; inset: 0; pointer-events: none; opacity: .35;
  background-image: radial-gradient(rgba(255,255,255,.35) 1px, transparent 1px); background-size: 22px 22px;
  mask-image: linear-gradient(100deg, transparent 35%, #000 100%);
  -webkit-mask-image: linear-gradient(100deg, transparent 35%, #000 100%);
}
.ml-hero > * { position: relative; z-index: 1; }
.ml-hero .ml-eyebrow { font-size: 12px; letter-spacing: .14em; text-transform: uppercase; opacity: .8; font-weight: 600; }
.ml-hero h1 { margin: 6px 0 4px 0; padding: 0; font-size: 32px; line-height: 1.15; font-weight: 750; color: #fff; letter-spacing: -.02em; }
.ml-hero p { margin: 0; font-size: 14.5px; opacity: .86; max-width: 62ch; }
.ml-chips { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 16px; }
.ml-chip {
  display: inline-flex; align-items: center; gap: 7px; padding: 5px 12px; border-radius: 999px;
  font-size: 12.5px; font-weight: 600; background: rgba(255,255,255,.14); border: 1px solid rgba(255,255,255,.22);
  backdrop-filter: blur(6px); -webkit-backdrop-filter: blur(6px);
}
.ml-dot { width: 7px; height: 7px; border-radius: 50%; background: #34D399; box-shadow: 0 0 0 0 rgba(52,211,153,.7); animation: ml-pulse 2s infinite; }
@keyframes ml-pulse { 70% { box-shadow: 0 0 0 7px rgba(52,211,153,0); } 100% { box-shadow: 0 0 0 0 rgba(52,211,153,0); } }
@media (prefers-reduced-motion: reduce) { .ml-dot { animation: none; } }
"""

# Surfaces and borders are derived from the text colour (currentColor), so the same rules look right in light and
# dark without having to know which theme is active.
CARD_CSS = """
[data-testid="stCard"], [data-testid="stMetric"] {
  background: color-mix(in srgb, currentColor 4%, transparent);
  box-shadow: 0 1px 2px rgba(0,0,0,.06), 0 10px 24px -14px rgba(0,0,0,.35);
  border-radius: 14px;
  transition: transform .18s ease, box-shadow .18s ease, border-color .18s ease;
}
[data-testid="stCard"]:hover, [data-testid="stMetric"]:hover {
  transform: translateY(-2px);
  box-shadow: 0 2px 4px rgba(0,0,0,.08), 0 16px 30px -14px rgba(99,102,241,.55);
  border-color: rgba(99,102,241,.55);
}
[data-testid="stMetricLabel"] { text-transform: uppercase; letter-spacing: .06em; font-size: 11.5px; opacity: .8; }
[data-testid="stMetricValue"] { letter-spacing: -.02em; }
[data-testid="stTabs"] [role="tab"] { font-weight: 600; padding-left: 14px; padding-right: 14px; }
[data-testid="stSidebar"] [data-testid="stCard"] { box-shadow: none; }
[data-testid="stSidebar"] [data-testid="stCard"]:hover { transform: none; box-shadow: none; }
@media (prefers-reduced-motion: reduce) {
  [data-testid="stCard"], [data-testid="stMetric"] { transition: none; }
  [data-testid="stCard"]:hover, [data-testid="stMetric"]:hover { transform: none; }
}
"""


SIDEBAR_CSS = """
[data-testid="stSidebar"] > div:first-child {
  background-image: radial-gradient(420px 220px at 0% 0%, rgba(99,102,241,.18), transparent 70%),
                    radial-gradient(360px 240px at 100% 100%, rgba(56,189,248,.10), transparent 70%);
}
.sb-brand { display: flex; align-items: center; gap: 12px; padding: 2px 2px 14px 2px; }
.sb-logo {
  width: 40px; height: 40px; border-radius: 12px; display: grid; place-items: center; flex: none;
  background: linear-gradient(135deg, #4F46E5, #7C3AED 60%, #38BDF8);
  box-shadow: 0 8px 18px -8px rgba(99,102,241,.8);
}
.sb-brand b { display: block; font-size: 15px; letter-spacing: -.01em; line-height: 1.2; }
.sb-brand span { display: block; font-size: 12px; opacity: .65; }
.sb-section { font-size: 11px; letter-spacing: .1em; text-transform: uppercase; font-weight: 700; opacity: .6; margin: 4px 2px 8px; }
.sb-source { font-size: 12.5px; opacity: .75; margin: -4px 2px 10px; }
.sb-summary { display: flex; align-items: center; justify-content: space-between; font-size: 12.5px; margin: 0 2px 8px; }
.sb-pill { padding: 2px 10px; border-radius: 999px; font-weight: 650; font-size: 11.5px; }
.sb-pill.ok { background: rgba(16,185,129,.16); color: #10B981; }
.sb-pill.part { background: rgba(245,158,11,.18); color: #F59E0B; }
.sb-pill.off { background: rgba(148,163,184,.2); color: #94A3B8; }
.sb-bar { height: 5px; border-radius: 99px; background: rgba(148,163,184,.25); overflow: hidden; margin: 0 2px 12px; }
.sb-bar > i { display: block; height: 100%; border-radius: 99px; background: linear-gradient(90deg, #6366F1, #38BDF8); }
.sb-rows { display: grid; gap: 6px; margin-bottom: 12px; }
.sb-row {
  display: flex; align-items: center; gap: 10px; padding: 9px 12px; border-radius: 12px; font-size: 13.5px;
  background: color-mix(in srgb, currentColor 5%, transparent); border: 1px solid color-mix(in srgb, currentColor 10%, transparent);
}
.sb-row b { font-weight: 650; text-transform: capitalize; }
.sb-row em { margin-left: auto; font-style: normal; font-size: 12px; opacity: .7; }
.sb-dot { width: 9px; height: 9px; border-radius: 50%; background: #94A3B8; flex: none; }
.sb-row.on .sb-dot { background: #10B981; animation: ml-pulse 2s infinite; box-shadow: 0 0 0 0 rgba(16,185,129,.6); }
.sb-row.on { border-color: rgba(16,185,129,.35); }
[data-testid="stSidebar"] button[data-testid="stBaseButton-primary"] {
  background: linear-gradient(135deg, #4F46E5, #7C3AED); border: 0; color: #fff; font-weight: 650;
  box-shadow: 0 8px 18px -8px rgba(99,102,241,.9);
}
[data-testid="stSidebar"] button[data-testid="stBaseButton-primary"]:hover:not(:disabled) { filter: brightness(1.1); }
[data-testid="stSidebar"] button[data-testid="stBaseButton-primary"]:disabled { opacity: .45; box-shadow: none; }
[data-testid="stSidebar"] button[data-testid="stBaseButton-secondary"] { font-weight: 600; }
[data-testid="stSidebar"] [data-testid="stExpander"] details {
  border-radius: 14px; background: color-mix(in srgb, currentColor 4%, transparent);
}
[data-testid="stSidebar"] [data-testid="stExpander"] summary { font-weight: 650; padding-top: 12px; padding-bottom: 12px; }
[data-testid="stSidebar"] [data-testid="stAlert"] { border-radius: 12px; }
@media (prefers-reduced-motion: reduce) { .sb-row.on .sb-dot { animation: none; } }
"""


def page_css() -> str:
    return f"<style>{HERO_CSS}{CARD_CSS}{SIDEBAR_CSS}</style>"


_LOGO = (
    '<svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="2" '
    'stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="8" ry="3"/>'
    '<path d="M4 5v6c0 1.7 3.6 3 8 3s8-1.3 8-3V5"/><path d="M4 11v6c0 1.7 3.6 3 8 3s8-1.3 8-3v-6"/></svg>'
)


def sidebar_brand_html() -> str:
    return (
        f'<div class="sb-brand"><div class="sb-logo">{_LOGO}</div>'
        "<div><b>Medallion lakehouse</b><span>Kafka &middot; Spark &middot; Delta</span></div></div>"
    )


def pipeline_status_html(label: str, rows: list[tuple[str, bool, str]]) -> str:
    """Status tiles for the pipeline processes. rows: (name, running, uptime text)."""
    up = sum(1 for _, running, _ in rows if running)
    total = len(rows)
    state, text = ("ok", "Running") if up == total else ("part", "Partly running") if up else ("off", "Stopped")
    tiles = "".join(
        f'<div class="sb-row {"on" if running else "off"}"><span class="sb-dot"></span><b>{name}</b>'
        f"<em>{('up ' + uptime) if running else 'stopped'}</em></div>"
        for name, running, uptime in rows
    )
    return (
        '<div class="sb-section">Pipeline</div>'
        f'<div class="sb-source">{label}</div>'
        f'<div class="sb-summary"><span>{up} of {total} processes up</span><span class="sb-pill {state}">{text}</span></div>'
        f'<div class="sb-bar"><i style="width:{100 * up // max(total, 1)}%"></i></div>'
        f'<div class="sb-rows">{tiles}</div>'
    )


def hero_html(title: str, subtitle: str, chips: list[str]) -> str:
    pills = "".join(f'<span class="ml-chip">{c}</span>' for c in chips)
    return (
        '<div class="ml-hero">'
        '<div class="ml-eyebrow">Streaming data platform</div>'
        f"<h1>{title}</h1><p>{subtitle}</p>"
        f'<div class="ml-chips"><span class="ml-chip"><span class="ml-dot"></span>Live</span>{pills}</div>'
        "</div>"
    )
