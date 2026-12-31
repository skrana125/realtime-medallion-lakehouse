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


def page_css() -> str:
    return f"<style>{HERO_CSS}{CARD_CSS}</style>"


def hero_html(title: str, subtitle: str, chips: list[str]) -> str:
    pills = "".join(f'<span class="ml-chip">{c}</span>' for c in chips)
    return (
        '<div class="ml-hero">'
        '<div class="ml-eyebrow">Streaming data platform</div>'
        f"<h1>{title}</h1><p>{subtitle}</p>"
        f'<div class="ml-chips"><span class="ml-chip"><span class="ml-dot"></span>Live</span>{pills}</div>'
        "</div>"
    )
