"""ECharts option builders for the dashboard. Pure functions: data in, option dict out (no Streamlit)."""

import pandas as pd

SEVERITY_COLORS = {"high": "#E11D48", "medium": "#F59E0B", "low": "#64748B"}
ACCENT = "#6366F1"
ACCENT_SOFT = "#38BDF8"


def _gradient(top: str, bottom: str, vertical: bool = True) -> dict:
    """A linear ECharts gradient, used so fills fade out instead of sitting as flat blocks."""
    return {
        "type": "linear",
        "x": 0,
        "y": 0,
        "x2": 0 if vertical else 1,
        "y2": 1 if vertical else 0,
        "colorStops": [{"offset": 0, "color": top}, {"offset": 1, "color": bottom}],
    }


AXIS_STYLE = {
    "xAxis": {"axisLine": {"show": False}, "axisTick": {"show": False}},
    "yAxis": {"splitLine": {"lineStyle": {"type": "dashed", "opacity": 0.35}}},
}


def _base(extra: dict | None = None) -> dict:
    option = {
        "grid": {"left": 8, "right": 16, "top": 24, "bottom": 8, "containLabel": True},
        "animation": False,  # these charts refresh on a timer; replaying the entry animation each time is noise
    }
    option.update(extra or {})
    return option


def throughput_option(df: pd.DataFrame, unit_label: str = "events") -> dict:
    """Events per minute as an area line."""
    data = pd.DataFrame({"minute": df["minute"].dt.strftime("%Y-%m-%d %H:%M"), unit_label: df["events"]})
    return _base(
        {
            "tooltip": {"trigger": "axis", "valueFormatter": "%,d"},
            "dataset": {"source": data},
            "xAxis": {"type": "category", "axisLabel": {"hideOverlap": True}, **AXIS_STYLE["xAxis"]},
            "yAxis": {"type": "value", "minInterval": 1, **AXIS_STYLE["yAxis"]},
            "series": [
                {
                    "type": "line",
                    "smooth": True,
                    "showSymbol": False,
                    "lineStyle": {"width": 3, "color": ACCENT},
                    "itemStyle": {"color": ACCENT},
                    "areaStyle": {"color": _gradient("rgba(99,102,241,.45)", "rgba(99,102,241,0)")},
                }
            ],
        }
    )


def histogram_option(hist: pd.DataFrame, threshold: float | None, unit: str = "") -> dict:
    """Amount distribution (log-spaced bins when the range is wide) with the absolute alert limit marked."""
    labels = [f"{b:,.4g}" for b in hist["bin_start"]]
    data = pd.DataFrame({"amount": labels, "events": hist["count"]})
    series: dict = {
        "type": "bar",
        "encode": {"x": "amount", "y": "events"},
        "barCategoryGap": "18%",
        "itemStyle": {"borderRadius": [6, 6, 0, 0], "color": _gradient(ACCENT, ACCENT_SOFT)},
    }
    if threshold is not None and len(hist) and hist["bin_start"].min() <= threshold <= hist["bin_end"].max():
        idx = int(((hist["bin_end"] >= threshold) & (hist["bin_start"] <= threshold)).idxmax())
        series["markLine"] = {
            "symbol": "none",
            "lineStyle": {"color": SEVERITY_COLORS["high"], "type": "dashed", "width": 2},
            "label": {"formatter": f"alert limit {threshold:,.4g}{(' ' + unit) if unit else ''}"},
            "data": [{"xAxis": labels[idx]}],
        }
    return _base(
        {
            "tooltip": {"trigger": "axis", "valueFormatter": "%,d"},
            "dataset": {"source": data},
            "xAxis": {"type": "category", "name": unit, "axisLabel": {"hideOverlap": True}, **AXIS_STYLE["xAxis"]},
            "yAxis": {"type": "value", "minInterval": 1, **AXIS_STYLE["yAxis"]},
            "series": [series],
        }
    )


def alerts_option(df: pd.DataFrame) -> dict:
    """Alerts per minute as bars."""
    data = pd.DataFrame({"minute": df["minute"].dt.strftime("%H:%M"), "alerts": df["alerts"]})
    return _base(
        {
            "tooltip": {"trigger": "axis"},
            "dataset": {"source": data},
            "xAxis": {"type": "category", "axisLabel": {"hideOverlap": True}, **AXIS_STYLE["xAxis"]},
            "yAxis": {"type": "value", "minInterval": 1, **AXIS_STYLE["yAxis"]},
            "series": [
                {
                    "type": "bar",
                    "barCategoryGap": "30%",
                    "itemStyle": {
                        "borderRadius": [6, 6, 0, 0],
                        "color": _gradient(SEVERITY_COLORS["high"], "#FB923C"),
                    },
                }
            ],
        }
    )


def category_option(df: pd.DataFrame, top: int = 12) -> dict:
    """Events per category, horizontal bars, busiest at the top."""
    shown = df.head(top).iloc[::-1]
    return _base(
        {
            "tooltip": {"trigger": "axis", "axisPointer": {"type": "shadow"}, "valueFormatter": "%,d"},
            "dataset": {"source": shown[["category", "events"]]},
            "xAxis": {"type": "value", "splitLine": {"lineStyle": {"type": "dashed", "opacity": 0.35}}},
            "yAxis": {"type": "category", "axisLine": {"show": False}, "axisTick": {"show": False}},
            "series": [
                {
                    "type": "bar",
                    "encode": {"x": "events", "y": "category"},
                    "barCategoryGap": "35%",
                    "itemStyle": {
                        "borderRadius": [0, 8, 8, 0],
                        "color": _gradient(ACCENT, ACCENT_SOFT, vertical=False),
                    },
                }
            ],
        }
    )


def category_height(n_categories: int, top: int = 12) -> int:
    """Pixel height for the horizontal bar chart: about 26 px per bar plus room for the axis."""
    return 60 + 26 * min(max(n_categories, 1), top)


def severity_counts(df: pd.DataFrame) -> dict[str, int]:
    counts = df["severity"].value_counts().to_dict() if not df.empty else {}
    return {s: int(counts.get(s, 0)) for s in ("high", "medium", "low")}
