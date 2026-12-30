"""ECharts option builders for the dashboard. Pure functions: data in, option dict out (no Streamlit)."""

import pandas as pd

SEVERITY_COLORS = {"high": "#DC2626", "medium": "#D97706", "low": "#64748B"}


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
            "xAxis": {"type": "category", "axisLabel": {"hideOverlap": True}},
            "yAxis": {"type": "value", "minInterval": 1},
            "series": [{"type": "line", "smooth": True, "showSymbol": False, "areaStyle": {"opacity": 0.2}}],
        }
    )


def histogram_option(hist: pd.DataFrame, threshold: float | None, unit: str = "") -> dict:
    """Amount distribution (log-spaced bins when the range is wide) with the absolute alert limit marked."""
    labels = [f"{b:,.4g}" for b in hist["bin_start"]]
    data = pd.DataFrame({"amount": labels, "events": hist["count"]})
    series: dict = {"type": "bar", "encode": {"x": "amount", "y": "events"}}
    if threshold is not None and len(hist) and hist["bin_start"].min() <= threshold <= hist["bin_end"].max():
        idx = int(((hist["bin_end"] >= threshold) & (hist["bin_start"] <= threshold)).idxmax())
        series["markLine"] = {
            "symbol": "none",
            "label": {"formatter": f"alert limit {threshold:,.4g}{(' ' + unit) if unit else ''}"},
            "data": [{"xAxis": labels[idx]}],
        }
    return _base(
        {
            "tooltip": {"trigger": "axis", "valueFormatter": "%,d"},
            "dataset": {"source": data},
            "xAxis": {"type": "category", "name": unit, "axisLabel": {"hideOverlap": True}},
            "yAxis": {"type": "value", "minInterval": 1},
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
            "xAxis": {"type": "category", "axisLabel": {"hideOverlap": True}},
            "yAxis": {"type": "value", "minInterval": 1},
            "series": [{"type": "bar", "itemStyle": {"color": SEVERITY_COLORS["high"]}}],
        }
    )


def category_option(df: pd.DataFrame, top: int = 12) -> dict:
    """Events per category, horizontal bars, busiest at the top."""
    shown = df.head(top).iloc[::-1]
    return _base(
        {
            "tooltip": {"trigger": "axis", "axisPointer": {"type": "shadow"}, "valueFormatter": "%,d"},
            "dataset": {"source": shown[["category", "events"]]},
            "xAxis": {"type": "value"},
            "yAxis": {"type": "category"},
            "series": [{"type": "bar", "encode": {"x": "events", "y": "category"}}],
        }
    )


def category_height(n_categories: int, top: int = 12) -> int:
    """Pixel height for the horizontal bar chart: about 26 px per bar plus room for the axis."""
    return 60 + 26 * min(max(n_categories, 1), top)


def severity_counts(df: pd.DataFrame) -> dict[str, int]:
    counts = df["severity"].value_counts().to_dict() if not df.empty else {}
    return {s: int(counts.get(s, 0)) for s in ("high", "medium", "low")}
