"""Streamlit UI for the medallion pipeline. Start with: streamlit run src/dashboard.py

Pick a data source at the top (synthetic, upload, or one of six real-time public feeds). Each one is an isolated
pipeline (own Kafka topic, Delta tables, checkpoints, logs and validation), so sources never mix. The page shows
live health first (KPIs, charts, alerts) and keeps the controls for sending data in their own tab.
"""

import html
import json
import os
import subprocess
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

import dashboard_charts as charts
import dashboard_data as data
import dashboard_style as style
import ingest
import llm
import process_control as pc
import validation
from config import BASE_DIR, GROUPS, KAFKA_BOOTSTRAP_SERVERS, LIVE_SOURCES, MODES, ensure_topic, mode_dir, table_paths

REFRESH = "5s"

st.set_page_config(page_title="Medallion lakehouse", page_icon=":material/stacked_bar_chart:", layout="wide")


@st.cache_data(ttl=600, show_spinner=False)
def cached_models(provider: str, key: str | None) -> tuple[list[str], str]:
    """The provider's model list, cached for ten minutes so reruns do not call its API every time."""
    return llm.list_models(provider, key)


DEFAULT_MODEL = "__default__"
CUSTOM_MODEL = "__custom__"


@st.cache_resource(show_spinner="Starting Spark session for validation ...")
def get_spark():
    import config

    return config.build_spark_session("LakehouseDashboard")


# ------------------------------------------------------------------------------------------ source selection
def _label(key: str) -> str:
    return LIVE_SOURCES[key]["label"]


st.html(style.page_css())
hero_slot = st.empty()

pick_group, pick_feed = st.columns([3, 2], vertical_alignment="bottom")
group = pick_group.segmented_control(
    "Data source",
    list(GROUPS),
    default="synthetic",
    required=True,
    format_func=GROUPS.get,
    key="group",
    bind="query-params",
)
if group == "live":
    source = pick_feed.selectbox(
        "Real-time feed", list(LIVE_SOURCES), format_func=_label, key="feed", bind="query-params"
    )
    mode = f"live_{source}"
else:
    mode = group
cfg = MODES[mode]
paths = table_paths(mode_dir(mode))
unit = cfg["unit"]
hero_slot.html(
    style.hero_html(
        "Real-time medallion lakehouse",
        html.escape(cfg["blurb"]),
        [
            f"Source: {html.escape(cfg['label'])}",
            f"Topic: {html.escape(cfg['topic'])}",
            "Bronze &rarr; Silver &rarr; Gold",
        ],
    )
)

alive = pc.alive_pids()
statuses = pc.pipeline_status(mode, alive)
feed_option_key = f"option_{cfg.get('source', mode)}"


def current_feed_option() -> str:
    spec = LIVE_SOURCES.get(cfg.get("source", ""), {})
    option_spec = spec.get("option")
    if not option_spec:
        return ""
    return str(st.session_state.get(feed_option_key, option_spec.get("default", "")))


# ------------------------------------------------------------------------------------------ sidebar
@st.fragment(run_every=REFRESH)
def pipeline_panel() -> None:
    """Process status, Start and Stop. A fragment, so the badges stay current without rerunning the page."""
    alive_now = pc.alive_pids()
    current = pc.pipeline_status(mode, alive_now)
    up = all(s.running for s in current)
    partial = any(s.running for s in current) and not up

    with st.card("Pipeline", icon=":material/account_tree:", caption=cfg["label"]):
        for s in current:
            with st.container(horizontal=True, vertical_alignment="center"):
                if s.running:
                    st.badge(s.name, icon=":material/check_circle:", color="green")
                    st.caption(f"up {pc.format_duration(s.uptime_s)}")
                else:
                    st.badge(s.name, icon=":material/stop_circle:", color="gray")
                    st.caption("stopped")
        if not pc.kafka_reachable():
            st.error(f"Kafka is not reachable at {KAFKA_BOOTSTRAP_SERVERS}.", icon=":material/error:")
        start, stop = st.columns(2)
        if start.button(
            "Start",
            type="primary",
            icon=":material/play_arrow:",
            width="stretch",
            disabled=up,
            help="Starts Bronze, Silver and Gold" + (" and the live feed" if group == "live" else ""),
        ):
            pc.start_pipeline(mode, current_feed_option(), alive_now)
            st.rerun()
        if stop.button("Stop", icon=":material/stop:", width="stretch", disabled=not any(s.running for s in current)):
            pc.stop_pipeline(mode)
            st.rerun()
        if partial:
            st.caption("Some processes are stopped. Start launches only the missing ones.")

    others = [MODES[m]["label"] for m in pc.running_modes(alive_now) if m != mode]
    if others:
        st.warning("Also running: " + ", ".join(others), icon=":material/memory:")
        st.caption("Each pipeline runs three Spark JVMs (about 1 GB each).")


with st.sidebar:
    pipeline_panel()
    with st.expander("Connection", icon=":material/settings_ethernet:"):
        st.caption("Kafka")
        st.code(KAFKA_BOOTSTRAP_SERVERS, language=None)
        st.caption("Topic")
        st.code(cfg["topic"], language=None)
        st.caption("Data folder")
        st.code(str(mode_dir(mode)), language=None)
        st.caption("Alert thresholds")
        st.code(cfg["profile"], language=None)


# ------------------------------------------------------------------------------------------ AI settings
def ai_settings() -> None:
    """Provider, key and model for alert explanations, in a popover next to where they are used."""
    with st.popover("AI settings", icon=":material/tune:"):
        st.caption("Pick the model provider used to explain alerts. Keys stay in this browser session only.")
        llm_keys: dict[str, str] = st.session_state.setdefault("llm_keys", {})
        llm_models: dict[str, str] = st.session_state.setdefault("llm_models", {})
        use = st.selectbox(
            "Provider",
            [llm.AUTO, *llm.PRIORITY],
            format_func=lambda n: "Auto (first one with a key)" if n == llm.AUTO else llm.PROVIDERS[n].label,
            key="llm_provider",
        )
        setup = (
            use
            if use != llm.AUTO
            else st.selectbox(
                "Set key for", llm.PRIORITY, format_func=lambda n: llm.PROVIDERS[n].label, key="llm_setup"
            )
        )
        spec = llm.PROVIDERS[setup]
        llm_keys[setup] = st.text_input(
            spec.key_env,
            value=llm_keys.get(setup, ""),
            type="password",
            key=f"llm_key_{setup}",
            help="Ollama needs no key when it runs locally." if setup == "ollama" else None,
        )
        models, models_note = cached_models(setup, llm_keys.get(setup) or None)
        default_label = (
            "Provider default (" + (os.environ.get(spec.model_env) or spec.default_model).split(",")[0] + ")"
        )
        saved = llm_models.get(setup, "")
        choices = [DEFAULT_MODEL, *models, CUSTOM_MODEL]
        if saved and saved not in models:
            choices.insert(1, saved)
        picked = st.selectbox(
            "Model",
            choices,
            index=choices.index(saved) if saved in choices else 0,
            format_func=lambda m: (
                default_label if m == DEFAULT_MODEL else "Custom model name ..." if m == CUSTOM_MODEL else m
            ),
            key=f"llm_model_{setup}",
            help="Models come from the provider itself once its key is set. Pick the custom entry to type any name.",
        )
        if picked == CUSTOM_MODEL:
            picked = st.text_input("Custom model name", value=saved, key=f"llm_custom_{setup}").strip()
        llm_models[setup] = "" if picked == DEFAULT_MODEL else picked
        if models_note:
            st.caption(models_note)
        ready = [llm.PROVIDERS[n].label for n in llm.PRIORITY if llm.has_key(n, llm_keys)]
        st.caption("Keys set: " + (", ".join(ready) if ready else "none"))
        reload_col, test_col = st.columns(2)
        if reload_col.button("Reload models", icon=":material/refresh:", width="stretch"):
            cached_models.clear()
            st.rerun()
        if test_col.button("Test", icon=":material/network_check:", width="stretch", help="Send one tiny request"):
            with st.spinner(f"Asking {spec.label} ..."):
                ok, detail = llm.check_provider(setup, llm_keys.get(setup) or None, llm_models.get(setup) or None)
            if ok:
                st.success(f"{spec.label} works: {detail}", icon=":material/check_circle:")
            else:
                st.error(f"{spec.label}: {detail}", icon=":material/error:")


# ------------------------------------------------------------------------------------------ live health
HEALTH_STYLE = {
    "ok": ("green", ":material/check_circle:"),
    "info": ("blue", ":material/hourglass_top:"),
    "warning": ("orange", ":material/warning:"),
    "error": ("red", ":material/error:"),
    "idle": ("gray", ":material/pause_circle:"),
}


# Reads are cached by the table's Delta version, so an idle table costs nothing per refresh and the cards do not
# flicker; a new commit changes the version and the next refresh reads fresh data.
@st.cache_data(show_spinner=False, max_entries=16)
def cached_counts(table_state: tuple) -> data.LayerCounts:
    """`table_state` is ((layer, path, version), ...), so two pipelines never share a cached result."""
    return data.layer_counts({layer: path for layer, path, _ in table_state})


@st.cache_data(show_spinner=False, max_entries=16)
def cached_recent(path: str, version: int | None, minutes: int):
    return data.read_recent(path, ["ingest_ts", "amount", "category"], minutes=minutes)


@st.cache_data(show_spinner=False, max_entries=16)
def cached_tail(path: str, version: int | None, rows: int):
    return data.read_table(path, tail_rows=rows)


def _table_state() -> tuple:
    return tuple((layer, paths[layer], data.table_version(paths[layer])) for layer in data.LAYERS)


def _threshold() -> float:
    import config

    return config.profile_thresholds(cfg["profile"])["amount_abs"]


def _unit_suffix() -> str:
    return f", in {unit}" if unit else ""


def _lag_value(k: data.Kpis) -> tuple[str, str | None]:
    """Headline and detail for the lag metric: "Caught up" or how many batches behind."""
    if k.bronze_to_silver_lag is None and k.silver_to_gold_lag is None:
        return "n/a", None
    silver, gold = k.bronze_to_silver_lag or 0, k.silver_to_gold_lag or 0
    total = silver + gold
    value = "Caught up" if total == 0 else f"{total} behind"
    return value, f"Silver {silver} · Gold {gold}"


def _empty_state() -> None:
    steps = {
        "synthetic": ("Generate events", "Open Data input and press Generate and send."),
        "upload": ("Upload a file", "Open Data input, map your columns and send."),
        "live": ("Feed starts itself", "The live feed starts together with the streams."),
    }[group]
    with st.grid(3, gap="small"):
        for icon, title, text in (
            (
                ":material/play_circle:",
                "Start the pipeline",
                "Press Start in the sidebar. Spark needs a minute or two.",
            ),
            (":material/send:", *steps),
            (":material/monitoring:", "Watch it live", "This page fills in and refreshes by itself."),
        ):
            with st.container(border=True):
                st.markdown(f"##### {icon} {title}")
                st.caption(text)


@st.fragment(run_every=REFRESH)
def live_overview() -> None:
    """Health banner, KPI wall and charts; refreshes by itself without rerunning the rest of the page."""
    counts = cached_counts(_table_state())
    alive_now = pc.alive_pids()
    current = pc.pipeline_status(mode, alive_now)
    newest = data.newest_timestamp(paths["silver"]) if counts.has_data else None
    age = data.freshness_seconds(newest)
    lag = data.stream_lag(mode_dir(mode), paths) if counts.has_data else {}
    health = data.pipeline_health(
        kafka_ok=pc.kafka_reachable(),
        running=sum(s.running for s in current),
        total=len(current),
        has_data=counts.has_data,
        age_s=age,
        lag_total=sum(v or 0 for v in lag.values()),
        expects_stream=group == "live",
    )
    color, icon = HEALTH_STYLE[health.level]
    with st.container(border=True, horizontal=True, vertical_alignment="center"):
        st.badge(health.title, icon=icon, color=color)
        st.caption(health.detail)
        st.space("stretch")
        st.caption(f"Updated {datetime.now():%H:%M:%S}")

    if not counts.has_data:
        _empty_state()
        return

    recent = cached_recent(paths["silver"], data.table_version(paths["silver"]), 30)
    throughput = data.throughput_series(recent)
    alerts_df = data.prepare_alerts(
        cached_tail(paths["alerts"], data.table_version(paths["alerts"]), 5000), _threshold()
    )
    per_minute = data.alerts_per_minute(alerts_df)
    kpis = data.compute_kpis(counts, lag, throughput, counts.alerts, age)
    lag_value, lag_detail = _lag_value(kpis)
    quiet = age is not None and age > data.STALE_AFTER_S
    recent_n = 0 if recent is None else recent.num_rows

    with st.grid("auto", min_column_width=220, gap="small"):
        st.metric(
            "Events per second",
            "n/a" if kpis.events_per_sec is None else f"{kpis.events_per_sec:.1f}",
            icon=":material/speed:",
            border=True,
            height="stretch",
            chart_data=throughput["events"].tolist() if len(throughput) > 1 else None,
            chart_type="area",
            help="Average over the last complete minutes (by ingest time).",
        )
        st.metric(
            "Latest event",
            data.humanize_age(kpis.last_event_age_s),
            delta="No new events" if quiet else None,
            delta_color="orange",
            delta_arrow="off",
            icon=":material/schedule:",
            border=True,
            height="stretch",
            help="Time since the newest event reached Silver.",
        )
        st.metric(
            "Pipeline lag",
            lag_value,
            delta=lag_detail,
            delta_color="off",
            delta_arrow="off",
            icon=":material/sync:",
            border=True,
            height="stretch",
            help="Delta versions each stage still has to consume from the stage before it. 0 means caught up.",
        )
        st.metric(
            "Quarantined",
            "n/a" if kpis.quarantine_pct is None else f"{kpis.quarantine_pct:.2f}%",
            icon=":material/shield:",
            border=True,
            height="stretch",
            help="Share of received records that failed validation and went to the quarantine table.",
        )
        st.metric(
            "Alerts",
            f"{counts.alerts or 0:,}",
            icon=":material/notifications_active:",
            border=True,
            height="stretch",
            chart_data=per_minute["alerts"].tolist() if len(per_minute) > 1 else None,
            chart_type="bar",
            help="Alerts recorded in the Gold alerts table.",
        )
        st.metric(
            "Silver events",
            f"{counts.silver or 0:,}",
            delta=f"{recent_n:,} in 30 min" if recent_n else None,
            icon=":material/database:",
            border=True,
            height="stretch",
            help="Clean, de-duplicated events in the Silver table.",
        )

    left, right = st.columns(2)
    with left.card("Throughput", icon=":material/speed:", caption="Events per minute, last 30 min"):
        if throughput.empty:
            st.caption("No events in the last 30 minutes.")
        else:
            st.echarts_chart(
                charts.throughput_option(throughput),
                height=240,
                alt="Events per minute over the last 30 minutes",
            )
    with right.card("Amount distribution", icon=":material/bar_chart:", caption=f"Recent events{_unit_suffix()}"):
        if recent is None or recent.num_rows == 0:
            st.caption("No recent events.")
        else:
            hist = data.amount_histogram(recent.column("amount").to_pandas())
            st.echarts_chart(
                charts.histogram_option(hist, _threshold(), unit),
                height=240,
                alt="Distribution of recent event amounts with the alert limit marked",
            )

    left, right = st.columns(2)
    with left.card("Alerts per minute", icon=":material/notifications_active:", caption="Last 60 min"):
        if per_minute.empty:
            st.caption("No alerts yet.")
        else:
            st.echarts_chart(charts.alerts_option(per_minute), height=240, alt="Alerts per minute")
    with right.card("Busiest categories", icon=":material/category:", caption="Events in the last 60 min"):
        summary = data.category_summary(cached_tail(paths["metrics"], data.table_version(paths["metrics"]), 20000))
        if summary.empty:
            st.caption("No category windows yet.")
        else:
            st.echarts_chart(
                charts.category_option(summary),
                height=max(240, charts.category_height(len(summary))),
                alt="Events per category, busiest first",
            )


live_overview()

st.space("small")
tab_input, tab_alerts, tab_validate, tab_logs = st.tabs(
    [
        ":material/upload: Data input",
        ":material/notifications: Alerts",
        ":material/rule: Validation",
        ":material/terminal: Logs",
    ],
    key="tab",
    on_change="rerun",
    bind="query-params",
)


# ------------------------------------------------------------------------------------------ data input
def render_synthetic() -> None:
    with st.form("producer", border=False):
        with st.container(horizontal=True, vertical_alignment="bottom"):
            events = st.number_input("Events", 10, 100000, 500, step=100)
            rate = st.number_input("Rate (events/s, 0 = max)", 0, 50000, 200, step=50)
        a, b, c, d = st.columns(4)
        malformed = a.slider("Malformed", 0.0, 0.5, 0.02, 0.01)
        duplicate = b.slider("Duplicate", 0.0, 0.5, 0.03, 0.01)
        late = c.slider("Late", 0.0, 0.5, 0.03, 0.01)
        spike = d.slider("Spike", 0.0, 0.5, 0.05, 0.01)
        submitted = st.form_submit_button("Generate and send", type="primary", icon=":material/send:")
    if submitted:
        cmd = [pc.PY, str(pc.SRC / "producer.py"), "--events", str(events), "--rate", str(rate)]
        cmd += [
            "--malformed",
            str(malformed),
            "--duplicate",
            str(duplicate),
            "--late",
            str(late),
            "--spike",
            str(spike),
        ]
        with st.spinner("Sending ..."):
            res = subprocess.run(cmd, capture_output=True, text=True, cwd=str(BASE_DIR), env=pc.child_env("synthetic"))
        st.code((res.stdout + res.stderr).strip()[-1500:] or "(no output)")
    runs = validation._read_jsonl(mode_dir("synthetic") / "ground_truth" / "manifest.jsonl")
    if runs:
        st.caption(
            f"Generator runs: {len(runs)} | sent: {sum(r['sent'] for r in runs):,} | injected malformed: "
            f"{sum(r['malformed'] for r in runs):,}, duplicates: {sum(r['duplicate'] for r in runs):,}, "
            f"spikes: {sum(r['spikes'] for r in runs):,}. The Validation tab reconciles against these exact numbers."
        )


def render_upload() -> None:
    st.write(
        "Upload a **CSV, JSON or JSONL** file. Only `user_id` and `amount` are required; the rest is filled in "
        "when missing. The file is **validated before anything is sent**."
    )
    st.download_button("Download a sample CSV", ingest.SAMPLE_CSV, "sample_transactions.csv", "text/csv")
    uploaded = st.file_uploader("Your data file", type=["csv", "json", "jsonl", "ndjson"])
    if uploaded is not None:
        try:
            df = ingest.read_table(uploaded.name, uploaded.getvalue())
        except (ValueError, json.JSONDecodeError) as exc:
            st.error(f"Could not read the file: {exc}")
            return
        st.caption(f"{len(df):,} rows, {len(df.columns)} columns")
        st.dataframe(df.head(20), alt="First rows of the uploaded file")

        suggested = ingest.suggest_mapping(list(df.columns))
        none_option = "(not in my file)"
        options = [none_option, *df.columns]
        st.subheader("1. Map your columns", anchor=False)
        grid = st.columns(4)
        mapping = {}
        for i, fld in enumerate(ingest.ALL_FIELDS):
            default = suggested[fld] or none_option
            choice = grid[i % 4].selectbox(
                f"{fld}{' *' if fld in ingest.REQUIRED_FIELDS else ''}",
                options,
                index=options.index(default),
                key=f"map_{fld}_{uploaded.name}",
            )
            mapping[fld] = None if choice == none_option else choice

        st.subheader("2. Validation", anchor=False)
        try:
            events_to_send, report = ingest.build_events(df, mapping)
        except ValueError as exc:
            st.error(str(exc))
            return
        for w in report.warnings:
            st.info(w)
        issues = ingest.validate_upload(df, mapping, events_to_send, report)
        for issue in issues:
            {"error": st.error, "warning": st.warning, "info": st.caption}[issue.level](issue.message)
        blocked = any(i.level == "error" for i in issues)
        if not blocked:
            st.success(
                f"File is valid: {len(report.valid_ids):,} clean rows, "
                f"{report.likely_quarantined:,} will be quarantined."
            )

        st.subheader("3. Send", anchor=False)
        st.dataframe(pd.DataFrame(events_to_send[:10]), alt="Preview of the first events that will be sent")
        if st.button(f"Send {len(events_to_send):,} events", type="primary", icon=":material/send:", disabled=blocked):
            bar = st.progress(0.0)
            try:
                ensure_topic(cfg["topic"])
                sent = ingest.send_events(events_to_send, topic=cfg["topic"], progress=lambda n, t: bar.progress(n / t))
                ingest.write_upload_manifest(mode_dir("upload") / "uploads", uploaded.name, events_to_send, report)
                st.success(
                    f"Sent {sent:,} events to `{cfg['topic']}`. Press Start in the sidebar, then open Validation."
                )
            except Exception as exc:  # Kafka down, etc.
                st.error(f"Could not publish to Kafka at {KAFKA_BOOTSTRAP_SERVERS}: {exc}")

    with st.expander("Or send a single hand-typed event", icon=":material/edit:"):
        with st.form("single_event", border=False):
            user = st.text_input("user_id", "user_42")
            amt = st.number_input("amount", 0.01, 1_000_000.0, 950.0)
            cat = st.text_input("category", "gaming")
            etype = st.text_input("event_type", "purchase")
            go = st.form_submit_button("Send one event", icon=":material/send:")
        if go:
            one = pd.DataFrame([{"user_id": user, "amount": str(amt), "category": cat, "event_type": etype}])
            evts, rep = ingest.build_events(one, ingest.suggest_mapping(list(one.columns)))
            try:
                ingest.send_events(evts, topic=cfg["topic"])
                ingest.write_upload_manifest(mode_dir("upload") / "uploads", "(single event)", evts, rep)
                st.success(f"Sent: {json.dumps(evts[0])}")
            except Exception as exc:
                st.error(f"Could not publish to Kafka: {exc}")


def render_live() -> None:
    spec = LIVE_SOURCES[cfg["source"]]
    with st.container(horizontal=True):
        st.badge("Real public data", icon=":material/public:", color="blue")
        st.badge("No API key", icon=":material/key_off:", color="green")
    st.markdown(
        f"**{spec['label']}**: {spec['transport']}.\n\n"
        f"- **`amount`** (the anomaly signal): {spec['amount']}\n"
        f"- **Other fields:** {spec['mapping']}"
    )
    st.caption(f"Endpoint: {spec['endpoint']}")
    option_spec = spec["option"]
    if option_spec:
        key = feed_option_key
        locked = any(s.running for s in statuses if s.name == pc.FEED_NAME)
        if "choices" in option_spec:
            st.selectbox(option_spec["label"], option_spec["choices"], key=key, disabled=locked)
        else:
            st.text_input(option_spec["label"], option_spec["default"], key=key, disabled=locked)
        if locked:
            st.caption("Stop the pipeline to change this setting.")
    st.caption("**Start** in the sidebar starts the three streams and this feed together.")


with tab_input:
    {"synthetic": render_synthetic, "upload": render_upload, "live": render_live}[group]()


# ------------------------------------------------------------------------------------------ alerts
WINDOWS = {"Last 15 min": 15, "Last hour": 60, "Last 24 h": 1440, "All": None}
SEVERITY_COLOR = {"high": "red", "medium": "orange", "low": "gray"}
SEVERITY_ICON = {"high": ":material/priority_high:", "medium": ":material/warning:", "low": ":material/info:"}


def reset_alert_filters() -> None:
    st.session_state.f_reason, st.session_state.f_cat, st.session_state.f_sev = [], [], []
    st.session_state.f_window = "All"


def _alert_key(row: pd.Series) -> str:
    """Stable widget key for one alert (an event can raise more than one kind of alert)."""
    return f"{row['event_id']}|{row['alert_reason']}"


def explain_in_card(row: pd.Series) -> None:
    """Ask the chosen provider about this one alert and show the answer inside its card."""
    chosen = st.session_state.get("llm_provider", llm.AUTO)
    alert = json.loads(json.dumps(row.to_dict(), default=str))
    with st.spinner("Asking the model ..."):
        text, answered_by = llm.explain_alert(
            alert,
            provider=chosen,
            keys=st.session_state.get("llm_keys"),
            models=st.session_state.get("llm_models"),
        )
    who = llm.PROVIDERS[answered_by].label if answered_by in llm.PROVIDERS else "rule-based summary"
    st.session_state[f"explained_{_alert_key(row)}"] = (text, who)


@st.fragment(run_every=REFRESH)
def render_alerts() -> None:
    alerts = data.prepare_alerts(cached_tail(paths["alerts"], data.table_version(paths["alerts"]), 5000), _threshold())
    if alerts.empty:
        with st.container(border=True):
            st.markdown("**No alerts yet.**")
            st.caption("They appear here as soon as the Gold stream flags something unusual.")
        return

    sev = charts.severity_counts(alerts)
    with st.grid(3, gap="small"):
        st.metric(
            "High",
            f"{sev['high']:,}",
            icon=":material/priority_high:",
            border=True,
            help="Statistical spike that is also over the limit, or far over it.",
        )
        st.metric("Medium", f"{sev['medium']:,}", icon=":material/warning:", border=True)
        st.metric("Low", f"{sev['low']:,}", icon=":material/info:", border=True, help="Per-user spend velocity.")

    with st.card("Filters", icon=":material/filter_list:"):
        f1, f2, f3, f4 = st.columns(4, vertical_alignment="bottom")
        f1.multiselect("Reason", list(data.ALERT_REASONS), format_func=data.ALERT_REASONS.get, key="f_reason")
        f2.multiselect("Category", sorted(alerts["category"].unique()), key="f_cat")
        f3.multiselect("Severity", list(data.SEVERITY_ORDER), key="f_sev")
        f4.selectbox("Time", list(WINDOWS), key="f_window")

    shown = data.filter_alerts(
        alerts,
        st.session_state.get("f_reason"),
        st.session_state.get("f_cat"),
        st.session_state.get("f_sev"),
        WINDOWS[st.session_state.get("f_window", "All")],
    )
    with st.container(horizontal=True, vertical_alignment="center"):
        st.caption(f"Showing {len(shown):,} of {len(alerts):,} recent alerts")
        st.space("stretch")
        st.button("Reset filters", icon=":material/restart_alt:", type="tertiary", on_click=reset_alert_filters)
        ai_settings()
        st.download_button(
            "CSV",
            data.to_csv_bytes(shown),
            f"alerts_{mode}.csv",
            "text/csv",
            icon=":material/download:",
            type="tertiary",
            help="Download the alerts that match the filters",
        )
    if shown.empty:
        st.info("No alerts match these filters.", icon=":material/filter_alt_off:")
        return

    page_size = 8
    pages = max(1, -(-len(shown) // page_size))
    page = st.pagination(pages, key="alert_page") if pages > 1 else 1
    chosen = st.session_state.get("llm_provider", llm.AUTO)
    who = "auto" if chosen == llm.AUTO else llm.PROVIDERS[chosen].label
    for _, row in shown.iloc[(page - 1) * page_size : page * page_size].iterrows():
        with st.container(border=True):
            with st.container(horizontal=True, vertical_alignment="center"):
                st.badge(
                    row["severity"].capitalize(),
                    icon=SEVERITY_ICON[row["severity"]],
                    color=SEVERITY_COLOR[row["severity"]],
                )
                st.markdown(f"**{row['reason']}**")
                st.caption(f"{row['category']} · {row['user_id']}")
                st.space("stretch")
                st.caption(str(row["event_ts"])[:19] + " UTC")
            st.write(data.explain_alert(row.to_dict(), unit))
            saved = st.session_state.get(f"explained_{_alert_key(row)}")
            if saved:
                text, answered_by = saved
                with st.container(border=True):
                    st.caption(f":material/auto_awesome: {answered_by}")
                    st.write(text)
            else:
                st.button(
                    f"Explain with AI ({who})",
                    key=f"explain_{_alert_key(row)}",
                    icon=":material/auto_awesome:",
                    type="tertiary",
                    on_click=explain_in_card,
                    args=(row,),
                )


with tab_alerts:
    render_alerts()


# ------------------------------------------------------------------------------------------ validation
WHAT_IS_CHECKED = {
    "synthetic": "Medallion checks on this pipeline's tables, plus exact reconciliation against what the generator "
    "recorded (events sent, malformed injected, unique valid events) and alert precision / recall against the "
    "injected spikes.",
    "upload": "Medallion checks on this pipeline's tables, plus exact reconciliation against your uploaded files: "
    "every row arrived, invalid rows were quarantined (predicted count matches), every valid row reached Silver, "
    "and Silver contains nothing you did not upload.",
    "live": "Medallion checks on this pipeline's tables, plus proof the data is genuine for the selected feed: "
    "event ids match that source's format, ids agree with the user/category fields, event types and categories "
    "are valid, amounts are in a plausible range, no synthetic ids, no future timestamps, and events were "
    "ingested in near real time.",
}


def render_validation() -> None:
    st.write(WHAT_IS_CHECKED[group])
    st.caption("Wait until the streams have caught up before validating; lower counts than sent mean still in flight.")
    state_key = f"validation_{mode}"
    if st.button(f"Run validation: {cfg['label']}", type="primary", icon=":material/rule:"):
        with st.spinner("Validating ..."):
            try:
                st.session_state[state_key] = (
                    validation.run_mode_validation(mode, get_spark()),
                    datetime.now(timezone.utc),
                )
            except Exception as exc:
                st.session_state[state_key] = None
                st.error(f"Validation could not run: {exc}")
    saved = st.session_state.get(state_key)
    if not saved:
        return
    results, when = saved
    groups = data.group_validation(results)
    failed = sum(len(g["failed"]) for g in groups)
    (st.success if not failed else st.error)(
        f"{len(results) - failed} of {len(results)} checks passed" + (f" | {failed} failed" if failed else ""),
        icon=":material/check_circle:" if not failed else ":material/error:",
    )
    st.caption(f"Run at {when:%H:%M:%S} UTC")
    for g in groups:
        ok = not g["failed"]
        title = f"{g['layer']}: {g['passed']}/{g['total']} passed"
        with st.expander(title, icon=":material/check_circle:" if ok else ":material/error:", expanded=not ok):
            rows = [
                {"status": "FAIL", "check": r.check_name, "observed": r.observed, "expected": r.expected}
                for r in g["failed"]
            ] + [
                {"status": "pass", "check": r.check_name, "observed": r.observed, "expected": r.expected}
                for r in g["ok"]
            ]
            st.dataframe(pd.DataFrame(rows), hide_index=True, alt=f"Validation checks for {g['layer']}")


with tab_validate:
    render_validation()


# ------------------------------------------------------------------------------------------ logs
with tab_logs:
    names = [s.name for s in statuses]
    pick = st.segmented_control("Process", names, default=names[0], required=True, key="log_pick")
    st.code(pc.tail(mode, pick, lines=40), language=None, height=360)
