"""Streamlit UI for the medallion pipeline. Start with: streamlit run src/dashboard.py

Pick a data source at the top (synthetic, upload, or one of six real-time public feeds). Each one is an isolated
pipeline (own Kafka topic, Delta tables, checkpoints, logs and validation), so sources never mix. The page shows
live health first (KPIs, charts, alerts) and keeps the controls for sending data in their own tab.
"""

import json
import os
import subprocess
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

import dashboard_charts as charts
import dashboard_data as data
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


header = st.container(horizontal=True, vertical_alignment="center")
with header:
    st.title("Real-time medallion lakehouse", icon=":material/stacked_bar_chart:", anchor=False)

group = st.segmented_control(
    "Data source",
    list(GROUPS),
    default="synthetic",
    required=True,
    format_func=GROUPS.get,
    key="group",
    bind="query-params",
)
if group == "live":
    source = st.selectbox("Real-time feed", list(LIVE_SOURCES), format_func=_label, key="feed", bind="query-params")
    mode = f"live_{source}"
else:
    mode = group
cfg = MODES[mode]
paths = table_paths(mode_dir(mode))
unit = cfg["unit"]
st.caption(cfg["blurb"])

alive = pc.alive_pids()
statuses = pc.pipeline_status(mode, alive)
pipeline_up = all(s.running for s in statuses)
pipeline_partial = any(s.running for s in statuses) and not pipeline_up
feed_option_key = f"option_{cfg.get('source', mode)}"


def current_feed_option() -> str:
    spec = LIVE_SOURCES.get(cfg.get("source", ""), {})
    option_spec = spec.get("option")
    if not option_spec:
        return ""
    return str(st.session_state.get(feed_option_key, option_spec.get("default", "")))


# ------------------------------------------------------------------------------------------ sidebar
with st.sidebar:
    st.subheader("Pipeline", anchor=False)
    st.caption(cfg["label"])
    for s in statuses:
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
        "Start pipeline",
        type="primary",
        icon=":material/play_arrow:",
        width="stretch",
        disabled=pipeline_up,
        help="Starts Bronze, Silver and Gold" + (" and the live feed" if group == "live" else ""),
    ):
        pc.start_pipeline(mode, current_feed_option(), alive)
        st.rerun()
    if stop.button("Stop", icon=":material/stop:", width="stretch", disabled=not any(s.running for s in statuses)):
        pc.stop_pipeline(mode)
        st.rerun()
    if pipeline_partial:
        st.caption("Some processes are stopped. Start pipeline starts only the missing ones.")

    others = [MODES[m]["label"] for m in pc.running_modes(alive) if m != mode]
    if others:
        st.warning("Also running: " + ", ".join(others), icon=":material/memory:")
        st.caption("Each pipeline runs three Spark JVMs (about 1 GB each).")

    with st.expander("AI explanations", icon=":material/auto_awesome:"):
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
        if st.button("Reload model list", icon=":material/refresh:", width="stretch"):
            cached_models.clear()
            st.rerun()
        ready = [llm.PROVIDERS[n].label for n in llm.PRIORITY if llm.has_key(n, llm_keys)]
        st.caption("Keys set: " + (", ".join(ready) if ready else "none"))
        if st.button("Test connection", icon=":material/network_check:", width="stretch"):
            with st.spinner(f"Asking {spec.label} ..."):
                ok, detail = llm.check_provider(setup, llm_keys.get(setup) or None, llm_models.get(setup) or None)
            if ok:
                st.success(f"{spec.label} works: {detail}", icon=":material/check_circle:")
            else:
                st.error(f"{spec.label}: {detail}", icon=":material/error:")

    with st.expander("Advanced", icon=":material/tune:"):
        st.caption("Kafka")
        st.code(KAFKA_BOOTSTRAP_SERVERS, language=None)
        st.caption("Topic")
        st.code(cfg["topic"], language=None)
        st.caption("Data folder")
        st.code(str(mode_dir(mode)), language=None)
        st.caption("Alert thresholds")
        st.code(cfg["profile"], language=None)


# ------------------------------------------------------------------------------------------ live health
@st.fragment(run_every=REFRESH)
def live_overview() -> None:
    """KPI row plus charts; refreshes by itself without rerunning the rest of the page."""
    counts = data.layer_counts(paths)
    if not counts.has_data:
        with st.container(border=True):
            st.markdown("**No data yet.**")
            hint = {
                "synthetic": "Press **Start pipeline**, then generate events in the Data input tab.",
                "upload": "Press **Start pipeline**, then upload a file in the Data input tab.",
                "live": "Press **Start pipeline**: it starts the three streams and the live feed together.",
            }[group]
            st.write(hint)
            st.caption("Spark takes a minute or two to warm up; this panel updates by itself.")
        return

    recent = data.read_recent(paths["silver"], ["ingest_ts", "amount", "category"], minutes=30)
    newest = data.newest_timestamp(paths["silver"])
    throughput = data.throughput_series(recent)
    alerts_df = data.prepare_alerts(data.read_table(paths["alerts"], tail_rows=5000), _threshold())
    kpis = data.compute_kpis(
        counts, data.stream_lag(mode_dir(mode), paths), throughput, counts.alerts, data.freshness_seconds(newest)
    )

    with st.container(horizontal=True):
        st.metric(
            "Events / s",
            "n/a" if kpis.events_per_sec is None else f"{kpis.events_per_sec:.1f}",
            border=True,
            help="Average over the last complete minutes (by ingest time).",
        )
        st.metric(
            "Latest event",
            data.humanize_age(kpis.last_event_age_s),
            border=True,
            help="Time since the newest event reached Silver.",
        )
        st.metric(
            "Pipeline lag",
            _lag_text(kpis),
            border=True,
            help="Delta versions each stage still has to consume from the stage before it. 0 means caught up.",
        )
        st.metric(
            "Quarantined",
            "n/a" if kpis.quarantine_pct is None else f"{kpis.quarantine_pct:.2f}%",
            border=True,
            help="Share of received records that failed validation and went to the quarantine table.",
        )
        st.metric("Alerts", f"{counts.alerts or 0:,}", border=True, help="Alerts recorded in the Gold alerts table.")
        st.metric("Silver events", f"{counts.silver or 0:,}", border=True)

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
        per_minute = data.alerts_per_minute(alerts_df)
        if per_minute.empty:
            st.caption("No alerts yet.")
        else:
            st.echarts_chart(charts.alerts_option(per_minute), height=240, alt="Alerts per minute")
    with right.card("Busiest categories", icon=":material/category:", caption="Events in the last 60 min"):
        summary = data.category_summary(data.read_table(paths["metrics"], tail_rows=20000))
        if summary.empty:
            st.caption("No category windows yet.")
        else:
            st.echarts_chart(
                charts.category_option(summary),
                height=max(240, charts.category_height(len(summary))),
                alt="Events per category, busiest first",
            )


def _threshold() -> float:
    import config

    return config.profile_thresholds(cfg["profile"])["amount_abs"]


def _unit_suffix() -> str:
    return f", in {unit}" if unit else ""


def _lag_text(k: data.Kpis) -> str:
    if k.bronze_to_silver_lag is None and k.silver_to_gold_lag is None:
        return "n/a"
    parts = [("B→S", k.bronze_to_silver_lag), ("S→G", k.silver_to_gold_lag)]
    return " · ".join(f"{name} {'?' if v is None else v}" for name, v in parts)


live_overview()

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
                st.success(f"Sent {sent:,} events to `{cfg['topic']}`. Press Start pipeline, then open Validation.")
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
    st.caption("**Start pipeline** in the sidebar starts the three streams and this feed together.")


with tab_input:
    {"synthetic": render_synthetic, "upload": render_upload, "live": render_live}[group]()


# ------------------------------------------------------------------------------------------ alerts
FILTER_KEYS = ("f_reason", "f_cat", "f_sev", "f_window")
WINDOWS = {"Last 15 min": 15, "Last hour": 60, "Last 24 h": 1440, "All": None}


def reset_alert_filters() -> None:
    st.session_state.f_reason, st.session_state.f_cat, st.session_state.f_sev = [], [], []
    st.session_state.f_window = "All"


@st.fragment(run_every=REFRESH)
def render_alerts() -> None:
    alerts = data.prepare_alerts(data.read_table(paths["alerts"], tail_rows=5000), _threshold())
    if alerts.empty:
        st.caption("No alerts yet. They appear here as soon as the Gold stream flags something.")
        return

    sev = charts.severity_counts(alerts)
    with st.container(horizontal=True):
        st.metric(
            "High",
            f"{sev['high']:,}",
            border=True,
            help="Statistical spike that is also over the limit, or far over it.",
        )
        st.metric("Medium", f"{sev['medium']:,}", border=True)
        st.metric("Low", f"{sev['low']:,}", border=True, help="Per-user spend velocity.")

    with st.container(horizontal=True, vertical_alignment="bottom"):
        st.multiselect("Reason", list(data.ALERT_REASONS), format_func=data.ALERT_REASONS.get, key="f_reason")
        st.multiselect("Category", sorted(alerts["category"].unique()), key="f_cat")
        st.multiselect("Severity", list(data.SEVERITY_ORDER), key="f_sev")
        st.selectbox("Time", list(WINDOWS), key="f_window")
        st.button("Reset", icon=":material/restart_alt:", type="tertiary", on_click=reset_alert_filters)

    shown = data.filter_alerts(
        alerts,
        st.session_state.get("f_reason"),
        st.session_state.get("f_cat"),
        st.session_state.get("f_sev"),
        WINDOWS[st.session_state.get("f_window", "All")],
    )
    st.caption(f"Showing {len(shown):,} of {len(alerts):,} recent alerts (newest {len(alerts):,} loaded).")
    if shown.empty:
        st.info("No alerts match these filters.", icon=":material/filter_alt_off:")
        return

    page_size = 8
    pages = max(1, -(-len(shown) // page_size))
    page = st.pagination(pages, key="alert_page") if pages > 1 else 1
    window = shown.iloc[(page - 1) * page_size : page * page_size]
    colors = {"high": "red", "medium": "orange", "low": "gray"}
    for _, row in window.iterrows():
        with st.container(border=True):
            with st.container(horizontal=True, vertical_alignment="center"):
                st.badge(row["severity"], color=colors[row["severity"]])
                st.markdown(f"**{row['reason']}** · `{row['category']}` · `{row['user_id']}`")
                st.caption(str(row["event_ts"])[:19] + " UTC")
            st.write(data.explain_alert(row.to_dict(), unit))
    st.download_button(
        "Download these alerts (CSV)",
        data.to_csv_bytes(shown),
        f"alerts_{mode}.csv",
        "text/csv",
        icon=":material/download:",
    )
    st.session_state["_alerts_shown"] = shown.to_dict("records")


with tab_alerts:
    render_alerts()
    shown_records = st.session_state.get("_alerts_shown") or []
    if shown_records:
        st.subheader("Explain an alert", anchor=False)
        labels = [
            f"{str(r['event_ts'])[:19]} | {r['user_id']} | "
            f"{data.ALERT_REASONS.get(r['alert_reason'], r['alert_reason'])}"
            for r in shown_records[:100]
        ]
        pick = st.selectbox("Alert", range(len(labels)), format_func=labels.__getitem__, key="explain_pick")
        chosen = st.session_state.get("llm_provider", llm.AUTO)
        who = "auto" if chosen == llm.AUTO else llm.PROVIDERS[chosen].label
        if st.button(f"Explain with AI ({who})", icon=":material/auto_awesome:"):
            alert = json.loads(json.dumps(shown_records[pick], default=str))
            with st.spinner("Asking the model ..."):
                text, answered_by = llm.explain_alert(
                    alert,
                    provider=chosen,
                    keys=st.session_state.get("llm_keys"),
                    models=st.session_state.get("llm_models"),
                )
            st.caption(
                "Answered by: **"
                + (llm.PROVIDERS[answered_by].label if answered_by in llm.PROVIDERS else "rule-based summary")
                + "**"
            )
            st.write(text)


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
