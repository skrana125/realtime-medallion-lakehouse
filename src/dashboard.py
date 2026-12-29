"""Streamlit UI for the medallion pipeline. Start with: streamlit run src/dashboard.py

Pick one of three data sources at the top (synthetic, upload, or a real-time public feed chosen from a dropdown of
six). Each one is a separate, isolated pipeline (own Kafka topic, Delta
tables, checkpoints and logs) with its own validation, so the data sources never mix.
"""

import csv
import io
import json
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))

import config  # noqa: E402
import ingest  # noqa: E402
import llm  # noqa: E402
import validation  # noqa: E402

PY = sys.executable
SRC = Path(__file__).resolve().parent
STREAM_SCRIPTS = {"bronze": "bronze_stream.py", "silver": "silver_stream.py", "gold": "gold_stream.py"}
MODES = config.MODES

st.set_page_config(page_title="Medallion Lakehouse", layout="wide")


# ---------------------------------------------------------------- process management (per mode)
def child_env(mode: str) -> dict:
    """Environment that points a child process at the mode's own topic, data folder and alert profile."""
    return {
        **os.environ,
        "LAKEHOUSE_DATA_DIR": str(config.mode_dir(mode)),
        "KAFKA_TOPIC": MODES[mode]["topic"],
        "ALERT_PROFILE": MODES[mode]["profile"],
    }


def _pid_file(mode: str, name: str) -> Path:
    return config.mode_dir(mode) / "pids" / f"{name}.pid"


def _alive_pids() -> set[int]:
    out = subprocess.run(["tasklist", "/FO", "CSV", "/NH"], capture_output=True, text=True).stdout
    return {int(row[1]) for row in csv.reader(io.StringIO(out)) if len(row) > 1 and row[1].isdigit()}


def is_running(mode: str, name: str, alive: set[int]) -> bool:
    f = _pid_file(mode, name)
    return f.exists() and int(f.read_text().strip()) in alive


def start_process(mode: str, name: str, script: str, args: list[str] | None = None) -> None:
    base = config.mode_dir(mode)
    (base / "logs").mkdir(parents=True, exist_ok=True)
    (base / "pids").mkdir(parents=True, exist_ok=True)
    log = open(base / "logs" / f"{name}.log", "ab")
    proc = subprocess.Popen(
        [PY, str(SRC / script), *(args or [])],
        stdout=log,
        stderr=subprocess.STDOUT,
        cwd=str(config.BASE_DIR),
        env=child_env(mode),
    )
    _pid_file(mode, name).write_text(str(proc.pid))


def stop_process(mode: str, name: str) -> None:
    f = _pid_file(mode, name)
    if f.exists():
        subprocess.run(["taskkill", "/PID", f.read_text().strip(), "/T", "/F"], capture_output=True)
        f.unlink()


def tail(mode: str, name: str, lines: int = 15) -> str:
    f = config.mode_dir(mode) / "logs" / f"{name}.log"
    if not f.exists():
        return "(no log yet)"
    text = f.read_text(errors="replace").splitlines()
    text = [t for t in text if "BlockManager" not in t and "Inbox" not in t and not t.startswith("\tat ")]
    return "\n".join(text[-lines:])


@st.cache_resource(show_spinner="Starting Spark session for the UI ...")
def get_spark():
    return config.build_spark_session("LakehouseDashboard")


def read_table(path: str):
    try:
        return get_spark().read.format("delta").load(path)
    except Exception:
        return None


# ---------------------------------------------------------------- header + mode selector
st.title("Real-Time Medallion Lakehouse")

group = st.radio("Choose your data source", list(config.GROUPS), format_func=config.GROUPS.get, horizontal=True)
if group == "live":
    live_keys = list(config.LIVE_SOURCES)
    source = st.selectbox(
        "Which real-time feed?",
        live_keys,
        format_func=lambda k: config.LIVE_SOURCES[k]["label"],
        key="live_source",
    )
    mode = f"live_{source}"
else:
    mode = group
cfg = MODES[mode]
paths = config.table_paths(config.mode_dir(mode))
alive = _alive_pids()
st.info(cfg["blurb"])
st.caption(
    f"Kafka `{config.KAFKA_BOOTSTRAP_SERVERS}` | topic `{cfg['topic']}` | data `{config.mode_dir(mode)}` | "
    f"alert thresholds: `{cfg['profile']}`"
)

# ---------------------------------------------------------------- sidebar
with st.sidebar:
    st.header(f"Pipeline: {cfg['label']}")
    for name in STREAM_SCRIPTS:
        st.write(f"**{name}**: {'running' if is_running(mode, name, alive) else 'stopped'}")
    c1, c2 = st.columns(2)
    if c1.button("Start all", type="primary", use_container_width=True):
        for name, script in STREAM_SCRIPTS.items():
            if not is_running(mode, name, alive):
                start_process(mode, name, script)
        st.rerun()
    if c2.button("Stop all", use_container_width=True):
        for name in STREAM_SCRIPTS:
            stop_process(mode, name)
        st.rerun()
    others = [MODES[m]["label"] for m in MODES if m != mode and any(is_running(m, n, alive) for n in STREAM_SCRIPTS)]
    if others:
        st.warning("Also running: " + ", ".join(others) + ". Each pipeline uses its own Spark JVMs.")

    st.header("Gemini key (optional)")
    st.caption("Used only in this session. Without it the app falls back to Ollama.")
    st.session_state["gemini_key"] = st.text_input("GEMINI_API_KEY", type="password") or None
    st.caption("Fallback: Ollama Cloud key (or leave empty to use local Ollama).")
    st.session_state["ollama_key"] = st.text_input("OLLAMA_API_KEY", type="password") or None

tab_input, tab_data, tab_alerts, tab_validate, tab_logs = st.tabs(
    ["Data input", "Layer counts", "Alerts + LLM", "Validation", "Logs"]
)


# ---------------------------------------------------------------- data input, one renderer per mode
def render_synthetic() -> None:
    with st.form("producer"):
        events = st.number_input("Events", 10, 100000, 500, step=100)
        rate = st.number_input("Rate (events/sec, 0 = max)", 0, 50000, 200, step=50)
        a, b, c, d = st.columns(4)
        malformed = a.slider("Malformed", 0.0, 0.5, 0.02, 0.01)
        duplicate = b.slider("Duplicate", 0.0, 0.5, 0.03, 0.01)
        late = c.slider("Late", 0.0, 0.5, 0.03, 0.01)
        spike = d.slider("Spike", 0.0, 0.5, 0.05, 0.01)
        submitted = st.form_submit_button("Generate and send events", type="primary")
    if submitted:
        cmd = [PY, str(SRC / "producer.py"), "--events", str(events), "--rate", str(rate)]
        cmd += ["--malformed", str(malformed), "--duplicate", str(duplicate), "--late", str(late)]
        cmd += ["--spike", str(spike)]
        with st.spinner("Sending ..."):
            res = subprocess.run(
                cmd, capture_output=True, text=True, cwd=str(config.BASE_DIR), env=child_env("synthetic")
            )
        st.code((res.stdout + res.stderr).strip()[-1500:] or "(no output)")
    runs = validation._read_jsonl(config.mode_dir("synthetic") / "ground_truth" / "manifest.jsonl")
    if runs:
        st.caption(
            f"Generator runs so far: {len(runs)} | events sent: {sum(r['sent'] for r in runs):,} | "
            f"injected malformed: {sum(r['malformed'] for r in runs):,}, duplicates: "
            f"{sum(r['duplicate'] for r in runs):,}, spikes: {sum(r['spikes'] for r in runs):,}. "
            "The Validation tab reconciles the pipeline against these exact numbers."
        )


def render_upload() -> None:
    st.write(
        "Upload a **CSV, JSON or JSONL** file of transactions. Only `user_id` and `amount` are required; "
        "the rest is filled in when missing. The file is **validated before anything is sent**."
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
        st.dataframe(df.head(20), use_container_width=True)

        suggested = ingest.suggest_mapping(list(df.columns))
        none_option = "(not in my file)"
        options = [none_option, *df.columns]
        st.subheader("1. Map your columns")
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

        st.subheader("2. Validation")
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

        st.subheader("3. Send")
        st.dataframe(pd.DataFrame(events_to_send[:10]), use_container_width=True)
        st.caption("Preview of the events that will be sent (first 10).")
        if st.button(f"Send {len(events_to_send):,} events to Kafka", type="primary", disabled=blocked):
            bar = st.progress(0.0)
            try:
                sent = ingest.send_events(events_to_send, topic=cfg["topic"], progress=lambda n, t: bar.progress(n / t))
                ingest.write_upload_manifest(
                    config.mode_dir("upload") / "uploads", uploaded.name, events_to_send, report
                )
                st.success(
                    f"Sent {sent:,} events to `{cfg['topic']}`. Start the pipeline (sidebar), wait a minute or two, "
                    "then run the Validation tab."
                )
            except Exception as exc:  # Kafka down, etc.
                st.error(f"Could not publish to Kafka at {config.KAFKA_BOOTSTRAP_SERVERS}: {exc}")

    with st.expander("Or send a single hand-typed event"):
        with st.form("single_event"):
            user = st.text_input("user_id", "user_42")
            amt = st.number_input("amount", 0.01, 1_000_000.0, 950.0)
            cat = st.text_input("category", "gaming")
            etype = st.text_input("event_type", "purchase")
            go = st.form_submit_button("Send one event")
        if go:
            one = pd.DataFrame([{"user_id": user, "amount": str(amt), "category": cat, "event_type": etype}])
            evts, rep = ingest.build_events(one, ingest.suggest_mapping(list(one.columns)))
            try:
                ingest.send_events(evts, topic=cfg["topic"])
                ingest.write_upload_manifest(config.mode_dir("upload") / "uploads", "(single event)", evts, rep)
                st.success(f"Sent: {json.dumps(evts[0])}")
            except Exception as exc:
                st.error(f"Could not publish to Kafka: {exc}")


def render_live() -> None:
    spec = config.LIVE_SOURCES[cfg["source"]]
    st.markdown(
        f"**{spec['label']}** is real public data, no API key.\n\n"
        f"- **Feed:** {spec['transport']}\n"
        f"- **Endpoint:** `{spec['endpoint']}`\n"
        f"- **`amount` (the anomaly signal):** {spec['amount']}\n"
        f"- **Other fields:** {spec['mapping']}\n\n"
        "Nothing synthetic can enter this pipeline."
    )
    option_spec = spec["option"]
    option = ""
    if option_spec:
        key = f"option_{cfg['source']}"
        if "choices" in option_spec:
            option = st.selectbox(option_spec["label"], option_spec["choices"], key=key)
        else:
            option = st.text_input(option_spec["label"], option_spec["default"], key=key)
    live_on = is_running(mode, "feed", alive)
    st.write(f"**Live feed:** {'running' if live_on else 'stopped'}")
    b1, b2 = st.columns(2)
    if b1.button("Start live feed", type="primary", disabled=live_on):
        args = ["--source", cfg["source"], "--option", option.strip()]
        start_process(mode, "feed", "live_feeds.py", args)
        st.rerun()
    if b2.button("Stop live feed", disabled=not live_on):
        stop_process(mode, "feed")
        st.rerun()
    st.caption(
        "Also press **Start all** in the sidebar so Bronze, Silver and Gold process the feed. Each source is its own "
        "pipeline; switching the dropdown does not stop a feed that is already running."
    )


with tab_input:
    {"synthetic": render_synthetic, "upload": render_upload, "live": render_live}[group]()

# ---------------------------------------------------------------- layer counts
with tab_data:
    if st.button("Refresh counts"):
        pass
    cols = st.columns(4)
    for col, (label, key) in zip(
        cols,
        [
            ("Bronze events", "bronze"),
            ("Quarantine", "quarantine"),
            ("Silver events", "silver"),
            ("Gold alerts", "alerts"),
        ],
    ):
        table = read_table(paths[key])
        col.metric(label, "n/a" if table is None else f"{table.count():,}", border=True)
    gold = read_table(paths["metrics"])
    if gold is not None:
        st.subheader("Latest gold category windows")
        st.dataframe(gold.orderBy("window_start", ascending=False).limit(50).toPandas(), use_container_width=True)
    quarantine = read_table(paths["quarantine"])
    if quarantine is not None:
        st.subheader("Quarantined records")
        st.dataframe(
            quarantine.select("raw_payload", "error_reason", "kafka_offset").limit(20).toPandas(),
            use_container_width=True,
        )

# ---------------------------------------------------------------- alerts
with tab_alerts:
    alerts = read_table(paths["alerts"])
    if alerts is None or alerts.isEmpty():
        st.info("No alerts yet. Start the pipeline and send data (synthetic: raise the Spike rate).")
    else:
        pdf = alerts.orderBy("event_ts", ascending=False).limit(100).toPandas()
        st.dataframe(pdf, use_container_width=True)
        idx = st.selectbox(
            "Alert to explain",
            pdf.index,
            format_func=lambda i: f"{pdf.loc[i, 'event_ts']} | {pdf.loc[i, 'user_id']} | {pdf.loc[i, 'alert_reason']}",
        )
        if st.button("Explain with LLM (Gemini, fallback Ollama)"):
            alert = json.loads(pdf.loc[idx].to_json(date_format="iso"))
            with st.spinner("Asking LLM ..."):
                text, provider = llm.explain_alert(
                    alert, st.session_state.get("gemini_key"), st.session_state.get("ollama_key")
                )
            st.caption(f"Answered by: **{provider}**")
            st.write(text)

# ---------------------------------------------------------------- validation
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
with tab_validate:
    st.write(WHAT_IS_CHECKED[group])
    st.caption("Wait until the streams have caught up before validating; lower counts than sent mean still in flight.")
    if st.button(f"Run validation for: {cfg['label']}", type="primary"):
        with st.spinner("Validating ..."):
            try:
                st.session_state[f"validation_{mode}"] = validation.run_mode_validation(mode, get_spark())
            except Exception as exc:
                st.session_state[f"validation_{mode}"] = None
                st.error(f"Validation could not run: {exc}")
    results = st.session_state.get(f"validation_{mode}")
    if results:
        failed = [r for r in results if not r.passed]
        (st.success if not failed else st.error)(
            f"{len(results) - len(failed)} of {len(results)} checks passed"
            + ("" if not failed else f" | {len(failed)} failed")
        )
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "status": "PASS" if r.passed else "FAIL",
                        "layer": r.layer,
                        "check": r.check_name,
                        "observed": r.observed,
                        "expected": r.expected,
                    }
                    for r in results
                ]
            ),
            use_container_width=True,
            hide_index=True,
        )

# ---------------------------------------------------------------- logs
with tab_logs:
    names = [*STREAM_SCRIPTS, *(["feed"] if group == "live" else [])]
    for name in names:
        st.subheader(name)
        st.code(tail(mode, name))
