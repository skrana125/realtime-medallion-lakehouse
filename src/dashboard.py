"""Streamlit UI to run and inspect the medallion pipeline. Start with: streamlit run src/dashboard.py"""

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

PY = sys.executable
SRC = Path(__file__).resolve().parent
LOG_DIR = config.DATA_DIR / "logs"
PID_DIR = config.DATA_DIR / "pids"
STREAMS = {"bronze": "bronze_stream.py", "silver": "silver_stream.py", "gold": "gold_stream.py"}
LIVE_SCRIPT = "live_wikimedia_producer.py"
PROFILES = list(config.ALERT_PROFILES)

st.set_page_config(page_title="Medallion Lakehouse", layout="wide")


def _pid_file(name: str) -> Path:
    return PID_DIR / f"{name}.pid"


def _alive(pid: int) -> bool:
    out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True).stdout
    return str(pid) in out


def is_running(name: str) -> bool:
    f = _pid_file(name)
    return f.exists() and _alive(int(f.read_text().strip()))


def child_env() -> dict:
    """Environment for child processes: carries the alert profile chosen in the sidebar."""
    return {**os.environ, "ALERT_PROFILE": st.session_state.get("alert_profile", config.ALERT_PROFILE)}


def start_stream(name: str, extra_args: list[str] | None = None) -> None:
    script = LIVE_SCRIPT if name == "live" else STREAMS[name]
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    PID_DIR.mkdir(parents=True, exist_ok=True)
    log = open(LOG_DIR / f"{name}.log", "ab")
    proc = subprocess.Popen(
        [PY, str(SRC / script), *(extra_args or [])],
        stdout=log,
        stderr=subprocess.STDOUT,
        cwd=str(config.BASE_DIR),
        env=child_env(),
    )
    _pid_file(name).write_text(str(proc.pid))


def stop_stream(name: str) -> None:
    f = _pid_file(name)
    if f.exists():
        subprocess.run(["taskkill", "/PID", f.read_text().strip(), "/T", "/F"], capture_output=True)
        f.unlink()


def tail(name: str, lines: int = 15) -> str:
    f = LOG_DIR / f"{name}.log"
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


st.title("Real-Time Medallion Lakehouse")
st.caption(f"Kafka: {config.KAFKA_BOOTSTRAP_SERVERS} | topic: {config.KAFKA_TOPIC} | data: {config.DATA_DIR}")

with st.sidebar:
    st.header("Pipeline")
    for name in STREAMS:
        running = is_running(name)
        st.write(f"**{name}**: {'running' if running else 'stopped'}")
    c1, c2 = st.columns(2)
    if c1.button("Start all", type="primary", use_container_width=True):
        for name in STREAMS:
            if not is_running(name):
                start_stream(name)
        st.rerun()
    if c2.button("Stop all", use_container_width=True):
        for name in STREAMS:
            stop_stream(name)
        st.rerun()

    st.header("Alert profile")
    st.selectbox(
        "Thresholds tuned for",
        PROFILES,
        index=PROFILES.index(config.ALERT_PROFILE),
        key="alert_profile",
        help="synthetic: amounts 5-120. wikimedia: live Wikipedia byte changes (much larger). "
        "Restart the streams after changing it.",
    )

    st.header("Gemini key (optional)")
    st.caption("Used only in this session. Without it the app falls back to Ollama.")
    st.session_state["gemini_key"] = st.text_input("GEMINI_API_KEY", type="password") or None
    st.caption("Fallback: Ollama Cloud key (or leave empty to use local Ollama).")
    st.session_state["ollama_key"] = st.text_input("OLLAMA_API_KEY", type="password") or None

tab_send, tab_data, tab_alerts, tab_quality, tab_logs = st.tabs(
    ["Send test data", "Layer counts", "Alerts + LLM", "Quality checks", "Logs"]
)

with tab_send:
    source = st.radio(
        "Data source",
        ["Synthetic generator", "Upload my own data", "Live Wikipedia feed (public, no key)"],
        horizontal=True,
        help="Both modes publish the same JSON to the same Kafka topic, so the pipeline treats them identically.",
    )

    if source.startswith("Live"):
        st.write(
            "Streams **real, live Wikipedia/Wikimedia edits** (public, no API key) into the pipeline. "
            "Mapping: `amount` = absolute page-size change in bytes, `category` = wiki (enwiki, dewiki, ...), "
            "`user_id` = editor, `device_id` = bot or human. Mass deletions and bulk imports show up as anomalies."
        )
        if st.session_state["alert_profile"] != "wikimedia":
            st.warning(
                "Alert profile is `" + st.session_state["alert_profile"] + "`. Choose `wikimedia` in the sidebar "
                "and restart the streams; the synthetic thresholds (500) would flag a third of all edits."
            )
        wiki = st.text_input("Only this wiki (optional, e.g. enwiki)", "")
        live_on = is_running("live")
        st.write(f"**Live feed:** {'running' if live_on else 'stopped'}")
        b1, b2 = st.columns(2)
        if b1.button("Start live feed", type="primary", disabled=live_on):
            start_stream("live", ["--wiki", wiki] if wiki.strip() else None)
            st.rerun()
        if b2.button("Stop live feed", disabled=not live_on):
            stop_stream("live")
            st.rerun()
        st.caption("Make sure the three streams are started (sidebar) and Kafka is up. Logs are in the Logs tab.")
    elif source == "Synthetic generator":
        with st.form("producer"):
            events = st.number_input("Events", 10, 100000, 500, step=100)
            rate = st.number_input("Rate (events/sec, 0 = max)", 0, 50000, 200, step=50)
            a, b, c, d = st.columns(4)
            malformed = a.slider("Malformed", 0.0, 0.5, 0.02, 0.01)
            duplicate = b.slider("Duplicate", 0.0, 0.5, 0.03, 0.01)
            late = c.slider("Late", 0.0, 0.5, 0.03, 0.01)
            spike = d.slider("Spike", 0.0, 0.5, 0.05, 0.01)
            submitted = st.form_submit_button("Send events", type="primary")
        if submitted:
            cmd = [
                PY,
                str(SRC / "producer.py"),
                "--events",
                str(events),
                "--rate",
                str(rate),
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
                res = subprocess.run(cmd, capture_output=True, text=True, cwd=str(config.BASE_DIR))
            st.code((res.stdout + res.stderr).strip()[-1500:] or "(no output)")
    else:
        st.write(
            "Upload a **CSV, JSON or JSONL** file of transactions. Only `user_id` and `amount` are required; "
            "everything else is filled in when missing (see the mapping below)."
        )
        st.download_button("Download a sample CSV", ingest.SAMPLE_CSV, "sample_transactions.csv", "text/csv")
        uploaded = st.file_uploader("Your data file", type=["csv", "json", "jsonl", "ndjson"])
        if uploaded is not None:
            try:
                df = ingest.read_table(uploaded.name, uploaded.getvalue())
            except (ValueError, json.JSONDecodeError) as exc:
                st.error(f"Could not read the file: {exc}")
                df = None
            if df is not None:
                st.caption(f"{len(df):,} rows, {len(df.columns)} columns")
                st.dataframe(df.head(20), use_container_width=True)

                suggested = ingest.suggest_mapping(list(df.columns))
                none_option = "(not in my file)"
                options = [none_option, *df.columns]
                st.subheader("Map your columns")
                grid = st.columns(4)
                mapping = {}
                for i, fld in enumerate(ingest.ALL_FIELDS):
                    required = fld in ingest.REQUIRED_FIELDS
                    default = suggested[fld] or none_option
                    choice = grid[i % 4].selectbox(
                        f"{fld}{' *' if required else ''}",
                        options,
                        index=options.index(default),
                        key=f"map_{fld}_{uploaded.name}",
                    )
                    mapping[fld] = None if choice == none_option else choice

                try:
                    events_to_send, report = ingest.build_events(df, mapping)
                except ValueError as exc:
                    st.warning(str(exc))
                else:
                    for w in report.warnings:
                        st.info(w)
                    if report.generated_ids:
                        st.info(
                            "No event_id column: a stable id is derived from each row, so uploading the "
                            "same file twice will not create duplicates."
                        )
                    if report.likely_quarantined:
                        st.warning(
                            f"{report.likely_quarantined:,} row(s) have a missing user, an unreadable amount "
                            "or an unreadable timestamp. They are still sent and will land in the "
                            "quarantine table instead of being dropped silently."
                        )
                    st.dataframe(pd.DataFrame(events_to_send[:10]), use_container_width=True)
                    st.caption("Preview of the events that will be sent (first 10).")
                    if st.button(f"Send {len(events_to_send):,} events to Kafka", type="primary"):
                        bar = st.progress(0.0)
                        try:
                            sent = ingest.send_events(events_to_send, progress=lambda n, total: bar.progress(n / total))
                            st.success(
                                f"Sent {sent:,} events to topic `{config.KAFKA_TOPIC}`. Start the pipeline "
                                "(sidebar) and check the Layer counts tab."
                            )
                        except Exception as exc:  # Kafka down, etc.
                            st.error(f"Could not publish to Kafka at {config.KAFKA_BOOTSTRAP_SERVERS}: {exc}")

        with st.expander("Or paste a single event"):
            with st.form("single_event"):
                user = st.text_input("user_id", "user_42")
                amt = st.number_input("amount", 0.0, 1_000_000.0, 950.0)
                cat = st.text_input("category", "gaming")
                etype = st.text_input("event_type", "purchase")
                go = st.form_submit_button("Send one event")
            if go:
                one = pd.DataFrame([{"user_id": user, "amount": str(amt), "category": cat, "event_type": etype}])
                evts, _ = ingest.build_events(one, ingest.suggest_mapping(list(one.columns)))
                try:
                    ingest.send_events(evts)
                    st.success(f"Sent: {json.dumps(evts[0])}")
                except Exception as exc:
                    st.error(f"Could not publish to Kafka: {exc}")
with tab_data:
    if st.button("Refresh counts"):
        pass
    cols = st.columns(4)
    for col, (label, path) in zip(
        cols,
        [
            ("Bronze events", config.BRONZE_EVENTS_PATH),
            ("Quarantine", config.BRONZE_QUARANTINE_PATH),
            ("Silver events", config.SILVER_EVENTS_PATH),
            ("Gold alerts", config.GOLD_ALERTS_PATH),
        ],
    ):
        df = read_table(path)
        col.metric(label, "n/a" if df is None else f"{df.count():,}", border=True)
    gold = read_table(config.GOLD_METRICS_PATH)
    if gold is not None:
        st.subheader("Latest gold category windows")
        st.dataframe(gold.orderBy("window_start", ascending=False).limit(50).toPandas(), use_container_width=True)
    quarantine = read_table(config.BRONZE_QUARANTINE_PATH)
    if quarantine is not None:
        st.subheader("Quarantined records")
        st.dataframe(
            quarantine.select("raw_payload", "error_reason", "kafka_offset").limit(20).toPandas(),
            use_container_width=True,
        )

with tab_alerts:
    alerts = read_table(config.GOLD_ALERTS_PATH)
    if alerts is None or alerts.isEmpty():
        st.info("No alerts yet. Start the pipeline and send data with a few spikes.")
    elif "event_ts" not in alerts.columns:
        st.warning(
            "This alerts table uses an older schema. Point LAKEHOUSE_DATA_DIR at a fresh folder "
            "(or delete the old gold tables and the gold checkpoint) and restart the streams."
        )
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

with tab_quality:
    if st.button("Run quality checks", type="primary"):
        report = config.DATA_DIR / "quality_report.json"
        with st.spinner("Running checks ..."):
            res = subprocess.run(
                [PY, str(SRC / "quality_checks.py"), "--report-path", str(report)],
                env=child_env(),
                capture_output=True,
                text=True,
                cwd=str(config.BASE_DIR),
            )
        st.success("All checks passed") if res.returncode == 0 else st.error("Some checks failed")
        st.code("\n".join(line for line in res.stdout.splitlines() if "BlockManager" not in line)[-3000:])

with tab_logs:
    for name in [*STREAMS, "live"]:
        st.subheader(name)
        st.code(tail(name))
