from __future__ import annotations

import concurrent.futures
import html
import json
import os
import subprocess
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
BUCKET = "dani-ecommerce-lakehouse-c4a074b496084920"
AWS_PROFILE = "real-ecommerce"
AWS_REGION = "ap-southeast-2"
PORT = int(os.environ.get("PROJECT_DASHBOARD_PORT", "8501"))
REFRESH_SECONDS = 25

CONTAINERS = [
    "ecommerce-mysql",
    "ecommerce-kafka",
    "ecommerce-debezium-connect",
    "ecommerce-spark",
    "ecommerce-airflow",
]

S3_PREFIXES = {
    "Historical Gold": "secure-ecommerce/gold/",
    "Live Bronze": "secure-ecommerce/live/bronze/cdc_events/",
    "Live Silver": "secure-ecommerce/live/silver/cdc_events/",
    "Live checkpoints": "secure-ecommerce/live/checkpoints/",
}

_CACHE: dict[str, Any] = {"at": 0.0, "data": None}
_CACHE_LOCK = threading.Lock()


def command(args: list[str], timeout: int = 8) -> tuple[int, str, str]:
    try:
        result = subprocess.run(
            args,
            cwd=ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        return result.returncode, result.stdout.strip(), result.stderr.strip()
    except FileNotFoundError:
        return 127, "", f"Command not found: {args[0]}"
    except subprocess.TimeoutExpired:
        return 124, "", f"Timed out after {timeout}s"
    except Exception as exc:  # dashboard must continue rendering partial status
        return 1, "", str(exc)


def http_check(url: str, timeout: int = 3) -> tuple[bool, str, Any]:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Ecommerce-Lakehouse-Dashboard/1.0"})
        with urllib.request.urlopen(req, timeout=timeout) as response:
            body = response.read(200_000).decode("utf-8", errors="replace")
            payload: Any = None
            try:
                payload = json.loads(body)
            except Exception:
                payload = body[:300]
            return 200 <= response.status < 400, f"HTTP {response.status}", payload
    except urllib.error.HTTPError as exc:
        return False, f"HTTP {exc.code}", None
    except Exception as exc:
        return False, str(exc), None


def get_container_states() -> dict[str, dict[str, str]]:
    rc, out, err = command(["docker", "inspect", *CONTAINERS], timeout=10)
    states: dict[str, dict[str, str]] = {}
    if rc != 0:
        for name in CONTAINERS:
            states[name] = {"status": "Unknown", "health": "Docker unavailable", "detail": err or out}
        return states
    try:
        rows = json.loads(out)
        for row in rows:
            name = row.get("Name", "").lstrip("/")
            state = row.get("State", {})
            health = state.get("Health", {}).get("Status", "")
            status = state.get("Status", "unknown")
            states[name] = {
                "status": status,
                "health": health or ("not configured" if status == "running" else "—"),
                "detail": state.get("Error", ""),
            }
    except Exception as exc:
        for name in CONTAINERS:
            states[name] = {"status": "Unknown", "health": "Could not parse Docker status", "detail": str(exc)}
    for name in CONTAINERS:
        states.setdefault(name, {"status": "Not created", "health": "—", "detail": "Container not found"})
    return states


def check_s3_prefix(label: str, prefix: str) -> dict[str, str]:
    rc, out, err = command(
        [
            "aws", "s3api", "list-objects-v2",
            "--bucket", BUCKET,
            "--prefix", prefix,
            "--max-keys", "1",
            "--query", "KeyCount",
            "--output", "text",
            "--profile", AWS_PROFILE,
            "--region", AWS_REGION,
        ],
        timeout=10,
    )
    if rc != 0:
        return {"label": label, "status": "Unavailable", "detail": (err or out or "AWS CLI check failed")[:180]}
    value = out.strip()
    if value == "1":
        return {"label": label, "status": "Objects present", "detail": prefix}
    if value == "0":
        return {"label": label, "status": "Empty", "detail": prefix}
    return {"label": label, "status": "Unknown", "detail": value or prefix}


def get_stream_status() -> dict[str, str]:
    rc, out, err = command(["docker", "top", "ecommerce-spark"], timeout=5)
    if rc != 0:
        return {"status": "Unavailable", "detail": err or out or "Spark container unavailable"}
    running = "live_kafka_to_s3.py" in out
    return {
        "status": "Running" if running else "Not running",
        "detail": "Live Spark CDC driver detected" if running else "Live CDC driver not found in Spark container",
    }


def get_recent_log() -> str:
    candidates = [
        ROOT / "storage" / "logs" / "live_kafka_to_s3_final.log",
        ROOT / "storage" / "logs" / "live_kafka_to_s3.log",
    ]
    for path in candidates:
        if path.exists():
            try:
                lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
                interesting = [
                    line.strip() for line in lines
                    if any(token in line.lower() for token in (
                        "stream started", "both live", "merged successfully",
                        "stream_failed", "exception", "traceback", "error"
                    ))
                ]
                return "\n".join(interesting[-8:]) or "Log exists; no summary/error lines found yet."
            except Exception as exc:
                return f"Could not read log: {exc}"
    return "No live CDC log found yet."


def get_dbt_test_summary() -> str:
    path = ROOT / "dbt" / "target" / "run_results.json"
    if not path.exists():
        return "No dbt run_results.json found"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        results = payload.get("results", [])
        counts: dict[str, int] = {}
        for item in results:
            status = item.get("status", "unknown")
            counts[status] = counts.get(status, 0) + 1
        return ", ".join(f"{key}: {value}" for key, value in sorted(counts.items())) or "Result file present"
    except Exception:
        return "Result file exists; unable to parse summary"


def build_snapshot(force: bool = False) -> dict[str, Any]:
    now = time.time()
    with _CACHE_LOCK:
        if not force and _CACHE["data"] is not None and now - _CACHE["at"] < 15:
            return _CACHE["data"]

    containers = get_container_states()

    airflow_ok, airflow_detail, airflow_payload = http_check("http://127.0.0.1:8082/health")
    dbt_ok, dbt_detail, _ = http_check("http://127.0.0.1:8081/")
    debezium_ok, debezium_detail, debezium_payload = http_check(
        "http://127.0.0.1:8083/connectors/ecommerce-mysql-connector/status"
    )

    connector_running = False
    if debezium_ok and isinstance(debezium_payload, dict):
        connector_running = (
            debezium_payload.get("connector", {}).get("state") == "RUNNING"
            and bool(debezium_payload.get("tasks"))
            and all(task.get("state") == "RUNNING" for task in debezium_payload.get("tasks", []))
        )

    stream = get_stream_status()

    s3_results: dict[str, dict[str, str]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = {
            pool.submit(check_s3_prefix, label, prefix): label
            for label, prefix in S3_PREFIXES.items()
        }
        for future in concurrent.futures.as_completed(futures):
            label = futures[future]
            try:
                s3_results[label] = future.result()
            except Exception as exc:
                s3_results[label] = {"label": label, "status": "Unavailable", "detail": str(exc)}

    running_containers = sum(1 for item in containers.values() if item["status"] == "running")
    overall = "Healthy" if (
        running_containers == len(CONTAINERS)
        and airflow_ok and dbt_ok and connector_running and stream["status"] == "Running"
    ) else "Attention needed"

    airflow_health = ""
    if isinstance(airflow_payload, dict):
        meta = airflow_payload.get("metadatabase", {}).get("status", "unknown")
        scheduler = airflow_payload.get("scheduler", {}).get("status", "unknown")
        airflow_health = f"Metadata: {meta} · Scheduler: {scheduler}"

    dag_files = list((ROOT / "airflow" / "dags").glob("*.py"))
    data = {
        "overall": overall,
        "updated": datetime.now().astimezone().strftime("%d %b %Y, %I:%M:%S %p %Z"),
        "containers": containers,
        "running_containers": running_containers,
        "container_total": len(CONTAINERS),
        "airflow": {"status": "Online" if airflow_ok else "Offline", "detail": airflow_health or airflow_detail},
        "dbt": {"status": "Online" if dbt_ok else "Offline", "detail": dbt_detail, "tests": get_dbt_test_summary()},
        "debezium": {"status": "Running" if connector_running else "Check", "detail": debezium_detail},
        "stream": stream,
        "s3": s3_results,
        "log": get_recent_log(),
        "dag_count": len(dag_files),
    }
    with _CACHE_LOCK:
        _CACHE["at"] = time.time()
        _CACHE["data"] = data
    return data


def pill(status: str) -> str:
    lower = status.lower()
    if any(word in lower for word in ("running", "online", "healthy", "objects present")):
        cls = "good"
    elif any(word in lower for word in ("empty", "not running", "offline", "unavailable", "unknown", "check", "attention")):
        cls = "warn"
    else:
        cls = "neutral"
    return f'<span class="pill {cls}">{html.escape(status)}</span>'


def service_card(title: str, state: dict[str, str], subtitle: str = "") -> str:
    status = state.get("status", "Unknown")
    detail = state.get("health", state.get("detail", ""))
    extra = f'<div class="muted small">{html.escape(subtitle)}</div>' if subtitle else ""
    return f"""
    <article class="card service">
      <div class="card-head"><h3>{html.escape(title)}</h3>{pill(status)}</div>
      {extra}
      <div class="muted small">{html.escape(detail or 'No additional detail')}</div>
    </article>"""


def render_page(data: dict[str, Any]) -> str:
    services = [
        service_card("MySQL 8.4", data["containers"].get("ecommerce-mysql", {}), "Operational database"),
        service_card("Apache Kafka", data["containers"].get("ecommerce-kafka", {}), "CDC event broker"),
        service_card("Debezium Connect", {"status": data["debezium"]["status"], "detail": data["debezium"]["detail"]}, "MySQL binlog connector"),
        service_card("Apache Spark", {"status": data["containers"].get("ecommerce-spark", {}).get("status", "Unknown"), "detail": data["stream"]["detail"]}, "Structured Streaming driver"),
        service_card("Apache Airflow", {"status": data["airflow"]["status"], "detail": data["airflow"]["detail"]}, f"{data['dag_count']} DAG Python files detected"),
        service_card("dbt Documentation", {"status": data["dbt"]["status"], "detail": data["dbt"]["tests"]}, "Local docs server · Athena adapter project"),
    ]

    s3_cards = []
    for label in S3_PREFIXES:
        item = data["s3"].get(label, {"status": "Unknown", "detail": "Not checked"})
        s3_cards.append(f"""
        <article class="card storage-card">
          <div class="card-head"><h3>{html.escape(label)}</h3>{pill(item['status'])}</div>
          <div class="path">{html.escape(item['detail'])}</div>
        </article>""")

    overall_class = "good" if data["overall"] == "Healthy" else "warn"
    log_text = html.escape(data["log"])
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="refresh" content="{REFRESH_SECONDS}">
<title>Secure E-commerce CDC Lakehouse</title>
<style>
:root{{--bg:#0b1220;--panel:#121d30;--panel2:#17243a;--line:#26364e;--text:#edf3fb;--muted:#9aabc1;--blue:#69a9ff;--green:#36d399;--amber:#f7bd55;}}
*{{box-sizing:border-box}} body{{margin:0;background:radial-gradient(circle at 15% -10%,#1d3b61 0,transparent 34%),var(--bg);color:var(--text);font-family:Segoe UI,Arial,sans-serif;}}
.wrap{{max-width:1220px;margin:auto;padding:34px 22px 48px}} .top{{display:flex;justify-content:space-between;align-items:flex-start;gap:18px;flex-wrap:wrap}}
.eyebrow{{color:var(--blue);font-size:12px;font-weight:700;letter-spacing:2px;text-transform:uppercase}} h1{{margin:8px 0 7px;font-size:clamp(26px,4vw,38px);letter-spacing:-1px}} .sub{{color:var(--muted);max-width:740px;line-height:1.55}}
.actions{{display:flex;gap:10px;flex-wrap:wrap}} .btn{{border:1px solid var(--line);border-radius:10px;padding:10px 14px;color:var(--text);text-decoration:none;background:var(--panel2);font-weight:600;font-size:13px}} .btn.primary{{background:#1e5fa8;border-color:#367dca}}
.statusbar{{margin:26px 0 18px;padding:16px 18px;background:linear-gradient(90deg,#132b42,#14243a);border:1px solid var(--line);border-radius:15px;display:flex;justify-content:space-between;align-items:center;gap:14px;flex-wrap:wrap}}
.statusleft{{display:flex;align-items:center;gap:12px}} .dot{{width:10px;height:10px;border-radius:50%;background:var(--green);box-shadow:0 0 16px var(--green)}} .dot.warn{{background:var(--amber);box-shadow:0 0 16px var(--amber)}}
.pill{{display:inline-block;border-radius:999px;padding:5px 9px;font-size:11px;font-weight:700;white-space:nowrap}} .good{{background:#123e35;color:#6ee7b7}} .warn{{background:#49371d;color:#ffd28a}} .neutral{{background:#27354a;color:#c4d1e2}}
.metrics{{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:13px;margin:16px 0 30px}} .metric,.card{{background:linear-gradient(145deg,var(--panel),#101a2b);border:1px solid var(--line);border-radius:14px}} .metric{{padding:17px}} .metric .value{{font-size:27px;font-weight:750;margin:6px 0}} .muted{{color:var(--muted)}} .small{{font-size:12px;line-height:1.5}}
section{{margin-top:27px}} .section-head{{display:flex;justify-content:space-between;align-items:end;gap:12px;margin-bottom:12px}} h2{{font-size:18px;margin:0}} .grid{{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:13px}} .card{{padding:16px;min-width:0}} .card-head{{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:13px}} h3{{font-size:14px;margin:0;font-weight:700}} .path{{font-size:11px;color:var(--muted);overflow-wrap:anywhere;line-height:1.5}}
.arch{{display:flex;align-items:center;gap:8px;flex-wrap:wrap;padding:17px;background:var(--panel);border:1px solid var(--line);border-radius:14px}} .node{{background:var(--panel2);border:1px solid #334b6c;border-radius:9px;padding:9px 12px;font-size:12px;font-weight:650}} .arrow{{color:var(--blue)}} pre{{white-space:pre-wrap;overflow-wrap:anywhere;background:#080e18;border:1px solid var(--line);padding:15px;border-radius:12px;color:#b8c8dc;font-size:11px;line-height:1.55;max-height:240px;overflow:auto}}
footer{{margin-top:28px;padding-top:16px;border-top:1px solid var(--line);color:var(--muted);font-size:11px;display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap}}
@media(max-width:850px){{.grid{{grid-template-columns:repeat(2,minmax(0,1fr))}}.metrics{{grid-template-columns:repeat(2,minmax(0,1fr))}}}} @media(max-width:560px){{.grid{{grid-template-columns:1fr}}.wrap{{padding:24px 14px}}}}
</style></head>
<body><main class="wrap">
<header class="top"><div><div class="eyebrow">Data Engineering · Lakehouse Control Center</div><h1>Secure E-commerce CDC Lakehouse</h1><div class="sub">A local, read-only operations dashboard for MySQL, Debezium, Kafka, Spark Structured Streaming, S3, Airflow and dbt.</div></div>
<nav class="actions"><a class="btn primary" href="/?refresh=1">Refresh status</a><a class="btn" href="http://localhost:8082" target="_blank">Open Airflow ↗</a><a class="btn" href="http://localhost:8081" target="_blank">Open dbt Docs ↗</a><a class="btn" href="http://localhost:8083" target="_blank">Debezium ↗</a></nav></header>
<div class="statusbar"><div class="statusleft"><span class="dot {' ' if overall_class == 'good' else 'warn'}"></span><div><strong>Project status: {html.escape(data['overall'])}</strong><div class="muted small">{data['running_containers']} of {data['container_total']} Docker containers running</div></div></div><div class="muted small">Last updated: {html.escape(data['updated'])} · Auto-refresh every {REFRESH_SECONDS}s</div>{pill(data['overall'])}</div>
<div class="metrics">
<div class="metric"><div class="muted small">Docker containers</div><div class="value">{data['running_containers']}/{data['container_total']}</div><div class="muted small">Expected services</div></div>
<div class="metric"><div class="muted small">Debezium connector</div><div class="value">{html.escape(data['debezium']['status'])}</div><div class="muted small">Connector and task status</div></div>
<div class="metric"><div class="muted small">Live Spark CDC</div><div class="value">{html.escape(data['stream']['status'])}</div><div class="muted small">Driver process detection</div></div>
<div class="metric"><div class="muted small">Airflow DAG files</div><div class="value">{data['dag_count']}</div><div class="muted small">Available in local dags folder</div></div>
</div>
<section><div class="section-head"><h2>Services</h2><span class="muted small">Container and endpoint health</span></div><div class="grid">{''.join(services)}</div></section>
<section><div class="section-head"><h2>Data lake storage · Amazon S3</h2><span class="muted small">Bucket: {BUCKET} · {AWS_REGION}</span></div><div class="grid">{''.join(s3_cards)}</div></section>
<section><div class="section-head"><h2>Pipeline architecture</h2><span class="muted small">Historical batch + live CDC</span></div><div class="arch"><span class="node">MySQL</span><span class="arrow">→</span><span class="node">Debezium</span><span class="arrow">→</span><span class="node">Kafka</span><span class="arrow">→</span><span class="node">Spark</span><span class="arrow">→</span><span class="node">S3 Bronze</span><span class="arrow">→</span><span class="node">Protected Silver</span><span class="arrow">→</span><span class="node">Glue / Athena / dbt</span></div></section>
<section><div class="section-head"><h2>dbt & streaming activity</h2><span class="muted small">Recent local test summary and application log signals</span></div><div class="grid"><article class="card"><div class="card-head"><h3>dbt latest run results</h3>{pill('Local file')}</div><div class="muted small">{html.escape(data['dbt']['tests'])}</div></article><article class="card" style="grid-column:span 2"><div class="card-head"><h3>Live Spark log summary</h3>{pill(data['stream']['status'])}</div><pre>{log_text}</pre></article></div></section>
<footer><span>Local-only dashboard · Read-only monitoring · No database or S3 writes are triggered by this page.</span><span>Secure E-commerce CDC Lakehouse</span></footer>
</main></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if self.path.split("?", 1)[0] == "/health":
            body = json.dumps({"status": "ok", "dashboard": "secure-ecommerce-lakehouse"}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        force = "refresh=1" in self.path
        data = build_snapshot(force=force)
        body = render_page(data).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args: Any) -> None:
        return


def main() -> None:
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"Project dashboard running at http://127.0.0.1:{PORT}", flush=True)
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
