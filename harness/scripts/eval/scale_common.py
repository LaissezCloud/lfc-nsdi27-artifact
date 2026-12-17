#!/usr/bin/env python3
from __future__ import annotations

import csv
import json
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
import textwrap
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, TextIO


SCRIPT_DIR = Path(__file__).resolve().parent
EVAL_ROOT = SCRIPT_DIR.parent.parent
EXPERIMENTS_DIR = EVAL_ROOT / "experiments"

BASE_URL = "http://localhost:4000"
MASTER_URL = f"{BASE_URL}/trade-orders/MASTER"
AUT_URL = f"{BASE_URL}/trade-orders/AUT"
ADMIN_APPS_URL = f"{BASE_URL}/apps"

LATENCY_RE = re.compile(
    r"Latency\s+([0-9.]+)(ns|us|µs|ms|s)\s+([0-9.]+)(ns|us|µs|ms|s)\s+([0-9.]+)(ns|us|µs|ms|s)\s+([0-9.]+)%"
)
RPS_RE = re.compile(r"Requests/sec:\s+([0-9.]+)")

DEFAULT_SCALE_CLUSTER_SIZES = "1,2,4,8,16,32,64,128,256,512,1024,2048,4096,8192,16384"
DEFAULT_SCALE_CONNECTIONS = "5"


@dataclass(frozen=True)
class ScaleMetrics:
    cluster_size: int
    connections: int
    avg_ms: float
    stdev_ms: float
    max_ms: float
    pct_within_1stdev: float
    requests_per_sec: float


@dataclass(frozen=True)
class ScenarioSpec:
    name: str
    plot_name: str
    plot_title: str
    lua_path: Path | None
    runner: Callable[..., str]


def ensure_tool(name: str) -> str:
    path = shutil.which(name)
    if path is None:
        raise FileNotFoundError(f"Required tool not found in PATH: {name}")
    return path


def parse_int_list(raw: str) -> list[int]:
    values = [int(part.strip()) for part in raw.split(",") if part.strip()]
    if not values:
        raise ValueError("Expected at least one integer value")
    return values


def log_line(logf: TextIO, message: str = "") -> None:
    logf.write(message)
    if not message.endswith("\n"):
        logf.write("\n")
    logf.flush()


def log_block(logf: TextIO, title: str, text: str) -> None:
    log_line(logf, f"===== {title} =====")
    if text:
        logf.write(text)
        if not text.endswith("\n"):
            logf.write("\n")
    else:
        log_line(logf, "<empty>")
    log_line(logf, f"===== end {title} =====")
    log_line(logf)


def _to_ms(value: float, unit: str) -> float:
    if unit == "s":
        return value * 1000.0
    if unit == "ms":
        return value
    if unit in {"us", "µs"}:
        return value / 1000.0
    if unit == "ns":
        return value / 1_000_000.0
    return value


def parse_wrk_metrics(text: str, cluster_size: int, connections: int) -> ScaleMetrics:
    latency_match = LATENCY_RE.search(text)
    if not latency_match:
        raise ValueError("Latency line not found in wrk output")
    avg, avg_u, stdev, stdev_u, max_v, max_u, pct = latency_match.groups()

    rps_match = RPS_RE.search(text)
    if not rps_match:
        raise ValueError("Requests/sec not found in wrk output")

    return ScaleMetrics(
        cluster_size=cluster_size,
        connections=connections,
        avg_ms=_to_ms(float(avg), avg_u),
        stdev_ms=_to_ms(float(stdev), stdev_u),
        max_ms=_to_ms(float(max_v), max_u),
        pct_within_1stdev=float(pct),
        requests_per_sec=float(rps_match.group(1)),
    )


def make_cluster_json(path: Path, size: int, price: float) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    nodes = []
    for i in range(size):
        idx = i + 1
        nodes.append(
            {
                "name": f"H100_{idx:06d}",
                "type": "H100",
                "geo": 0,
                "row": (i // 8) % 4,
                "rack": (i // 4) % 4,
                "slot": (i // 2) % 4,
                "scale_out": (i // 2) % 4,
                "scale_up": (i // 2) % 4,
                "socket": (i // 2) % 4,
                "numa": idx,
                "price": float(price),
            }
        )
    path.write_text(json.dumps(nodes, indent=2), encoding="utf-8")


def build_scheduler_binary(project_path: Path, scheduler: str, output_path: Path, logf: TextIO) -> None:
    if scheduler != "lfc":
        raise ValueError(f"EQ6 scale tests currently support only 'lfc', not {scheduler!r}")
    go_bin = ensure_tool("go")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    go_cache = output_path.parent.parent / ".gocache"
    go_cache.mkdir(parents=True, exist_ok=True)
    cmd = [go_bin, "build", "-o", str(output_path), "./apps/lfc-scheduler"]
    log_line(logf, "$ " + " ".join(cmd))
    env = os.environ.copy()
    env["GOCACHE"] = str(go_cache)
    result = subprocess.run(cmd, cwd=str(project_path), capture_output=True, text=True, env=env)
    log_block(logf, "go build stdout", result.stdout or "")
    log_block(logf, "go build stderr", result.stderr or "")
    if result.returncode != 0:
        raise subprocess.CalledProcessError(result.returncode, cmd)


def wait_for_server_ready(proc: subprocess.Popen[str], logf: TextIO, timeout_s: float = 15.0) -> None:
    deadline = time.time() + timeout_s
    url = MASTER_URL
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"Scheduler exited before becoming ready (rc={proc.returncode})")
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except urllib.error.URLError:
            time.sleep(0.2)
        except urllib.error.HTTPError as err:
            if err.code == 200:
                return
            time.sleep(0.2)
    raise TimeoutError("Timed out waiting for scaleTest scheduler to become ready")


def json_request(method: str, url: str, payload: object | None = None) -> tuple[int, str]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, method=method, data=data, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15.0) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode("utf-8", errors="replace")


def extract_first_order_id(text: str) -> str:
    payload = json.loads(text)
    if not isinstance(payload, list) or not payload:
        raise ValueError(f"Expected JSON list of order ids, got: {text}")
    return str(payload[0])


def extract_trading_account_id(text: str) -> str:
    payload = json.loads(text)
    if not isinstance(payload, str) or not payload:
        raise ValueError(f"Expected JSON string trading-account id, got: {text}")
    return payload


def ensure_scale_test_app(app_entity_external_id: str, logf: TextIO) -> str:
    create_url = f"{ADMIN_APPS_URL}/create/{app_entity_external_id}"
    status, body = json_request("POST", create_url)
    log_line(logf, f"Create app entity {app_entity_external_id}: status={status} body={body.strip()}")
    if status == 200:
        return extract_trading_account_id(body)
    if status == 400:
        lookup_url = f"{ADMIN_APPS_URL}/{app_entity_external_id}"
        lookup_status, lookup_body = json_request("GET", lookup_url)
        log_line(logf, f"Lookup app entity {app_entity_external_id}: status={lookup_status} body={lookup_body.strip()}")
        if lookup_status == 200:
            return extract_trading_account_id(lookup_body)
        raise RuntimeError(
            f"App entity {app_entity_external_id} already exists but lookup failed with status {lookup_status}: {lookup_body}"
        )
    raise RuntimeError(f"Create app entity {app_entity_external_id} failed with status {status}: {body}")


def wrk_threads_for_buy_anywhere(connections: int) -> int:
    return max(1, round(connections / 40)) if connections > 40 else 1


def wrk_threads_for_sell_random(connections: int) -> int:
    if connections > 20:
        return min(20, max(1, round(connections / 40)))
    return 1


def run_wrk_script(
    *,
    lua_path: Path,
    url: str,
    connections: int,
    duration: str,
    threads: int,
    env_extra: dict[str, str] | None = None,
    logf: TextIO,
) -> str:
    wrk_bin = ensure_tool("wrk")
    env = os.environ.copy()
    if env_extra:
        env.update(env_extra)
    cmd = [wrk_bin, "-t", str(threads), "-c", str(connections), "-d", duration, "-s", str(lua_path), url]
    log_line(logf, "$ " + " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True, env=env)
    log_block(logf, "wrk stdout", result.stdout or "")
    log_block(logf, "wrk stderr", result.stderr or "")
    if result.returncode != 0:
        raise subprocess.CalledProcessError(result.returncode, cmd, result.stdout, result.stderr)
    return result.stdout


def run_wrk_with_temp_lua(
    *,
    lua_source: str,
    url: str,
    connections: int,
    duration: str,
    threads: int,
    env_extra: dict[str, str] | None = None,
    logf: TextIO,
) -> str:
    fd, lua_name = tempfile.mkstemp(prefix="scale_wrk_", suffix=".lua")
    os.close(fd)
    lua_path = Path(lua_name)
    lua_path.write_text(lua_source, encoding="utf-8")
    try:
        return run_wrk_script(
            lua_path=lua_path,
            url=url,
            connections=connections,
            duration=duration,
            threads=threads,
            env_extra=env_extra,
            logf=logf,
        )
    finally:
        try:
            lua_path.unlink()
        except FileNotFoundError:
            pass


def run_wrk_cancel_once(
    *,
    lua_path: Path,
    ids: list[str],
    base_url: str,
    base_path: str,
    connections: int,
    duration: str,
    logf: TextIO,
) -> str:
    wrk_bin = ensure_tool("wrk")
    fd, ids_file_name = tempfile.mkstemp(prefix="scale_ids_", suffix=".txt")
    os.close(fd)
    ids_file = Path(ids_file_name)
    ids_file.write_text("\n".join(ids), encoding="utf-8")

    cmd = [
        wrk_bin,
        "-t",
        "1",
        "-c",
        str(connections),
        "-d",
        duration,
        "-s",
        str(lua_path),
        base_url,
        "--",
        str(ids_file),
        base_path,
    ]
    log_line(logf, "$ " + " ".join(cmd))

    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        assert proc.stdout is not None
        lines: list[str] = []
        for line in proc.stdout:
            lines.append(line)
            if "WRK_DONE" in line:
                proc.send_signal(signal.SIGINT)
        proc.wait(timeout=5)
        output = "".join(lines)
        log_block(logf, "wrk stdout+stderr", output)
        if proc.returncode not in (0, -signal.SIGINT):
            raise subprocess.CalledProcessError(proc.returncode or 1, cmd, output)
        return "\n".join(
            line for line in output.splitlines()
            if "Requests/sec" in line or "Latency" in line
        )
    finally:
        try:
            ids_file.unlink()
        except FileNotFoundError:
            pass


def seed_buy_pressure_for_account(trading_account_id: str, cluster_size: int, logf: TextIO, amount: int = 250000) -> None:
    payload = [
        {
            "Instrument": "H100",
            "locality": "Anywhere",
            "relTo": "",
            "side": "BUY",
            "type": "LIMIT",
            "timeInForce": "GTC",
            "amount": amount,
            "price": 2.0,
        }
    ]
    trading_url = f"{BASE_URL}/trade-orders/{trading_account_id}"
    for idx in range(cluster_size):
        status, body = json_request("POST", trading_url, payload)
        log_line(
            logf,
            f"{trading_account_id} seed BUY {idx + 1}/{cluster_size}: status={status} body={body.strip()}",
        )
        if status != 200:
            raise RuntimeError(f"{trading_account_id} BUY seed failed with status {status}: {body}")


def create_cancel_ids(total_orders: int, logf: TextIO) -> list[str]:
    payload = [
        {
            "Instrument": "H100",
            "locality": "Anywhere",
            "relTo": "",
            "side": "BUY",
            "type": "LIMIT",
            "timeInForce": "GTC",
            "amount": 1,
            "price": 2.0,
        }
    ]
    ids: list[str] = []
    for idx in range(total_orders):
        status, body = json_request("POST", MASTER_URL, payload)
        if status != 200:
            raise RuntimeError(f"Cancel-id seed failed with status {status}: {body}")
        order_id = extract_first_order_id(body)
        ids.append(order_id)
        if idx < 5 or idx == total_orders - 1:
            log_line(logf, f"MASTER seed cancel id {idx + 1}/{total_orders}: {order_id}")
    if total_orders > 6:
        log_line(logf, f"Generated {len(ids)} cancellable MASTER orders")
    return ids


def run_buylimit_none(*, cluster_size: int, connections: int, duration: str, logf: TextIO, experiments_dir: Path, **_: object) -> str:
    lua_path = experiments_dir / "AUT_buy_anywhere.lua"
    return run_wrk_script(
        lua_path=lua_path,
        url=AUT_URL,
        connections=connections,
        duration=duration,
        threads=wrk_threads_for_buy_anywhere(connections),
        logf=logf,
    )


def run_selllimit_buy(*, cluster_size: int, connections: int, duration: str, logf: TextIO, experiments_dir: Path, **_: object) -> str:
    benchbuy_taid = ensure_scale_test_app("BENCHBUY", logf)
    seed_buy_pressure_for_account(benchbuy_taid, cluster_size, logf)
    lua_source = textwrap.dedent(
        """\
        wrk.method = "POST"
        wrk.headers["Content-Type"] = "application/json"
        local max_n = tonumber(os.getenv("WRK_MAX_N") or "100000")

        function setup(thread)
          thread:set("seed", os.time() * 101)
          thread:set("max_n", max_n)
        end

        function init(args)
          local s = wrk.thread:get("seed")
          max_n   = wrk.thread:get("max_n")
          math.randomseed(s)
        end

        local function build_body()
          local id = math.random(1, max_n)
          local instrument = string.format("H100_%06d", id)
          return string.format([[
        [
          {
            "Instrument":  "%s",
            "locality":    "",
            "relTo":       "",
            "side":        "SELL",
            "type":        "LIMIT",
            "timeInForce": "GTC",
            "amount":      1,
            "price":       2.0
          }
        ]
        ]], instrument)
        end

        request = function()
          return wrk.format(nil, nil, nil, build_body())
        end
        """
    )
    return run_wrk_with_temp_lua(
        lua_source=lua_source,
        url=AUT_URL,
        connections=connections,
        duration=duration,
        threads=wrk_threads_for_sell_random(connections),
        env_extra={"WRK_MAX_N": str(cluster_size)},
        logf=logf,
    )


def run_cancel_buy(
    *,
    cluster_size: int,
    connections: int,
    duration: str,
    logf: TextIO,
    experiments_dir: Path,
    cancel_order_count: int | None = None,
    **_: object,
) -> str:
    total_orders = cancel_order_count if cancel_order_count is not None else max(cluster_size, cluster_size * max(1, round(40000 / cluster_size)))
    ids = create_cancel_ids(total_orders, logf)
    lua_path = experiments_dir / "AUT_cancel_once.lua"
    return run_wrk_cancel_once(
        lua_path=lua_path,
        ids=ids,
        base_url=BASE_URL,
        base_path="/trade-orders/MASTER/id/",
        connections=connections,
        duration=duration,
        logf=logf,
    )


SCENARIOS: dict[str, ScenarioSpec] = {
    "buylimitNone": ScenarioSpec(
        name="buylimitNone",
        plot_name="mb_eq6_1_scalability_buylimitNone",
        plot_title="BUY LIMIT Anywhere",
        lua_path=Path("AUT_buy_anywhere.lua"),
        runner=run_buylimit_none,
    ),
    "selllimitBuy": ScenarioSpec(
        name="selllimitBuy",
        plot_name="mb_eq6_1_scalability_selllimitBuy",
        plot_title="SELL LIMIT to Queued BUY",
        lua_path=Path("AUT_sell_random.lua"),
        runner=run_selllimit_buy,
    ),
    "cancelBuy": ScenarioSpec(
        name="cancelBuy",
        plot_name="mb_eq6_1_scalability_cancelBuy",
        plot_title="CANCEL Resting BUY",
        lua_path=Path("AUT_cancel_once.lua"),
        runner=run_cancel_buy,
    ),
}


def launch_scheduler(
    *,
    binary_path: Path,
    project_path: Path,
    cluster_path: Path,
    stdout_path: Path,
    stderr_path: Path,
    logf: TextIO,
) -> tuple[subprocess.Popen[str], TextIO, TextIO]:
    stdout_path.parent.mkdir(parents=True, exist_ok=True)
    stderr_path.parent.mkdir(parents=True, exist_ok=True)
    stdout_f = stdout_path.open("w", encoding="utf-8")
    stderr_f = stderr_path.open("w", encoding="utf-8")
    cmd = [str(binary_path), "--scaleTest", "--clustconf", str(cluster_path)]
    log_line(logf, "$ " + " ".join(cmd))
    proc = subprocess.Popen(
        cmd,
        cwd=str(project_path),
        stdout=stdout_f,
        stderr=stderr_f,
        text=True,
    )
    return proc, stdout_f, stderr_f


def terminate_scheduler(proc: subprocess.Popen[str], logf: TextIO, stdout_f: TextIO, stderr_f: TextIO) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    log_line(logf, f"scheduler exit code: {proc.returncode}")
    stdout_f.close()
    stderr_f.close()


def run_single_scale_point(
    *,
    project_path: Path,
    scheduler: str,
    scenario: str,
    cluster_size: int,
    connections: int,
    duration: str,
    price: float,
    binary_path: Path,
    runtime_dir: Path,
    logf: TextIO,
    cancel_order_count: int | None = None,
) -> ScaleMetrics:
    scenario_spec = SCENARIOS[scenario]
    cluster_path = runtime_dir / f"cluster_cs{cluster_size}_conn{connections}.json"
    make_cluster_json(cluster_path, cluster_size, price)

    stdout_path = runtime_dir / f"scheduler_{scenario}_cs{cluster_size}_conn{connections}.stdout.log"
    stderr_path = runtime_dir / f"scheduler_{scenario}_cs{cluster_size}_conn{connections}.stderr.log"
    proc, stdout_f, stderr_f = launch_scheduler(
        binary_path=binary_path,
        project_path=project_path,
        cluster_path=cluster_path,
        stdout_path=stdout_path,
        stderr_path=stderr_path,
        logf=logf,
    )
    try:
        wait_for_server_ready(proc, logf)
        log_line(
            logf,
            f"Running scenario={scenario} cluster_size={cluster_size} connections={connections} duration={duration}",
        )
        wrk_out = scenario_spec.runner(
            cluster_size=cluster_size,
            connections=connections,
            duration=duration,
            logf=logf,
            experiments_dir=EXPERIMENTS_DIR,
            cancel_order_count=cancel_order_count,
            scheduler=scheduler,
        )
        metrics = parse_wrk_metrics(wrk_out, cluster_size=cluster_size, connections=connections)
        log_line(
            logf,
            (
                f"Parsed metrics: avg_ms={metrics.avg_ms:.6f} "
                f"stdev_ms={metrics.stdev_ms:.6f} max_ms={metrics.max_ms:.6f} "
                f"pct_within_1stdev={metrics.pct_within_1stdev:.2f} "
                f"requests_per_sec={metrics.requests_per_sec:.2f}"
            ),
        )
        return metrics
    finally:
        terminate_scheduler(proc, logf, stdout_f, stderr_f)


def run_scale_probe(
    *,
    project_path: Path,
    scheduler: str,
    results_dir: Path,
    price: float,
    binary_path: Path,
    duration: str = "1s",
) -> Path:
    logs_dir = results_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    log_path = logs_dir / "probe_scaleTest.log"
    runtime_dir = results_dir / "probe_runtime"
    runtime_dir.mkdir(parents=True, exist_ok=True)

    with log_path.open("w", encoding="utf-8") as logf:
        log_line(logf, f"scaleTest probe for scheduler={scheduler}")
        for scenario in ("buylimitNone", "selllimitBuy", "cancelBuy"):
            log_line(logf)
            log_line(logf, f"### probe scenario={scenario}")
            kwargs = {"cancel_order_count": 32} if scenario == "cancelBuy" else {}
            run_single_scale_point(
                project_path=project_path,
                scheduler=scheduler,
                scenario=scenario,
                cluster_size=4,
                connections=5,
                duration=duration,
                price=price,
                binary_path=binary_path,
                runtime_dir=runtime_dir,
                logf=logf,
                **kwargs,
            )
    return log_path


def write_metrics_csv(output_path: Path, rows: list[ScaleMetrics]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "cluster_size",
                "connections",
                "avg_ms",
                "stdev_ms",
                "max_ms",
                "pct_within_1stdev",
                "requests_per_sec",
            ]
        )
        for row in rows:
            writer.writerow(
                [
                    row.cluster_size,
                    row.connections,
                    f"{row.avg_ms:.6f}",
                    f"{row.stdev_ms:.6f}",
                    f"{row.max_ms:.6f}",
                    f"{row.pct_within_1stdev:.2f}",
                    f"{row.requests_per_sec:.2f}",
                ]
            )
