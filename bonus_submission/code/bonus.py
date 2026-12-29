"""Start the two Spark workers and record each executor's actual work."""
import ipaddress
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from urllib.request import build_opener, ProxyHandler

import pyspark

ROOT = Path(__file__).resolve().parent
HOME = Path(pyspark.__file__).resolve().parent
HTTP = build_opener(ProxyHandler({}))
PROCESSES = []
os.chdir(ROOT)


def read_json(address):
    with HTTP.open(address, timeout=4) as response:
        return json.load(response)


def wait_for(check, seconds, message):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        for name, process in PROCESSES:
            if process.poll() is not None:
                raise RuntimeError(f"{name} stopped. See logs/{name}.log")
        try:
            result = check()
            if result:
                return result
        except (OSError, ValueError):
            pass
        time.sleep(2)
    raise RuntimeError(message)


def local_ip(target):
    # Ask the OS for the route. No UDP data is sent.
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect((target, 7077))
        return sock.getsockname()[0]


def check_ip(value):
    ip = ipaddress.IPv4Address(value)
    if not any(ip in ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")):
        raise ValueError("Use the private IPv4 address of the Wi-Fi adapter, from ipconfig.")
    return str(ip)


def start(name, *args):
    program = HOME / "bin" / ("spark-class.cmd" if os.name == "nt" else "spark-class")
    cls = "org.apache.spark.deploy." + name + "." + name.title()
    with open(f"logs/{name}.log", "w") as log:
        proc = subprocess.Popen([str(program), cls, *args], stdout=log, stderr=subprocess.STDOUT)
    PROCESSES.append((name, proc))


def stop():
    for _, proc in reversed(PROCESSES):
        if proc.poll() is not None:
            continue
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True)
        else:
            proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()


def setup(host):
    os.environ.update(SPARK_HOME=str(HOME), SPARK_LOCAL_IP=host, SPARK_LOCAL_HOSTNAME=host,
                      SPARK_DAEMON_MEMORY="512m", SPARK_MASTER_OPTS="-Dspark.master.rest.enabled=false",
                      PYSPARK_PYTHON=sys.executable, PYSPARK_SUBMIT_ARGS="--driver-memory 1536m pyspark-shell",
                      OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    Path("logs").mkdir(exist_ok=True)
    Path("work").mkdir(exist_ok=True)


def worker(host, master, role):
    start("worker", "--host", host, "--port", str(7077+role), "--webui-port", str(8080+role),
          "--cores", "1", "--memory", "1g", "--work-dir", str(ROOT / "work"),
          f"spark://{master}:7077")


def execute(master, workers, path):
    from pyspark.sql import SparkSession
    import project
    spark = (SparkSession.builder.appName("CMP735 - two laptop recommender")
             .master(f"spark://{master}:7077")
             .config("spark.driver.host", master).config("spark.driver.bindAddress", master)
             .config("spark.driver.port", "7100").config("spark.driver.blockManager.port", "7101")
             .config("spark.blockManager.port", "7102").config("spark.ui.port", "4040")
             .config("spark.cores.max", "2").config("spark.executor.cores", "1")
             .config("spark.executor.memory", "1g").config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    try:
        sc = spark.sparkContext
        sc.setLogLevel("ERROR")
        ui = sc.uiWebUrl
        endpoint = f"{ui}/api/v1/applications/{sc.applicationId}/executors"
        hosts = {w["host"] for w in workers}
        def executors():
            rows = [r for r in read_json(endpoint) if r["id"] != "driver" and r["isActive"]]
            return rows if {r["hostPort"].rsplit(":", 1)[0] for r in rows} == hosts else None

        print("Waiting for one executor on each laptop...", flush=True)
        before = wait_for(executors, 120, "Missing executor. Check Java firewall access and logs on both laptops.")
        output = Path("evidence") / sc.applicationId
        output.mkdir(parents=True, exist_ok=True)
        data = {"application": sc.applicationId, "master": sc.master, "spark": spark.version,
                "driver": socket.gethostname(), "input": path.name, "source_commit": "5bf5ec3",
                "scope": "One staged shard. Feature engineering, K-Means and implicit ALS.",
                "start_utc": datetime.now(timezone.utc).isoformat(), "workers": workers, "stages": []}
        print(f"Executors ready. Take screenshots now or at the end.\n{ui}/executors/", flush=True)
        last_time = time.monotonic()
        counts = {r["id"]: r["completedTasks"] for r in before}

        def report(name, **metrics):
            nonlocal last_time
            now = time.monotonic()
            rows = wait_for(executors, 15, "A worker was lost. Check the logs and rerun.")
            tasks = {}
            for r in rows:
                if r["id"] not in counts:
                    raise RuntimeError("An executor restarted during this run. Check the logs and rerun.")
                tasks[r["hostPort"]] = r["completedTasks"] - counts[r["id"]]
                counts[r["id"]] = r["completedTasks"]
            record = dict(stage=name, elapsed_s=round(now-last_time, 2), completed_tasks=tasks, **metrics)
            data["stages"].append(record)
            print(json.dumps(record), flush=True)
            last_time = time.monotonic()

        project.run(spark, path, report)
        final = wait_for(executors, 15, "Executors unavailable. Check logs.")
        data["end_utc"] = datetime.now(timezone.utc).isoformat()
        data["executors"] = [{k:r[k] for k in ("id","hostPort","totalCores","completedTasks","failedTasks")}
                             for r in final]
        data["two_hosts_completed_tasks"] = len(hosts) == 2 and all(
            sum(s["completed_tasks"].get(r["hostPort"],0) for s in data["stages"]) > 0 for r in final)
        (output/"run.json").write_text(json.dumps(data, indent=2), encoding="utf-8")
        (output/"executors.json").write_text(json.dumps(final, indent=2), encoding="utf-8")
        print("\nTask counts by executor", flush=True)
        for row in data["executors"]:
            print(row["hostPort"], "completed", row["completedTasks"], "failed", row["failedTasks"])
        print("Evidence saved in", output.resolve())
        if not data["two_hosts_completed_tasks"]:
            raise RuntimeError("Both hosts must complete tasks. Check the worker logs before using this run.")
        print(f"Both workers completed tasks.\n1. http://{master}:8080\n2. {ui}/executors/")
        input("Take screenshots of both pages. Press Enter only when finished. ")
    finally:
        spark.stop()


def main(role):
    if role == 2:
        master = check_ip(input("Enter Laptop 1 IPv4 address: ").strip())
        host = check_ip(local_ip(master))
        if master == host:
            raise ValueError("Run Laptop 2 on the other physical computer.")
        setup(host)
        print(f"Laptop 2: {socket.gethostname()} | {host} | connecting to {master}:7077")
        with socket.create_connection((master, 7077), timeout=10):
            pass
        worker(host, master, role)
        wait_for(lambda: read_json(f"http://{host}:8082/json/"), 60, "See logs/worker.log")
        print(f"Worker started. Open http://{host}:8082 to see activity.")
        input("Leave this open until Laptop 1 finishes and saves the evidence. Then press Enter. ")
        return

    files = list(ROOT.glob("*.parquet"))
    if len(files) != 1:
        raise ValueError("Put exactly one part-*.parquet from the notebook's October stage folder next to bonus.py.")
    try:
        suggestion = check_ip(local_ip("192.0.2.1"))
    except (OSError, ValueError):
        suggestion = ""
    master = check_ip(input(f"Your Laptop 1 Wi-Fi IPv4 [press Enter for {suggestion}]: ").strip() or suggestion)
    setup(master)
    print("Starting the Spark master and first worker...", flush=True)
    start("master", "--host", master, "--port", "7077", "--webui-port", "8080")
    status = f"http://{master}:8080/json/"
    wait_for(lambda: read_json(status), 60, "See logs/master.log. Check port 8080 and your Wi-Fi IP.")
    worker(master, master, role)
    print(f"\nOn Laptop 2, run Laptop2.cmd and enter  {master}\nMaster UI: http://{master}:8080",flush=True)
    def both():
        workers = [r for r in read_json(status)["workers"] if r["state"] == "ALIVE"]
        if len(workers) == 2 and len({w["host"] for w in workers}) == 2 and master in {w["host"] for w in workers}:
            return [{k:w[k] for k in ("id","host","port","cores","memory","state")} for w in workers]
    workers = wait_for(both, 900, "Need two workers on distinct hosts. Check the private network and logs.")
    print("Workers:", [w["host"] for w in workers])
    execute(master, workers, files[0])


if __name__ == "__main__":
    try:
        main(int(sys.argv[1]))
    finally:
        stop()
