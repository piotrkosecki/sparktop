#!/usr/bin/env python3
"""sparktop: an agentless terminal monitor for a cluster of NVIDIA Sparks.

Python 3.9+ standard library only. Remote code is streamed over existing SSH.
No CUDA contexts, listeners, root privileges or changes to SSH trust are needed.
"""
import argparse
import base64
import collections
import concurrent.futures
import csv
import glob
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import selectors
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time

VERSION = "0.2.2"
STOP = threading.Event()
REFRESH = threading.Event()
MAX_NODES = 128
MAX_LINE = 2 * 1024 * 1024
SSH_OPTIONS = ["-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5",
               "-o", "ConnectionAttempts=1", "-o", "StrictHostKeyChecking=yes",
               "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=2",
               "-o", "ForwardAgent=no", "-o", "ClearAllForwardings=yes",
               "-o", "RequestTTY=no", "-o", "RemoteCommand=none"]


def clean(value, limit=240):
    return "".join(c if c.isprintable() else " " for c in str(value))[:limit]


def number(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (ValueError, TypeError):
        return None


def read(path, default=""):
    try:
        return Path(path).read_text(errors="replace").strip()
    except OSError:
        return default


def run(argv, timeout=3):
    try:
        p = subprocess.run(argv, capture_output=True, text=True, timeout=timeout,
                           env={**os.environ, "LC_ALL": "C"})
        if p.returncode:
            return "", clean(p.stderr or p.stdout or f"exit {p.returncode}")
        return p.stdout, ""
    except (OSError, subprocess.TimeoutExpired) as exc:
        return "", clean(str(exc))


def emit(value):
    print(json.dumps(value, separators=(",", ":"), allow_nan=False), flush=True)


def source():
    return globals().get("_SOURCE") or Path(__file__).read_text()


def target(value):
    # A target is data, never a shell fragment or an SSH option.
    if not re.fullmatch(r"[A-Za-z0-9_:][A-Za-z0-9_.:@%+\-]*", value):
        raise ValueError(f"Invalid SSH target: {clean(value)}")
    return value


def rate(current, previous, elapsed):
    if current is None or previous is None or elapsed <= 0 or current < previous:
        return None
    return (current - previous) / elapsed


def memory_info(text):
    values = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[1].isdigit():
            values[parts[0].rstrip(":")] = int(parts[1]) * 1024
    total, available = values.get("MemTotal"), values.get("MemAvailable")
    return {"total": total, "available": available,
            "used": max(0, total - available) if total is not None and available is not None else None,
            "swap_total": values.get("SwapTotal"),
            "swap_used": max(0, values.get("SwapTotal", 0) - values.get("SwapFree", 0)),
            "cache": values.get("Cached")}


def cpu_counters(text):
    for line in text.splitlines():
        if line.startswith("cpu "):
            v = [int(x) for x in line.split()[1:9]]  # guest time is already in user/nice
            return sum(v), v[3] + v[4]
    return None


GPU_FIELDS = ["index", "uuid", "name", "utilization.gpu", "utilization.memory",
              "temperature.gpu", "power.draw", "power.limit", "clocks.current.sm",
              "clocks.current.memory", "memory.total", "memory.used", "fan.speed"]
GPU_KEYS = ["index", "uuid", "name", "util", "memory_util", "temperature", "power",
            "power_limit", "clock", "memory_clock", "memory_total_mib", "memory_used_mib", "fan"]


def parse_gpus(text):
    result = []
    for row in csv.reader(text.splitlines(), skipinitialspace=True):
        if len(row) != len(GPU_KEYS):
            continue
        gpu = {k: clean(v) if k in ("uuid", "name") else number(v)
               for k, v in zip(GPU_KEYS, row)}
        if gpu["uuid"].startswith("GPU-"):
            result.append(gpu)
    return result


class Sampler:
    def __init__(self):
        self.previous = {}
        self.process_previous = {}
        self.cpu_previous = None
        self.last = None
        self.seq = 0
        self.hostname = socket.gethostname()

    def networks(self, elapsed):
        result = []
        current = {}
        for p in sorted(Path("/sys/class/net").glob("*")):
            # Physical NICs only: do not count a VLAN and its parent twice.
            if not (p / "device").exists() or read(p / "operstate") != "up":
                continue
            rx = number(read(p / "statistics/rx_bytes"))
            tx = number(read(p / "statistics/tx_bytes"))
            key = "net:" + p.name
            old = self.previous.get(key, (None, None))
            current[key] = (rx, tx)
            speed = number(read(p / "speed"))
            result.append({"name": p.name, "kind": "net", "rx": rate(rx, old[0], elapsed),
                           "tx": rate(tx, old[1], elapsed),
                           "speed_mbps": speed if speed and speed > 0 else None})
        for p in sorted(Path("/sys/class/infiniband").glob("*/ports/*")):
            if not read(p / "state").startswith("4:"):
                continue
            key = "rdma:" + p.parents[1].name + "/" + p.name
            rx = number(read(p / "counters/port_rcv_data"))
            tx = number(read(p / "counters/port_xmit_data"))
            rx = rx * 4 if rx is not None else None
            tx = tx * 4 if tx is not None else None
            old = self.previous.get(key, (None, None))
            current[key] = (rx, tx)
            result.append({"name": key[5:], "kind": "rdma", "rx": rate(rx, old[0], elapsed),
                           "tx": rate(tx, old[1], elapsed), "link": clean(read(p / "rate"))})
        self.previous = current
        return result

    def processes(self, elapsed):
        out, error = run(["nvidia-smi", "--query-compute-apps=gpu_uuid,pid,process_name,used_gpu_memory",
                          "--format=csv,noheader,nounits"])
        result, current = [], {}
        for row in csv.reader(out.splitlines(), skipinitialspace=True):
            if len(row) != 4 or not row[1].strip().isdigit():
                continue
            uuid, pid, name, gpu_mem = row
            pid = int(pid)
            info = {"gpu_uuid": uuid, "pid": pid, "name": clean(Path(name).name),
                    "gpu_memory_mib": number(gpu_mem), "cpu": None, "rss": None}
            stat = read(f"/proc/{pid}/stat")
            try:
                # comm may contain spaces and parentheses. The final ')' ends it.
                fields = stat[stat.rindex(")") + 2:].split()
                ticks, start = int(fields[11]) + int(fields[12]), fields[19]
                key = (pid, start)
                old = self.process_previous.get(key)
                cpu = rate(ticks, old, elapsed)
                info["cpu"] = cpu * 100 / os.sysconf("SC_CLK_TCK") if cpu is not None else None
                info["rss"] = int(fields[21]) * os.sysconf("SC_PAGE_SIZE")
                current[key] = ticks
            except (ValueError, IndexError, OSError):
                pass  # exited process or /proc permissions; GPU attribution is still useful
            result.append(info)
        self.process_previous = current
        return result, error

    def sample(self):
        now = time.monotonic()
        elapsed = now - self.last if self.last is not None else 0
        self.last = now
        self.seq += 1
        cpu = cpu_counters(read("/proc/stat"))
        cpu_percent = None
        if cpu and self.cpu_previous:
            total = cpu[0] - self.cpu_previous[0]
            idle = cpu[1] - self.cpu_previous[1]
            if total > 0 and 0 <= idle <= total:
                cpu_percent = 100 * (1 - idle / total)
        self.cpu_previous = cpu
        networks = self.networks(elapsed)
        out, gpu_error = run(["nvidia-smi", "--query-gpu=" + ",".join(GPU_FIELDS),
                              "--format=csv,noheader,nounits"])
        gpus = parse_gpus(out)
        processes, process_error = self.processes(elapsed) if gpus else ([], "")
        pressure = {}
        for line in read("/proc/pressure/memory").splitlines():
            parts = line.split()
            if len(parts) > 1:
                pressure[parts[0]] = number(parts[1].partition("=")[2])
        errors = {}
        if gpu_error:
            errors["gpu"] = gpu_error
        elif not gpus:
            errors["gpu"] = "No NVIDIA GPUs reported"
        if process_error:
            errors["processes"] = process_error
        identity = ",".join(sorted(g["uuid"] for g in gpus)) or self.hostname
        return {"hostname": self.hostname, "identity": identity, "seq": self.seq,
                "timestamp": time.time(), "cpu": cpu_percent, "cpus": os.cpu_count(),
                "load": list(os.getloadavg()), "memory": memory_info(read("/proc/meminfo")),
                "pressure": pressure, "gpus": gpus, "processes": processes,
                "networks": networks, "errors": errors,
                "is_spark": any("GB10" in g["name"].upper() for g in gpus)}


def parent_watch():
    # An EOF or missing heartbeat also cleans up remote collectors after disconnect.
    last = [time.monotonic()]

    def reader():
        try:
            while not STOP.is_set():
                line = sys.stdin.buffer.readline(256)
                if not line:
                    break
                last[0] = time.monotonic()
                if line.strip() == b"refresh":
                    REFRESH.set()
        finally:
            STOP.set()

    def watchdog():
        while not STOP.wait(2):
            if time.monotonic() - last[0] > 20:
                STOP.set()

    threading.Thread(target=reader, daemon=True).start()
    threading.Thread(target=watchdog, daemon=True).start()


def worker(interval):
    sampler = Sampler()
    while not STOP.is_set():
        started = time.monotonic()
        emit(sampler.sample())
        STOP.wait(max(0.05, interval - (time.monotonic() - started)))


class Channel:
    """One persistent JSON stream, with bounded reads, heartbeats and reconnects."""
    def __init__(self, host, args, port=None):
        self.host, self.args, self.port = host, args, port
        self.value, self.received, self.status, self.error = None, 0.0, "connecting", ""
        self.lock = threading.Lock()
        self.write_lock = threading.Lock()
        self.stop = threading.Event()
        self.proc = None
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def snapshot(self):
        with self.lock:
            return self.value, self.received, self.status, self.error

    def send(self, message):
        with self.write_lock:
            p = self.proc
            if p and p.stdin and p.poll() is None:
                try:
                    p.stdin.write(message.encode() + b"\n")
                    p.stdin.flush()
                except (OSError, ValueError):
                    pass

    def command(self):
        boot = ("import base64,sys; s=base64.b64decode(sys.stdin.buffer.readline()).decode(); "
                "exec(compile(s,'<sparktop>','exec'),"
                "{'__name__':'__main__','__file__':'<sparktop>','_SOURCE':s})")
        cmd = ["python3", "-u", "-c", boot, *self.args, "--parent-pipe"]
        if self.host is not None:
            return ["ssh", *SSH_OPTIONS, *(["-p", str(self.port)] if self.port else []),
                    target(self.host), shlex.join(cmd)]
        return [sys.executable, *cmd[1:]]

    def end_process(self):
        p = self.proc
        if p is None:
            return
        with self.write_lock:
            try:
                p.stdin.close()
            except (OSError, ValueError, AttributeError):
                pass
        try:
            p.wait(timeout=0.6)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(p.pid, signal.SIGTERM)
                p.wait(timeout=1)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                p.wait()
        for stream in (p.stdout, p.stderr):
            if stream:
                stream.close()
        self.proc = None

    def loop(self):
        delay = 1
        while not self.stop.is_set() and not STOP.is_set():
            with self.lock:
                self.status = "connecting"
            error = "stream closed"
            try:
                self.proc = subprocess.Popen(self.command(), stdin=subprocess.PIPE,
                                             stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                             start_new_session=True, bufsize=0)
                self.send(base64.b64encode(source().encode()).decode())
                with selectors.DefaultSelector() as selector:
                    selector.register(self.proc.stdout, selectors.EVENT_READ, "out")
                    selector.register(self.proc.stderr, selectors.EVENT_READ, "err")
                    buf = b""
                    heartbeat = last_output = time.monotonic()
                    while not self.stop.is_set() and not STOP.is_set():
                        now = time.monotonic()
                        if now - heartbeat >= 2:
                            self.send("ping")
                            heartbeat = now
                        if now - last_output > max(25, float(self.args[self.args.index("--interval") + 1]) * 4):
                            error = "No telemetry received; reconnecting"
                            break
                        for key, _ in selector.select(0.2):
                            chunk = os.read(key.fileobj.fileno(), 65536)
                            if not chunk:
                                selector.unregister(key.fileobj)
                                continue
                            if key.data == "err":
                                error = clean(chunk.decode(errors="replace"))
                                continue
                            buf += chunk
                            if len(buf) > MAX_LINE:
                                raise ValueError("Telemetry frame exceeded size limit")
                            while b"\n" in buf:
                                line, buf = buf.split(b"\n", 1)
                                try:
                                    value = json.loads(line)
                                except (ValueError, UnicodeError):
                                    continue  # SSH login banners are not telemetry
                                if not isinstance(value, dict) or not ("seq" in value or "nodes" in value):
                                    continue
                                last_output = time.monotonic()
                                with self.lock:
                                    self.value, self.received = value, last_output
                                    self.status, self.error = "online", ""
                                delay = 1
                        if self.proc.poll() is not None or not selector.get_map():
                            break
            except (OSError, ValueError) as exc:
                error = clean(exc)
            finally:
                self.end_process()
            with self.lock:
                self.status, self.error = "offline", error
            if self.stop.wait(delay):
                break
            delay = min(30, delay * 2)

    def close(self):
        self.stop.set()
        self.thread.join(timeout=3)


def ssh_aliases(path=None, seen=None):
    """Read only SSH config directives; never identities or known-host contents."""
    path = Path(path or Path.home() / ".ssh/config").expanduser()
    seen = seen if seen is not None else set()
    if str(path) in seen or len(seen) > 64:
        return []
    seen.add(str(path))
    aliases = []
    for line in read(path).splitlines():
        try:
            parts = shlex.split(line.replace("=", " ", 1), comments=True)
        except ValueError:
            continue
        if not parts:
            continue
        if parts[0].lower() == "host":
            for name in parts[1:]:
                if not any(c in name for c in "*?!"):
                    try:
                        aliases.append(target(name))
                    except ValueError:
                        pass
        elif parts[0].lower() == "include":
            for pattern in parts[1:]:
                pattern = os.path.expanduser(pattern)
                if not os.path.isabs(pattern):
                    pattern = str(Path.home() / ".ssh" / pattern)
                for included in sorted(glob.glob(pattern)):
                    aliases.extend(ssh_aliases(included, seen))
    return list(dict.fromkeys(aliases))[:MAX_NODES * 2]


def interface_info():
    out, _ = run(["ip", "-j", "-4", "address", "show"])
    try:
        data = json.loads(out)
    except ValueError:
        data = []
    rdma = {p.name for p in Path("/sys/class/infiniband").glob("*/device/net/*")}
    ips = {"127.0.0.1", "::1"}
    networks = []
    for item in data:
        for a in item.get("addr_info", []):
            ip = a.get("local", "")
            ips.add(ip)
            if item["ifname"] in rdma:
                try:
                    networks.append(ipaddress.ip_network(f"{ip}/{a['prefixlen']}", strict=False))
                except (ValueError, KeyError):
                    pass
    return ips, rdma, networks


def in_networks(address, networks):
    try:
        ip = ipaddress.ip_address(address)
        return any(ip in net for net in networks)
    except ValueError:
        return False


def parse_avahi(text, interfaces):
    groups = collections.defaultdict(list)
    for line in text.splitlines():
        p = line.split(";")
        if len(p) < 9 or p[0] != "=" or p[2] != "IPv4":
            continue
        if interfaces and p[1] not in interfaces:
            continue
        try:
            ip = ipaddress.ip_address(p[7])
            port = int(p[8])
            if ip.is_loopback or ip.is_unspecified or not (0 < port < 65536):
                continue
            # Without an RDMA NIC, only Spark-like mDNS names are considered.
            if not interfaces and not re.search(r"spark|dgx|gx10|gn100", p[6], re.I):
                continue
            groups[p[6]].append((str(ip), port))
        except ValueError:
            continue
    return groups


def discover():
    ips, rdma, networks = interface_info()
    names = {socket.gethostname(), socket.getfqdn(), socket.gethostname() + ".local", "localhost"}
    candidates = []
    resolved = {}

    def resolve(alias):
        out, _ = run(["ssh", "-G", "-o", "CanonicalizeHostname=no", alias], timeout=2)
        fields = dict(line.split(" ", 1) for line in out.splitlines() if " " in line)
        return alias, fields.get("hostname", alias)

    aliases = ssh_aliases()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        for alias, hostname in pool.map(resolve, aliases):
            if hostname in ips or hostname in names:
                continue
            if in_networks(hostname, networks) or re.search(r"spark|dgx|gx10|gn100", alias, re.I):
                resolved.setdefault(hostname, alias)
    for address, alias in resolved.items():
        candidates.append({"target": alias, "source": "ssh-config", "address": address})
    out, avahi_error = run(["avahi-browse", "-prt", "_ssh._tcp"], timeout=5)
    for name, addresses in parse_avahi(out, rdma).items():
        if name in names or any(a in ips for a, _ in addresses):
            continue
        if any(a in resolved for a, _ in addresses):
            continue
        address, port = sorted(set(addresses))[0]
        candidates.append({"target": address, "port": port, "source": "mdns", "address": address,
                           "hostname": name.removesuffix(".local")})
    notices = []
    if avahi_error:
        notices.append("mDNS unavailable; using SSH aliases / explicit hosts")
    if not candidates:
        notices.append("No peers found. Use --hosts alias1,alias2 or configure SSH/mDNS on the seed.")
    return candidates[:MAX_NODES], notices


def effective_status(status, received, now, interval):
    if status == "online" and now - received > max(8, interval * 3):
        return "stale"
    return status


def aggregate(nodes):
    live = [n["sample"] for n in nodes if n["status"] == "online" and n.get("sample")]
    gpus = [g for n in live for g in n["gpus"]]
    utils = [g["util"] for g in gpus if g["util"] is not None]
    watts = [g["power"] for g in gpus if g["power"] is not None]
    mem = [n["memory"] for n in live if n["memory"].get("used") is not None]
    return {"online": len(live), "nodes": len(nodes), "gpus": len(gpus),
            "gpu_util": sum(utils) / len(utils) if utils else None,
            "power": sum(watts) if watts else None, "power_gpus": len(watts),
            "memory_used": sum(m["used"] for m in mem) if mem else None,
            "memory_total": sum(m["total"] for m in mem) if mem else None}


class Cluster:
    def __init__(self, args):
        self.args = args
        self.channels = {}
        self.lock = threading.Lock()
        self.notices = []
        self.suppressed = set()
        self.discovery_done = False
        self.closed = threading.Event()
        config_path = Path(args.config).expanduser() if args.config else Path.home() / ".config/sparktop/config.json"
        config = {}
        if config_path.exists():
            config = json.loads(config_path.read_text())
            if not isinstance(config, dict):
                raise ValueError("Config must be a JSON object")
        hosts = args.hosts if args.hosts is not None else config.get("hosts", [])
        if not isinstance(hosts, list) or not all(isinstance(h, str) for h in hosts):
            raise ValueError("Config hosts must be a list of SSH targets")
        if len(hosts) > MAX_NODES:
            raise ValueError(f"At most {MAX_NODES} hosts are supported")
        self.auto = not args.no_discover and config.get("discover", True) and not args.local_only
        if args.local_only:
            hosts = []
        self.add({"target": None, "source": "local", "explicit": args.local_only})
        for host in hosts:
            self.add({"target": target(host), "source": "explicit", "explicit": True})
        self.discovery_thread = threading.Thread(target=self.discovery_loop, daemon=True)
        self.discovery_thread.start()

    def add(self, spec):
        key = spec["target"] or "@local"
        if key in self.channels or key in self.suppressed or len(self.channels) >= MAX_NODES:
            return
        channel = Channel(spec["target"], ["--worker", "--interval", str(self.args.interval)], spec.get("port"))
        self.channels[key] = (spec, channel)

    def discovery_loop(self):
        while not self.closed.is_set() and not STOP.is_set():
            if self.auto:
                try:
                    specs, notices = discover()
                    with self.lock:
                        self.notices = notices
                        for spec in specs:
                            self.add(spec)
                except Exception as exc:
                    self.notices = ["Discovery failed: " + clean(exc)]
            self.discovery_done = True
            deadline = time.monotonic() + self.args.discover_every
            while not self.closed.wait(0.2) and not STOP.is_set():
                if REFRESH.is_set() or time.monotonic() >= deadline:
                    REFRESH.clear()
                    break

    def snapshot(self):
        now = time.monotonic()
        nodes, identities, remove = [], set(), []
        with self.lock:
            # mDNS may advertise a management IP while SSH uses a fabric alias.
            # Deduplicate by verified host identity before attempting to count that
            # untrusted alternate address as another cluster member.
            verified_hosts = {s["hostname"] for spec, channel in self.channels.values()
                              if spec["source"] != "mdns"
                              for s, _, state, _ in [channel.snapshot()] if s and state == "online"}
            for key, (spec, channel) in self.channels.items():
                if spec["source"] == "mdns" and spec.get("hostname") in verified_hosts:
                    remove.append(key)
                    continue
                sample, received, status, error = channel.snapshot()
                if sample:
                    # Keep explicit targets and unsupported/error samples visible.
                    if not spec.get("explicit") and not sample["is_spark"] and not sample["errors"]:
                        remove.append(key)
                        continue
                    if spec["source"] == "local" and not sample["is_spark"] and not spec.get("explicit"):
                        remove.append(key)
                        continue
                    identity = sample["identity"]
                    if identity in identities:
                        remove.append(key)
                        continue
                    identities.add(identity)
                status = effective_status(status, received, now, self.args.interval)
                nodes.append({"target": spec["target"] or "local", "source": spec["source"],
                              "status": status, "age": round(now - received, 2) if received else None,
                              "error": error, "sample": sample})
            removed = [self.channels.pop(key)[1] for key in remove]
            self.suppressed.update(remove)
        for channel in removed:
            channel.close()
        return {"version": VERSION, "timestamp": time.time(), "seed": socket.gethostname(),
                "discovery_done": self.discovery_done, "nodes": nodes,
                "summary": aggregate(nodes), "notices": list(self.notices)}

    def close(self):
        self.closed.set()
        self.discovery_thread.join(timeout=10)
        with self.lock:
            channels = [c for _, c in self.channels.values()]
        for channel in channels:
            channel.stop.set()
        for channel in channels:
            channel.close()


def coordinator(args):
    cluster = Cluster(args)
    try:
        while not STOP.is_set():
            emit(cluster.snapshot())
            STOP.wait(0.4)
    finally:
        cluster.close()


def bytes_text(n):
    if n is None:
        return "--"
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024 or unit == "TiB":
            return f"{n:.1f}{unit}"
        n /= 1024


def fmt(n, suffix="", digits=0):
    return "--" if n is None else f"{n:.{digits}f}{suffix}"


def percent(used, total):
    return 100 * used / total if used is not None and total else None


HISTORY_SECONDS = 120
PROCESS_ROWS = 4


class PlotClock:
    """Latch the chart at sampling cadence, independently of UI repainting."""
    def __init__(self, interval, now):
        self.interval, self.time, self.pending = interval, now, False

    def update(self, now, changed, paused=False):
        self.pending = self.pending or changed
        if not paused and self.pending and now - self.time >= self.interval:
            self.time, self.pending = now, False
        return self.time


def trace_cells(samples, series, width, height, now, max_gap, extend=False):
    """Rasterize a sample-and-hold line on a shared time/percentage plane.

    Values select vertical coordinates, never character brightness. Each cell
    stores connected directions (N/E/S/W); absent samples break the line.
    """
    cells = {}
    start = now - HISTORY_SECONDS
    # Assign samples to fixed absolute time bins. Subtracting two integer bins
    # moves the entire trace by whole columns; rounding each point relative to
    # a moving window would make different parts of the line crawl separately.
    columns_per_second = (width - 1) / HISTORY_SECONDS
    right_bin = math.floor(now * columns_per_second)

    def at(stamp, value):
        column = math.floor(stamp * columns_per_second) - right_bin + width - 1
        row = round((100 - max(0, min(100, value))) * (height - 1) / 100)
        return row, max(0, min(width - 1, column))

    def link(a, b):
        if a == b:
            cells.setdefault(a, 0)
            return
        if a[0] == b[0]:
            forward, back = (2, 8) if b[1] > a[1] else (8, 2)
        else:
            forward, back = (4, 1) if b[0] > a[0] else (1, 4)
        cells[a] = cells.get(a, 0) | forward
        cells[b] = cells.get(b, 0) | back

    def segment(previous, current):
        t0, v0 = previous
        t1, v1 = current
        if t1 < start or t0 > now:
            return
        r0, c0 = at(max(start, t0), v0)
        r1, c1 = at(min(now, t1), v1)
        cells.setdefault((r0, c0), 0)
        for column in range(c0, c1):
            link((r0, column), (r0, column + 1))
        direction = 1 if r1 >= r0 else -1
        for row in range(r0, r1, direction):
            link((row, c1), (row + direction, c1))

    previous = None
    for sample in samples:
        stamp, value = sample[0], sample[series]
        if stamp > now:
            break
        if value is None or not math.isfinite(value):
            previous = None
            continue
        current = stamp, value
        if previous and 0 <= stamp - previous[0] <= max_gap:
            segment(previous, current)
        elif stamp >= start:
            cells.setdefault(at(stamp, value), 0)
        previous = current
    if extend and previous and 0 <= now - previous[0] <= max_gap:
        segment(previous, (now, previous[1]))
    return cells


def line_glyph(directions):
    return {0: "─", 1: "│", 2: "─", 3: "└", 4: "│", 5: "│", 6: "┌", 7: "├",
            8: "─", 9: "┘", 10: "─", 11: "┴", 12: "┐", 13: "┤", 14: "┬", 15: "┼"}[directions]


def stale_snapshot(value, status, error):
    if status == "online":
        return value
    value = dict(value)
    value["nodes"] = [{**n, "status": "offline", "error": error or "Seed disconnected"}
                      for n in value.get("nodes", [])]
    value["summary"] = aggregate(value["nodes"])
    return value


class Screen:
    def __init__(self, stdscr, channel, args):
        import curses
        self.c = curses
        self.win, self.channel, self.args = stdscr, channel, args
        self.selected, self.offset = 0, 0
        self.paused, self.network, self.only_selected, self.help = False, False, False, False
        self.sort_cpu = False
        self.frozen = None
        self.history = collections.defaultdict(lambda: collections.deque(maxlen=512))
        self.frozen_history = {}
        self.display_time = time.monotonic()
        self.plot_clock = PlotClock(args.interval, self.display_time)
        self.frozen_time = self.display_time
        self.last_seq = {}
        self.has_color = curses.has_colors()
        if self.has_color:
            curses.start_color()
            curses.use_default_colors()
            for i, color in enumerate((curses.COLOR_CYAN, curses.COLOR_GREEN, curses.COLOR_YELLOW,
                                       curses.COLOR_RED, curses.COLOR_WHITE, curses.COLOR_MAGENTA), 1):
                curses.init_pair(i, color, -1)
        try:
            curses.curs_set(0)
        except curses.error:
            pass
        self.win.keypad(True)
        self.win.timeout(200)

    def color(self, n):
        return self.c.color_pair(n) if self.has_color else 0

    def put(self, y, x, text, color=0, bold=False, width=None, dim=False):
        h, w = self.win.getmaxyx()
        if y < 0 or y >= h or x < 0 or x >= w - 1:
            return
        count = min(w - x - 1, width if width is not None else w)
        try:
            self.win.addnstr(y, x, clean(text, 10000), count,
                             self.color(color) | (self.c.A_BOLD if bold else 0) |
                             (self.c.A_DIM if dim else 0))
        except self.c.error:
            pass

    def remember(self, nodes):
        now = time.monotonic()
        changed = False
        for node in nodes:
            s = node.get("sample")
            if not s:
                continue
            key = s["identity"]
            valid = node["status"] == "online"
            stamp = (s["timestamp"], s["seq"], valid)
            if self.last_seq.get(key) == stamp:
                continue
            self.last_seq[key] = stamp
            changed = True
            util = [g["util"] for g in s["gpus"] if g["util"] is not None]
            # Receive age, not the remote wall clock, sets the time coordinate.
            received = now - max(0, node.get("age") or 0) if valid else now
            history = self.history[key]
            if history and received < history[-1][0]:
                received = now
            history.append((received, sum(util) / len(util) if valid and util else None,
                            percent(s["memory"]["used"], s["memory"]["total"]) if valid else None))
            while len(history) > 2 and history[1][0] < now - HISTORY_SECONDS:
                history.popleft()
        return changed

    def plot(self, key, y, x, width, height, live):
        history = (self.frozen_history if self.paused else self.history).get(key, ())
        plot_x, plot_width = x + 5, width - 5
        ticks = {0: 100, round((height - 1) / 2): 50, height - 1: 0}
        for row in range(height):
            self.put(y + row, x + 4, "│")
            if row in ticks:
                self.put(y + row, x, f"{ticks[row]:3d}%", width=4)
                self.put(y + row, plot_x, "┄" * plot_width, width=plot_width, dim=True)
        gap = max(5, self.args.interval * 3)
        gpu = trace_cells(history, 1, plot_width, height, self.display_time, gap, live)
        ram = trace_cells(history, 2, plot_width, height, self.display_time, gap, live)
        for cell in gpu.keys() | ram.keys():
            both = cell in gpu and cell in ram
            directions = gpu.get(cell, 0) | ram.get(cell, 0)
            self.put(y + cell[0], plot_x + cell[1], line_glyph(directions),
                     6 if both else (2 if cell in gpu else 1), True, 1)
        self.put(y + height, x + 4, "└" + "─" * plot_width, width=plot_width + 1)
        self.put(y + height, plot_x, f" -{HISTORY_SECONDS}s ")
        self.put(y + height, plot_x + plot_width // 2 - 3, f" -{HISTORY_SECONDS // 2}s ")
        self.put(y + height, plot_x + plot_width - 5, " now ", width=5)

    def card(self, node, index, y, x, width, height):
        s = node.get("sample")
        live = node["status"] == "online"
        name = s["hostname"] if s else node["target"]
        age = "" if live else " last " + fmt(node["age"], "s")
        title = f"{'>' if index == self.selected else ' '} {name}  {node['status'].upper()}{age}"
        border = 4 if not live else (1 if index == self.selected else 0)
        self.put(y, x, "┌" + "─" * (width - 2) + "┐", border)
        for row in range(1, height - 1):
            self.put(y + row, x, "│", border)
            self.put(y + row, x + width - 1, "│", border)
        self.put(y + height - 1, x, "└" + "─" * (width - 2) + "┘", border)
        self.put(y, x + 2, " " + title + " ", border, True, width - 4)

        def body(row, text, color=0):
            self.put(y + row, x + 2, text, color, width=width - 4)

        if not s:
            body(2, node["error"] or "Connecting over SSH...", 3)
            return
        g = s["gpus"][0] if s["gpus"] else {}
        dim = 0 if live else 4
        m = s["memory"]
        self.put(y + 1, x + 2, f"GPU {fmt(g.get('util') if live else None, '%'):>4}", 2, True, 9)
        self.put(y + 1, x + 13, f"RAM {fmt(percent(m['used'], m['total']) if live else None, '%'):>4}", 1, True, 9)
        self.put(y + 1, x + 24, f"CPU {fmt(s['cpu'] if live else None, '%')}  "
                 f"{fmt(g.get('temperature'), 'C')}  {fmt(g.get('power'), 'W')}", dim, width=width - 26)
        body(2, bytes_text(m["used"]) + " / " + bytes_text(m["total"]) +
             "  Swap " + bytes_text(m["swap_used"]) + f"  {fmt(g.get('clock'), 'MHz')}"
             f"  PSI {fmt(s['pressure'].get('some'), '%', 1)}", dim)
        detail = node["error"] or "; ".join(s["errors"].values())
        if detail:
            body(2, detail.ljust(width - 4), 3)
        self.plot(s["identity"], y + 3, x + 2, width - 4, height - 5, live)

    def render(self, value, status, error):
        self.win.erase()
        h, w = self.win.getmaxyx()
        if h < 10 or w < 55:
            self.put(0, 0, "sparktop: enlarge terminal to at least 55 x 10", 3)
            self.put(2, 0, "q quit")
            self.win.refresh()
            return
        if not value:
            self.put(0, 1, f"SPARKTOP {VERSION}  connecting to {self.args.seed or 'local cluster'}", 1, True)
            self.put(2, 1, error or "Discovering peers and opening telemetry streams...", 3)
            self.put(h - 1, 1, "q quit")
            self.win.refresh()
            return
        nodes = value["nodes"]
        self.selected = min(self.selected, max(0, len(nodes) - 1))
        summary = value["summary"]
        self.put(0, 1, f"SPARKTOP  {summary['online']}/{summary['nodes']} nodes  "
                 f"{summary['gpus']} GPUs  seed {value['seed']}" + ("  PAUSED" if self.paused else ""), 1, True)
        self.put(1, 1, f"GPU avg {fmt(summary['gpu_util'], '%')}   GPU power {fmt(summary['power'], 'W', 1)}"
                 f"   RAM {bytes_text(summary['memory_used'])} / {bytes_text(summary['memory_total'])}")
        self.put(2, 1, "GPU", 2, True)
        self.put(2, 6, "RAM", 1, True)
        self.put(2, 11, "overlap", 6, True)
        self.put(2, 20, "| 0-100%, last 2 min | RAM = total - available; -- = unknown")
        self.put(h - 1, 1, "q quit  Tab node  a filter  n net/procs  s sort  Space pause  r scan  ? help", 1)
        if self.help:
            lines = ["SPARKTOP KEYS & METRICS", "Tab / left / right: select node; a / Enter: all nodes or selected",
                     "Up / down / PgUp / PgDn: scroll process / network list",
                     "n: network interfaces / GPU compute processes; s: sort by CPU / GPU memory",
                     "Space: freeze display (collection continues); r: rediscover; q: quit",
                     "", "Each plot overlays GPU (green) and RAM (cyan); shared cells are magenta.",
                     "Vertical axis: 0-100%. Horizontal axis: last 120 seconds, newest at right.",
                     "GPU is busy %. RAM is 100 * (MemTotal - MemAvailable) / MemTotal.",
                     "Lines hold each sample until the next; missing/stale samples leave gaps.",
                     "Process CPU: 100% = one core. RSS is host resident memory, not extra VRAM.",
                     "GB10 GPU allocations share host RAM. Do not add process GPU memory to RAM.",
                     "NET: physical NIC counters only (no duplicate VLANs). RDMA: HCA port counters.",
                     "RDMA counters use 4-byte units. NET and RDMA may overlap: never add them.",
                     "Rates need two samples. Missing/unsupported values stay --.",
                     "Offline / stale nodes retain last sample; excluded from cluster totals.",
                     "GPU power is driver-reported GPU power, not whole-system wall power.",
                     "Auto discovery requires existing trusted SSH access; no keys are created.",
                     "Same LAN/RDMA reachability does not prove a logical workload cluster.",
                     "Use --no-discover --hosts a,b to define exact membership."]
            for y, line in enumerate(lines, 4):
                if y < h - 2:
                    self.put(y, 2, line, 1 if y == 4 else 0)
            self.win.refresh()
            return
        cols = max(1, min(3, w // 60, len(nodes)))
        rows = (len(nodes) + cols - 1) // cols
        # Balance each row: four nodes stay 2 x 2 even in a very wide terminal.
        cols = max(1, (len(nodes) + max(1, rows) - 1) // max(1, rows))
        # Reserve only a header, four data rows and the status/key footer below.
        # All remaining height goes to the plots, rather than empty process rows.
        panel_y = h - (PROCESS_ROWS + 4)
        row_step = (panel_y - 4) // max(1, rows)
        if row_step >= 10:
            width = (w - 2) // cols
            for i, node in enumerate(nodes):
                self.card(node, i, 4 + (i // cols) * row_step, 1 + (i % cols) * width,
                          width - 1, row_step - 1)
            y = panel_y
        else:
            self.put(4, 1, "  NODE                 GPU   TEMP   POWER   CPU      RAM used/total     STATE", 1, True)
            capacity = max(1, min(len(nodes), (h - 12) // 2))
            start = (self.selected // capacity) * capacity
            for row, i in enumerate(range(start, min(len(nodes), start + capacity))):
                node, sy = nodes[i], 5 + row * 2
                s = node.get("sample") or {}
                g = (s.get("gpus") or [{}])[0]
                m = s.get("memory", {})
                live = node["status"] == "online"
                line = (f"{'>' if i == self.selected else ' '} {s.get('hostname', node['target']):19.19} "
                        f"{fmt(g.get('util') if live else None, '%'):>4} {fmt(g.get('temperature'), 'C'):>6} "
                        f"{fmt(g.get('power'), 'W'):>7} {fmt(s.get('cpu') if live else None, '%'):>5} "
                        f"{bytes_text(m.get('used')):>9}/{bytes_text(m.get('total')):<9} {node['status']}")
                self.put(sy, 1, line, 2 if live else 4)
                detail = node["error"] or "; ".join(s.get("errors", {}).values())
                self.put(sy + 1, 3, detail or f"via {node['target']}  swap {bytes_text(m.get('swap_used'))}", 3 if detail else 0)
            y = 5 + capacity * 2
        selected_nodes = [nodes[self.selected]] if self.only_selected and nodes else nodes
        self.put(y, 1, "─" * (w - 3), 1)
        self.put(y, 3, " " + ("NETWORK / RDMA" if self.network else "GPU COMPUTE PROCESSES") +
                 ("  selected node " if self.only_selected else "  all nodes "), 1, True)
        y += 1
        lines = []
        if self.network:
            self.put(y, 1, f"{'NODE':17} {'KIND':5} {'INTERFACE':24} {'RX / s':>12} {'TX / s':>12}", 1)
            for n in selected_nodes:
                s = n.get("sample")
                if not s or n["status"] != "online":
                    continue
                for net in s["networks"]:
                    lines.append(f"{s['hostname']:17.17} {net['kind']:5} {net['name']:24.24} "
                                 f"{bytes_text(net['rx']):>12} {bytes_text(net['tx']):>12}")
        else:
            self.put(y, 1, f"{'NODE':17} {'PID':>8} {'GPU MEM':>10} {'CPU %':>7} {'RSS':>10}  PROCESS", 1)
            procs = [(n["sample"]["hostname"], p) for n in selected_nodes if n.get("sample") and n["status"] == "online"
                     for p in n["sample"]["processes"]]
            key = "cpu" if self.sort_cpu else "gpu_memory_mib"
            procs.sort(key=lambda item: item[1].get(key) if item[1].get(key) is not None else -1, reverse=True)
            for host, p in procs:
                mem = p["gpu_memory_mib"] * 1024**2 if p["gpu_memory_mib"] is not None else None
                lines.append(f"{host:17.17} {p['pid']:8} {bytes_text(mem):>10} {fmt(p['cpu'], '', 1):>7} "
                             f"{bytes_text(p['rss']):>10}  {p['name']}")
        y += 1
        visible_rows = max(1, min(PROCESS_ROWS, h - y - 2))
        self.offset = max(0, min(self.offset, max(0, len(lines) - visible_rows)))
        for line in (lines[self.offset:self.offset + visible_rows] or
                     ["No data yet" if self.network else "No GPU compute processes reported"]):
            if y >= h - 2:
                break
            self.put(y, 1, line)
            y += 1
        notice = error if status != "online" else " | ".join(value.get("notices", []))
        if not value.get("discovery_done"):
            notice = "Discovering peers..."
        if notice:
            self.put(h - 2, 1, notice, 3)
        elif len(lines) > visible_rows:
            self.put(h - 2, 1, f"Rows {self.offset + 1}-{min(len(lines), self.offset + visible_rows)} / "
                     f"{len(lines)}  | Up/Down or PgUp/PgDn to scroll", 1)
        self.win.refresh()

    def loop(self):
        while not STOP.is_set():
            value, received, status, error = self.channel.snapshot()
            status = effective_status(status, received, time.monotonic(), self.args.interval)
            changed = False
            if value:
                value = stale_snapshot(value, status, error)
                changed = self.remember(value["nodes"])
            chart_time = self.plot_clock.update(time.monotonic(), changed, self.paused)
            if self.paused:
                value = self.frozen
                self.display_time = self.frozen_time
            else:
                self.frozen = value
                self.display_time = chart_time
            self.render(value, status, error)
            key = self.win.getch()
            if key in (ord("q"), ord("Q"), 27):
                break
            if key in (9, self.c.KEY_RIGHT):
                self.selected = (self.selected + 1) % max(1, len((value or {}).get("nodes", [])))
                self.offset = 0
            elif key == self.c.KEY_LEFT:
                self.selected = (self.selected - 1) % max(1, len((value or {}).get("nodes", [])))
                self.offset = 0
            elif key in (ord("a"), 10, 13):
                self.only_selected = not self.only_selected
                self.offset = 0
            elif key == ord("n"):
                self.network = not self.network
                self.offset = 0
            elif key == ord("s"):
                self.sort_cpu = not self.sort_cpu
            elif key == ord(" "):
                self.paused = not self.paused
                if self.paused:
                    self.frozen_history = {key: tuple(values) for key, values in self.history.items()}
                    self.frozen_time = self.display_time
            elif key in (ord("?"), ord("h")):
                self.help = not self.help
            elif key == ord("r"):
                self.channel.send("refresh")
            elif key in (self.c.KEY_DOWN, self.c.KEY_NPAGE):
                self.offset += 1 if key == self.c.KEY_DOWN else 5
            elif key in (self.c.KEY_UP, self.c.KEY_PPAGE):
                self.offset = max(0, self.offset - (1 if key == self.c.KEY_UP else 5))


def parser():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("seed", nargs="?", help="SSH alias or user@host of ONE cluster node (optional on a Spark)")
    p.add_argument("--hosts", help="comma-separated peer SSH targets, resolved on the seed")
    p.add_argument("--no-discover", action="store_true", help="use only local node and explicit/configured hosts")
    p.add_argument("--local-only", action="store_true", help="monitor just the seed/local host")
    p.add_argument("--config", help="JSON config path on the seed (default ~/.config/sparktop/config.json)")
    p.add_argument("--interval", type=float, default=2, help="sampling interval in seconds (default 2, minimum 0.5)")
    p.add_argument("--discover-every", type=float, default=30, help="rediscover peers every N seconds (default 30)")
    p.add_argument("--json", action="store_true", help="emit JSON snapshots instead of opening the TUI")
    p.add_argument("--once", action="store_true", help="emit one JSON snapshot after discovery and two samples")
    p.add_argument("--wait", type=float, default=15, help="maximum startup wait for --once (default 15 seconds)")
    p.add_argument("--version", action="version", version="sparktop " + VERSION)
    for name in ("worker", "coordinator", "parent-pipe"):
        p.add_argument("--" + name, action="store_true", help=argparse.SUPPRESS)
    return p


def main(argv=None):
    p = parser()
    args = p.parse_args(argv)
    for value, minimum, name in ((args.interval, 0.5, "interval"), (args.discover_every, 5, "discover-every"),
                                  (args.wait, 1, "wait")):
        if not math.isfinite(value) or value < minimum or value > 3600:
            p.error(f"--{name} must be between {minimum} and 3600 seconds")
    if args.hosts is not None:
        args.hosts = [target(h.strip()) for h in args.hosts.split(",") if h.strip()]
    if args.seed:
        target(args.seed)
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, lambda *_: STOP.set())
    if args.parent_pipe:
        parent_watch()
    if args.worker:
        worker(args.interval)
        return 0
    if args.coordinator:
        coordinator(args)
        return 0
    if not (args.json or args.once) and not (sys.stdin.isatty() and sys.stdout.isatty()):
        p.error("The TUI needs a terminal. Use --once or --json for noninteractive output.")
    remote_args = ["--coordinator", "--interval", str(args.interval), "--discover-every", str(args.discover_every)]
    for flag in ("no_discover", "local_only"):
        if getattr(args, flag):
            remote_args.append("--" + flag.replace("_", "-"))
    if args.hosts is not None:
        remote_args += ["--hosts", ",".join(args.hosts)]
    if args.config:
        remote_args += ["--config", args.config]
    channel = Channel(args.seed, remote_args)
    try:
        if args.json or args.once:
            deadline = time.monotonic() + args.wait
            last_print = 0
            while not STOP.wait(0.1):
                value, received, status, error = channel.snapshot()
                status = effective_status(status, received, time.monotonic(), args.interval)
                if value:
                    value = stale_snapshot(value, status, error)
                ready = value and value["discovery_done"] and value["nodes"] and all(
                    n["status"] == "online" and n["sample"] and n["sample"]["seq"] >= 2 for n in value["nodes"])
                if args.once:
                    if ready or time.monotonic() >= deadline:
                        if value:
                            emit(value)
                        else:
                            emit({"error": error or "Timed out waiting for seed", "nodes": []})
                        return 0 if ready and not any(n["sample"]["errors"] for n in value["nodes"]) else 1
                elif time.monotonic() - last_print >= args.interval:
                    emit(value or {"error": error or "Connecting to seed", "nodes": []})
                    last_print = time.monotonic()
            return 0
        import curses
        curses.wrapper(lambda stdscr: Screen(stdscr, channel, args).loop())
        return 0
    finally:
        channel.close()


def cli():
    try:
        return main()
    except BrokenPipeError:
        STOP.set()
        return 0
    except (ValueError, OSError) as exc:
        print("sparktop: " + clean(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(cli())
