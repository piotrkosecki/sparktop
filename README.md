# sparktop

A terminal GPU monitor for a DGX Spark / GB10 cluster. Run it on a Spark to
discover its peers, or point it at **one** Spark from another Linux/macOS machine.
The seed gathers metrics over its existing SSH connections; the client does not
need routes or SSH credentials to every cluster node.

```sh
# On any Spark:
sparktop

# On your laptop or another machine:
sparktop user@one-spark
# Existing SSH aliases also work:
sparktop spark1

# From any machine with SSH, without installing a local copy:
ssh -t user@one-spark '~/.local/bin/sparktop'

# Exact membership, including the seed itself:
sparktop spark1 --no-discover --hosts worker-a,worker-b

# A single node / a script-friendly snapshot:
sparktop spark1 --local-only
sparktop spark1 --once
sparktop spark1 --json --interval 3
```

## Install

Requires Python **3.9+** and OpenSSH. Interactive mode uses Python's `curses`
(normally included with Python on Linux/macOS). Monitored hosts need Linux and
`nvidia-smi`; automatic discovery additionally uses `ip` and, when available,
`avahi-browse`. There are **no pip dependencies**.

### APT (Ubuntu and Debian)

Add the signed sparktop repository. If you installed APT packages before
v0.2.2, run these steps again to update the repository URL.

```sh
(
  set -e
  key=$(mktemp)
  trap 'rm -f "$key"' EXIT
  curl -fsSL https://piotrkosecki.github.io/sparktop/apt/sparktop.asc -o "$key"
  sudo install -Dm644 "$key" /etc/apt/keyrings/sparktop.asc
  echo 'deb [signed-by=/etc/apt/keyrings/sparktop.asc] https://piotrkosecki.github.io/sparktop/apt/ ./' |
    sudo tee /etc/apt/sources.list.d/sparktop.list >/dev/null
)
sudo apt update
sudo apt install sparktop
```

APT will pick up new versions during regular upgrades. The
[GitHub release](https://github.com/piotrkosecki/sparktop/releases/latest) also
includes a standalone `.deb`. The archive key fingerprint is
`140E CA13 A757 2064 1DE8 DF6C 214F C8AE 6817 6A55`.

### Homebrew (macOS and Linux)

```sh
brew tap piotrkosecki/sparktop https://github.com/piotrkosecki/sparktop
brew trust --formula piotrkosecki/sparktop/sparktop  # Homebrew 6+
brew install piotrkosecki/sparktop/sparktop
```

### pipx or uv

Install the wheel directly from the GitHub release:

```sh
pipx install https://github.com/piotrkosecki/sparktop/releases/download/v0.2.2/sparktop-0.2.2-py3-none-any.whl
# Or with uv:
uv tool install https://github.com/piotrkosecki/sparktop/releases/download/v0.2.2/sparktop-0.2.2-py3-none-any.whl
```

### Standalone script

Copy the single `sparktop.py` file onto the machine where you want the command:

```sh
install -Dm755 sparktop.py ~/.local/bin/sparktop     # Linux
# macOS:
mkdir -p ~/.local/bin
install -m755 sparktop.py ~/.local/bin/sparktop
```

Ensure `~/.local/bin` is in `PATH`, or run `python3 /path/to/sparktop.py spark1`.
Noninteractive SSH commands may need the full `~/.local/bin/sparktop` path.

## SSH setup

Only the initiating machine needs the file. Source is transferred in memory to
the seed and its workers for the session; no remote package installation is
needed. Run as a regular user. No sudo, GPU context, daemon, network listener,
systemd change, persistent remote file, SSH key generation or agent forwarding.
The optional installed command itself is the only persistent change.

SSH must already work noninteractively with trusted host keys, both from the
client to the seed and from the seed to its peers. The tool uses `BatchMode=yes`
and strict host-key verification. It honors SSH aliases, identities, usernames,
ports and ProxyJump from SSH config. Establish access with ordinary `ssh` first
if a host reports an authentication/host-key error. A seed username does not
override peer usernames: peer connections use the seed's SSH configuration.

## Discovery and membership

- The local seed is included automatically when it reports a GB10.
- Literal host aliases are read from the user's SSH config, including `Include`
  files. Aliases on locally attached RDMA interface subnets, or with Spark-like
  names, are candidates. `ssh -G` resolves effective alias settings.
- mDNS SSH advertisements on RDMA interfaces supply additional candidates.
  Without an RDMA interface, only Spark-like advertised hostnames are considered.
- A successful sample identifies GB10 and deduplicates multiple addresses/aliases
  by GPU UUID. Verified hostnames also merge mDNS management addresses with SSH
  fabric aliases. Non-GB10 GPU hosts are excluded from automatic membership;
  inaccessible/unidentified candidates remain visible with diagnostics.
- Discovery repeats every 30 seconds (`--discover-every`); `r` requests a scan.
  Known unavailable nodes remain on screen and reconnect with bounded backoff.
  A discovered new node still requires working, trusted SSH access.
- No IP ranges, node names, accounts, cluster size or infrastructure paths are
  baked into the code. Discovery has a 128-node resource bound.

Discovery finds accessible Spark hardware, **not logical job membership**. If
several independent Spark clusters share a fabric, use an exact host list.
There is no subnet scan. mDNS is optional, and does not cross routed networks;
discovery runs on the seed so the external client need not receive multicast.

Optional seed-side `~/.config/sparktop/config.json`:

```json
{
  "discover": false,
  "hosts": ["worker-a", "worker-b"]
}
```

`--hosts` overrides the config list; `--no-discover` disables automatic peers;
`--local-only` ignores peers. `--config PATH` refers to a path **on the seed**
when a remote seed is supplied. The seed is additional to the listed peers.
Use `--local-only` to explicitly monitor a non-Spark NVIDIA host as well.

## What it shows

- Per node: GPU utilization, temperature, GPU power, SM clock, CPU busy, host RAM,
  swap and overlaid GPU/RAM history. Wide cards also show memory pressure.
  RDMA traffic is available in the network view (`n`).
- Cluster totals include only fresh online nodes. GPU utilization is an average
  over available GPUs; GPU power is the sum of reported values, not wall power.
- Compute processes: host, PID, executable basename, GPU allocation, host RSS
  and CPU (100% means one core). No command-line arguments, environments or
  prompts are read. The process query covers CUDA compute, not graphics clients.
- Network view: physical NIC RX/TX and each active HCA's RDMA counters. VLANs
  are excluded from the NIC total to avoid counting a parent and VLAN twice.
- JSON includes all GPUs, NICs, process rows and component errors. The compact
  node cards show the first GPU, matching Spark's single-GB10 design.

GB10 uses shared CPU/GPU memory. RAM is **MemTotal - MemAvailable** from Linux;
it includes GPU usage to the extent reflected in the OS accounting and is not
a dedicated-VRAM or CUDA-allocation limit. Cached reclaimable pages are included
in available memory. `nvidia-smi`'s unsupported total/used VRAM stays `null`/`--`.
Process GPU allocations and RSS overlap host RAM: **do not add them to RAM**.
Sources: [NVIDIA Spark known issues](https://docs.nvidia.com/dgx/dgx-spark/known-issues.html)
and [nvidia-smi documentation](https://docs.nvidia.com/deploy/nvidia-smi/index.html).

NIC and RDMA measurements are separate views and can overlap: **do not sum them**.
HCA `port_rcv_data`/`port_xmit_data` counters are multiplied by four to get bytes,
per the [Linux InfiniBand ABI](https://docs.kernel.org/admin-guide/abi-stable.html).
Traffic is observed at each port, not inferred as per-peer bandwidth; shared
logical functions do not mean independent physical link capacity.

Rates require two samples and reset safely after counter resets/reconnects.
Unsupported metrics remain unknown. Staleness uses local receive time, independent
of remote clock skew. Disconnected nodes retain their labelled last sample and
are excluded from totals. Seed loss invalidates the entire cluster snapshot.
Collectors exit on stdin EOF or after 20 seconds without a parent heartbeat.
Sampling defaults to two seconds; no model/clock/storage configuration changes.

## Keys

| Key | Action |
|---|---|
| `q` / Esc | Quit and close collectors |
| Tab / left / right | Select a node |
| `a` / Enter | All nodes / selected node in lower panel |
| `n` | Processes / network interfaces |
| `s` | Sort processes by GPU memory / CPU |
| Up / down / PgUp / PgDn | Scroll lower panel |
| Space | Pause display; collection continues |
| `r` | Refresh discovery |
| `?` / `h` | Metric explanations and help |

Wide terminals show bordered node cards and history with balanced rows: four
Sparks use two columns and two rows, even on a very wide screen. The selected
node has a highlighted border; the process/network section has its own divider.
Each node has one **multi-row plot** with GPU in green and RAM in cyan; coincident
line cells are magenta. Both use the same fixed vertical 0–100% scale and a
horizontal 120-second time window, newest samples at the right. Usage changes
move the line vertically. Lines hold each measurement until the next sample;
missing/stale data breaks the trace. History starts accumulating when the monitor
opens, without inventing earlier data. Space freezes both traces and the time axis.
Chart scrolling follows the sampling cadence, independently of keyboard/UI
refreshes. Fixed time bins move the whole history by integer columns, preserving
the shapes of earlier peaks instead of shifting individual points separately.

The process/network list shows at most **four data rows**, plus its heading.
Scroll with the arrow/Page keys; the footer shows the visible range. Extra terminal
height goes to the four plots, rather than an expanding process list.
Smaller terminals switch to a compact table. Minimum usable size:
55 columns × 10 rows. History is in-memory
for this session; this tool is not a persistent metrics database.

`--once` waits for discovery and two samples from every known node (up to
`--wait`, default 15 seconds). It exits 0 for a complete healthy snapshot and
1 for incomplete/offline/component-error results, still emitting available data.
Local usage errors exit 2; remote configuration failures are reported as seed
connection errors. `--json` continuously emits snapshots.

## Development

```sh
python3 -m unittest discover -s tests -v
python3 sparktop.py one-spark --once
```

Tests cover shared-memory semantics, unsupported metrics, counter resets,
staleness, deduplication, candidate parsing, command validation, source streaming,
reconnection, collector cleanup, shared plot axes, time alignment, gaps and
sample-and-hold traces. See [RELEASING.md](RELEASING.md) for package builds and
publication.
