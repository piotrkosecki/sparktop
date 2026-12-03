import json
import math
from pathlib import Path
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import sparktop as st


def sample(identity="GPU-a", hostname="alpha", util=50, power=25):
    return {"identity": identity, "hostname": hostname, "seq": 2, "is_spark": True,
            "errors": {}, "gpus": [{"util": util, "power": power}],
            "memory": {"total": 100, "used": 80}}


class MetricsTests(unittest.TestCase):
    def test_uma_uses_available_not_free(self):
        m = st.memory_info("MemTotal: 1000 kB\nMemFree: 100 kB\nMemAvailable: 400 kB\n"
                           "SwapTotal: 500 kB\nSwapFree: 450 kB\n")
        self.assertEqual(m["used"], 600 * 1024)
        self.assertEqual(m["swap_used"], 50 * 1024)

    def test_missing_available_is_not_zero_usage(self):
        self.assertIsNone(st.memory_info("MemTotal: 1000 kB")["used"])

    def test_missing_gpu_memory_and_power_limit_stay_unknown(self):
        line = "0, GPU-abc, NVIDIA GB10, 90, 0, 65, 42.5, [N/A], 1989, 4266, [N/A], [N/A], [N/A]"
        g = st.parse_gpus(line)[0]
        self.assertEqual(g["util"], 90)
        self.assertEqual(g["power"], 42.5)
        self.assertIsNone(g["memory_total_mib"])
        self.assertIsNone(g["power_limit"])

    def test_cpu_does_not_double_count_guest(self):
        self.assertEqual(st.cpu_counters("cpu 100 2 20 500 10 3 4 5 50 2"), (644, 510))

    def test_rate_first_sample_reset_and_bad_clock(self):
        self.assertIsNone(st.rate(100, None, 2))
        self.assertIsNone(st.rate(1, 100, 2))
        self.assertIsNone(st.rate(100, 50, 0))
        self.assertEqual(st.rate(100, 50, 2), 25)

    def test_nan_inf_and_na_do_not_become_json_numbers(self):
        for v in (None, "[N/A]", "Not Supported", "nan", "inf"):
            self.assertIsNone(st.number(v))
        self.assertEqual(st.number("0"), 0)

    def test_offline_and_stale_are_excluded_from_totals(self):
        nodes = [{"sample": sample(), "status": "online"},
                 {"sample": sample(power=999), "status": "offline"},
                 {"sample": sample(power=999), "status": "stale"}]
        self.assertEqual(st.aggregate(nodes)["power"], 25)
        self.assertEqual(st.aggregate(nodes)["memory_total"], 100)
        self.assertEqual(st.aggregate(nodes)["online"], 1)
        self.assertEqual(st.aggregate(nodes)["nodes"], 3)

    def test_unknown_values_not_added_as_zero(self):
        a = st.aggregate([{"sample": sample(util=None, power=None), "status": "online"}])
        self.assertIsNone(a["gpu_util"])
        self.assertIsNone(a["power"])

    def test_stale_seed_invalidates_all_nodes(self):
        v = {"nodes": [{"sample": sample(), "status": "online"}]}
        result = st.stale_snapshot(v, "offline", "lost seed")
        self.assertEqual(result["summary"]["online"], 0)
        self.assertEqual(v["nodes"][0]["status"], "online")

    def test_age_uses_receiver_clock(self):
        self.assertEqual(st.effective_status("online", 100, 109, 2), "stale")
        self.assertEqual(st.effective_status("online", 100, 107, 2), "online")


class DiscoveryTests(unittest.TestCase):
    def test_only_relevant_interfaces_and_ipv4(self):
        text = "\n".join([
            "=;eth0;IPv4;alpha SSH;ssh;local;alpha.local;10.1.0.2;22;",
            "=;wifi0;IPv4;other SSH;ssh;local;other.local;192.168.1.20;22;",
            "=;eth0;IPv6;alpha SSH;ssh;local;alpha.local;fe80::2;22;",
            "=;eth0;IPv4;bad SSH;ssh;local;bad.local;127.0.0.1;22;",
            "=;eth0;IPv4;bad SSH;ssh;local;bad.local;10.1.0.3;99999;"])
        self.assertEqual(st.parse_avahi(text, {"eth0"}), {"alpha.local": [("10.1.0.2", 22)]})

    def test_without_rdma_only_spark_names(self):
        text = "=;eth0;IPv4;ssh;ssh;local;nas.local;10.1.0.2;22;\n" \
               "=;eth0;IPv4;ssh;ssh;local;gx10-test.local;10.1.0.3;22;"
        self.assertEqual(list(st.parse_avahi(text, set())), ["gx10-test.local"])

    def test_ssh_config_include_cycles_wildcards_and_aliases(self):
        with tempfile.TemporaryDirectory() as d:
            a, b = Path(d) / "config", Path(d) / "peers"
            a.write_text(f"Include {b}\nHost node-1 node-2 *.invalid !denied\nHostName 10.0.0.1\n")
            b.write_text(f"Include {a}\nHost arbitrary-name\nIdentityFile /never/read/private/key\n")
            self.assertEqual(st.ssh_aliases(a), ["arbitrary-name", "node-1", "node-2"])

    def test_target_never_becomes_shell_code_or_ssh_option(self):
        for bad in ("-oProxyCommand=evil", "host;id", "$(id)", "`id`", "host\nwhoami", "user@host x"):
            with self.assertRaises(ValueError):
                st.target(bad)
        for good in ("user@host", "node-alias", "10.2.3.4", "::1", "fe80::1%eth0"):
            self.assertEqual(st.target(good), good)

    def cluster(self, items):
        cluster = st.Cluster.__new__(st.Cluster)
        cluster.args = SimpleNamespace(interval=2)
        cluster.lock = threading.Lock()
        cluster.channels = dict(items)
        cluster.suppressed = set()
        cluster.discovery_done = True
        cluster.notices = []
        return cluster

    def channel(self, value, state="online"):
        return SimpleNamespace(snapshot=lambda: (value, time.monotonic(), state, ""), close=lambda: None)

    def test_mdns_management_address_deduplicates_with_fabric_alias(self):
        c = self.cluster([
            ("node-alias", ({"target": "node-alias", "source": "ssh-config"}, self.channel(sample()))),
            ("10.0.0.5", ({"target": "10.0.0.5", "source": "mdns", "hostname": "alpha"},
                           self.channel(None, "offline")))])
        snap = c.snapshot()
        self.assertEqual(snap["summary"]["nodes"], 1)
        self.assertIn("10.0.0.5", c.suppressed)

    def test_two_aliases_for_one_gpu_count_once(self):
        c = self.cluster([(name, ({"target": name, "source": "explicit", "explicit": True}, self.channel(sample())))
                          for name in ("a", "b")])
        self.assertEqual(c.snapshot()["summary"]["gpus"], 1)

    def test_discovery_preserves_new_unreachable_node(self):
        c = self.cluster([("a", ({"target": "a", "source": "ssh-config"}, self.channel(None, "offline")))])
        self.assertEqual(c.snapshot()["nodes"][0]["status"], "offline")

    def test_error_node_not_silently_dropped(self):
        s = sample()
        s.update(is_spark=False, gpus=[], errors={"gpu": "driver timeout"})
        c = self.cluster([("a", ({"target": "a", "source": "ssh-config"}, self.channel(s)))])
        self.assertEqual(len(c.snapshot()["nodes"]), 1)

    def test_non_spark_gpu_discovery_is_excluded(self):
        s = sample()
        s["is_spark"] = False
        c = self.cluster([("a", ({"target": "a", "source": "ssh-config"}, self.channel(s)))])
        self.assertEqual(c.snapshot()["nodes"], [])

    def test_offline_explicit_node_keeps_last_sample(self):
        c = self.cluster([("a", ({"target": "a", "source": "explicit", "explicit": True},
                                 self.channel(sample(), "offline")))])
        n = c.snapshot()["nodes"][0]
        self.assertEqual(n["sample"]["hostname"], "alpha")
        self.assertEqual(n["status"], "offline")


class PlotTests(unittest.TestCase):
    def test_percent_is_vertical_position_on_shared_scale(self):
        samples = [(0, 0, 100), (120, 0, 100)]
        gpu = st.trace_cells(samples, 1, 61, 11, 120, 120)
        ram = st.trace_cells(samples, 2, 61, 11, 120, 120)
        self.assertEqual({row for row, _ in gpu}, {10})
        self.assertEqual({row for row, _ in ram}, {0})
        self.assertEqual({col for _, col in gpu}, set(range(61)))

    def test_usage_jump_draws_connected_vertical_line(self):
        cells = st.trace_cells([(0, 0, 0), (60, 100, 0)], 1, 61, 11, 120, 120)
        self.assertTrue({(row, 30) for row in range(11)} <= cells.keys())
        self.assertIn((10, 0), cells)
        self.assertIn((0, 30), cells)
        self.assertNotIn((0, 60), cells)

    def test_current_value_holds_to_now_only_when_fresh_and_online(self):
        samples = [(118, 50, 60)]
        live = st.trace_cells(samples, 1, 121, 11, 120, 6, extend=True)
        offline = st.trace_cells(samples, 1, 121, 11, 120, 6, extend=False)
        stale = st.trace_cells(samples, 1, 121, 11, 130, 6, extend=True)
        self.assertIn((5, 120), live)
        self.assertNotIn((5, 120), offline)
        self.assertNotIn((5, 120), stale)

    def test_missing_data_and_outages_leave_gaps(self):
        samples = [(0, 20, 80), (2, 20, 80), (4, None, 80), (6, 20, 80), (60, 20, 80)]
        cells = st.trace_cells(samples, 1, 121, 11, 120, 6)
        self.assertIn((8, 2), cells)
        self.assertIn((8, 6), cells)
        self.assertNotIn((8, 4), cells)
        self.assertNotIn((8, 30), cells)

    def test_window_clipping_and_invalid_values_stay_inside_plot(self):
        samples = [(-100, 20, 40), (-2, -50, 40), (2, 150, 40), (4, math.nan, 40)]
        cells = st.trace_cells(samples, 1, 121, 11, 120, 6)
        self.assertTrue(all(0 <= row < 11 and 0 <= col < 121 for row, col in cells))
        self.assertIn((10, 0), cells)
        self.assertIn((0, 2), cells)
        self.assertFalse(st.trace_cells([(-10, 50, 50)], 1, 121, 11, 120, 6))

    def test_different_sampling_times_share_time_axis(self):
        early = st.trace_cells([(60, 50, 50)], 1, 121, 11, 120, 6)
        late = st.trace_cells([(90, 50, 50)], 1, 121, 11, 120, 6)
        self.assertEqual(set(early), {(5, 60)})
        self.assertEqual(set(late), {(5, 90)})

    def test_repainting_inside_time_bin_does_not_deform_history(self):
        step = st.HISTORY_SECONDS / 79
        samples = [(1100.13, 20, 60), (1103.67, 80, 60), (1107.12, 40, 60)]
        a = st.trace_cells(samples, 1, 80, 11, 800.1 * step, 6)
        b = st.trace_cells(samples, 1, 80, 11, 800.9 * step, 6)
        self.assertTrue(a)
        self.assertEqual(a, b)

    def test_time_step_translates_whole_trace_without_changing_shape(self):
        step = st.HISTORY_SECONDS / 79
        samples = [(1100.13, 20, 60), (1103.67, 80, 60), (1107.12, 40, 60)]
        a = st.trace_cells(samples, 1, 80, 11, 800.1 * step, 6)
        b = st.trace_cells(samples, 1, 80, 11, 801.1 * step, 6)
        self.assertEqual({(r, c - 1): shape for (r, c), shape in a.items()}, b)

    def test_ui_refreshes_and_asynchronous_samples_do_not_scroll_repeatedly(self):
        clock = st.PlotClock(2, 100)
        for t in (100.1, 100.4, 100.8, 101.9):
            self.assertEqual(clock.update(t, changed=True), 100)
        self.assertEqual(clock.update(102, changed=False), 102)
        self.assertEqual(clock.update(103, changed=False), 102)
        self.assertEqual(clock.update(200, changed=False), 102)

    def test_paused_chart_resumes_with_pending_data(self):
        clock = st.PlotClock(2, 100)
        self.assertEqual(clock.update(105, changed=True, paused=True), 100)
        self.assertEqual(clock.update(110, changed=True, paused=True), 100)
        self.assertEqual(clock.update(111, changed=False), 111)


class TransportTests(unittest.TestCase):
    def test_local_bootstrap_stream_and_cleanup(self):
        import os
        channel = st.Channel(None, ["--worker", "--interval", "0.5"])
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                value, _, _, _ = channel.snapshot()
                if value and value["seq"] >= 2:
                    break
                time.sleep(.05)
            self.assertGreaterEqual(value["seq"], 2)
            pid = channel.proc.pid
        finally:
            channel.close()
        self.assertFalse(channel.thread.is_alive())
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    def test_disconnected_stream_reconnects(self):
        class FlakyChannel(st.Channel):
            attempts = 0

            def command(self):
                self.attempts += 1
                code = ("import sys,json,time; sys.stdin.buffer.readline(); "
                        f"print(json.dumps({{'seq':{self.attempts}}}),flush=True); time.sleep(.1)")
                return [st.sys.executable, "-u", "-c", code]

        channel = FlakyChannel(None, ["--interval", "0.5"])
        try:
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                value, _, _, _ = channel.snapshot()
                if value and value["seq"] >= 2:
                    break
                time.sleep(.05)
            self.assertGreaterEqual(value["seq"], 2)
        finally:
            channel.close()
        self.assertFalse(channel.thread.is_alive())


if __name__ == "__main__":
    unittest.main()
