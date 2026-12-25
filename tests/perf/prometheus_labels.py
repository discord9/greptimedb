#!/usr/bin/env python3
# Copyright 2023 Greptime Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Local HTTP perf case for the Prometheus labels API over a Narthex table."""

import argparse
from collections import namedtuple
import concurrent.futures
import json
import math
import random
import re
import secrets
import struct
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

try:
    import snappy as _snappy
except ImportError:
    _snappy = None

SEED, TS_MS, WINDOW_S, BASE_URL = 20260101, 1704067200000, 60, None
Cfg = namedtuple("Cfg", "metrics series namespaces workloads pods nodes iterations")
FULL = Cfg(1024, 300000, 64, 512, 120000, 512, 20)
SMOKE = Cfg(40, 2400, 8, 32, 1024, 64, 3)
LARGE = Cfg(10240, 3000000, 640, 5120, 1200000, 5120, 20)
CLUSTERS = ("us-east-1-prod", "us-west-2-prod", "eu-central-1-prod")
NS_ROOTS = (
    "prod-checkout prod-payments prod-catalog prod-identity prod-search prod-orders "
    "staging-checkout staging-payments qa-platform dev-sandbox kube-system kube-public "
    "kube-node-lease observability monitoring logging tracing ingress-nginx cert-manager "
    "istio-system argocd flux-system database batch ml-serving data-pipeline edge-gateway "
    "default platform-system"
).split()
WL_ROOTS = (
    "checkout-api checkout-worker payment-gateway payment-worker catalog-api "
    "catalog-indexer identity-api identity-worker search-api search-indexer orders-api "
    "orders-worker frontend web-gateway admin-api notification-worker email-worker "
    "shipping-api inventory-api recommendation-api fraud-engine billing-api "
    "reporting-worker analytics-api ingress-controller cert-manager external-dns "
    "prometheus alertmanager grafana loki tempo otel-collector jaeger-collector "
    "argocd-server coredns kube-proxy metrics-server node-exporter fluent-bit log-agent "
    "metric-exporter data-pipeline etl-worker ml-serving model-server feature-store "
    "cache-proxy"
).split()
CONTAINERS = "app istio-proxy sidecar metrics-exporter log-agent".split()
_SPECIFIC = dict(
    mode="user system idle iowait irq softirq steal nice",
    interface="eth0 eth1 cali0 cali1 cni0 ens5",
    device="nvme0n1 nvme1n1 sda sdb dm-0 dm-1",
    mountpoint="/ /var/lib/kubelet /var/lib/containerd /data /boot",
    resource="cpu memory ephemeral_storage pods",
    phase="Running Pending Succeeded Failed Unknown",
    condition="Ready ContainersReady Initialized PodScheduled",
    condition_status="true false unknown",
    volume="data-0 data-1 logs-0 cache-0 pgdata-0",
    grpc_service=(
        "checkout.OrderService payment.PaymentService catalog.CatalogService auth.AuthService"
    ),
    grpc_method="CreateOrder GetOrder Charge Authorize GetItem ListItems Validate",
    grpc_code=(
        "OK Canceled InvalidArgument DeadlineExceeded NotFound PermissionDenied "
        "Internal Unavailable"
    ),
    method="GET POST PUT PATCH DELETE OPTIONS",
    status="200 201 204 400 403 404 429 500 502 503",
    route=(
        "/api/v1/orders /api/v1/orders/{id} /api/v1/payments /api/v1/catalog "
        "/healthz /metrics /login"
    ),
)
SPECIFIC = {key: value.split() for key, value in _SPECIFIC.items()}
FAMILIES = (
    ("container_cpu_usage_seconds_total", True, (("mode", "mode"),)),
    ("container_memory_working_set_bytes", True, ()),
    ("container_network_receive_bytes_total", True, (("interface", "interface"),)),
    (
        "container_fs_writes_bytes_total",
        True,
        (("device", "device"), ("mountpoint", "mountpoint")),
    ),
    ("kube_pod_container_status_ready", True, ()),
    (
        "kube_pod_container_resource_requests_cpu_cores",
        True,
        (("resource", "resource"),),
    ),
    ("kube_pod_status_phase", False, (("phase", "phase"),)),
    (
        "kube_pod_status_ready",
        False,
        (("condition", "condition"), ("status", "condition_status")),
    ),
    ("kube_pod_info", False, ()),
    ("kubelet_volume_stats_used_bytes", False, (("volume", "volume"),)),
    (
        "grpc_server_handled_total",
        True,
        (
            ("grpc_service", "grpc_service"),
            ("grpc_method", "grpc_method"),
            ("grpc_code", "grpc_code"),
        ),
    ),
    (
        "http_server_requests_seconds_count",
        True,
        (("method", "method"), ("status", "status"), ("route", "route")),
    ),
)


def allocate(total, count, alpha):
    weights = [1.0 / ((i + 1) ** alpha) for i in range(count)]
    remaining = total - count
    if remaining < 0:
        raise ValueError("--series must be at least --metrics")
    total_weight = sum(weights)
    raw = [remaining * w / total_weight for w in weights]
    floors = [math.floor(v) for v in raw]
    counts = [1 + f for f in floors]
    order = sorted(range(count), key=lambda i: (-(raw[i] - floors[i]), i))
    for i in order[: remaining - sum(floors)]:
        counts[i] += 1
    return counts


class Dataset:
    def __init__(self, cfg, run_id):
        self.cfg = cfg
        self.prefix = f"plp_{run_id}"
        pairs = [(FAMILIES[i % len(FAMILIES)], i // len(FAMILIES)) for i in range(cfg.metrics)]
        self.families = [family for family, _ in pairs]
        self.metric_names = [f"{self.prefix}_{family[0]}_s{shard:03d}" for family, shard in pairs]
        self.metric_counts = allocate(cfg.series, cfg.metrics, 1.05)
        self.metric_start, running = [], 0
        for count in self.metric_counts:
            self.metric_start.append(running)
            running += count
        if max(self.metric_counts) > cfg.pods:
            raise ValueError("each metric needs at most one unique pod per series")
        self.cover_mult = 7919
        while math.gcd(self.cover_mult, cfg.pods) != 1:
            self.cover_mult += 2
        rng = random.Random(SEED)
        self.namespaces = [
            NS_ROOTS[i]
            if i < len(NS_ROOTS)
            else f"{NS_ROOTS[i % len(NS_ROOTS)]}-{i // len(NS_ROOTS) + 1:02d}"
            for i in range(cfg.namespaces)
        ]
        self.workloads = [
            WL_ROOTS[i]
            if i < len(WL_ROOTS)
            else f"{WL_ROOTS[i % len(WL_ROOTS)]}-{i // len(WL_ROOTS) + 1:02d}"
            for i in range(cfg.workloads)
        ]
        self.workload_ns = [i % cfg.namespaces for i in range(cfg.workloads)]
        self.nodes = [
            f"ip-10-{10 + (i // 65536) % 200}.{(i // 256) % 256}.{i % 256}.ec2.internal"
            for i in range(cfg.nodes)
        ]
        self.node_clusters = [CLUSTERS[i % len(CLUSTERS)] for i in range(cfg.nodes)]
        weights = [1.0 / ((i + 1) ** 0.95) for i in range(cfg.workloads)]
        self.pod_wl = rng.choices(range(cfg.workloads), weights=weights, k=cfg.pods)
        self.pod_node = [i % cfg.nodes for i in range(cfg.pods)]
        self.pod_names = [
            f"{self.workloads[wl][:24]}-{rng.getrandbits(32):08x}-{i:05x}"
            for i, wl in enumerate(self.pod_wl)
        ]

    def pod_index(self, metric_index, local_index):
        return ((self.metric_start[metric_index] + local_index) * self.cover_mult) % self.cfg.pods

    def labels(self, metric_index, local_index):
        _, has_container, specific = self.families[metric_index]
        pod = self.pod_index(metric_index, local_index)
        wl, node = self.pod_wl[pod], self.pod_node[pod]
        labels = {
            "__name__": self.metric_names[metric_index],
            "namespace": self.namespaces[self.workload_ns[wl]],
            "workload": self.workloads[wl],
            "pod": self.pod_names[pod],
            "node": self.nodes[node],
            "cluster": self.node_clusters[node],
        }
        if has_container:
            labels["container"] = CONTAINERS[(pod + metric_index) % len(CONTAINERS)]
        for offset, (key, pool) in enumerate(specific):
            values = SPECIFIC[pool]
            labels[key] = values[(metric_index * 31 + local_index * 7 + offset * 13) % len(values)]
        return labels


class Case:
    def __init__(self, name, base_url, db, path, selector, label_name=None):
        self.name = name
        self.label_name = label_name
        self.match_all = selector is None
        self.exact = None
        self.regex = None
        self.matchers = []
        self.expected = set()
        self.match_desc = []
        params = [
            ("db", db),
            ("experimental_narthex", "true"),
            ("start", str(TS_MS // 1000)),
            ("end", str(TS_MS // 1000 + WINDOW_S)),
        ]
        if selector is not None:
            self.exact = selector.get("metric_exact")
            regex = selector.get("metric_regex")
            self.regex = re.compile(regex) if regex else None
            self.matchers = list(selector.get("matchers", ()))
            parts = []
            if self.exact:
                parts.append(f'__name__="{self.exact}"')
            if regex:
                parts.append(f'__name__=~"{regex}"')
            parts.extend(f'{key}="{value}"' for key, value in self.matchers)
            text = "{" + ",".join(parts) + "}"
            self.match_desc.append(text)
            params.append(("match[]", text))
        self.url = f"{base_url}{path}?{urllib.parse.urlencode(params)}"

    def observe(self, labels):
        if not self.match_all:
            if self.exact is not None and labels["__name__"] != self.exact:
                return
            if self.regex is not None and self.regex.fullmatch(labels["__name__"]) is None:
                return
            if any(labels.get(key, "") != value for key, value in self.matchers):
                return
        if self.label_name is None:
            self.expected.update(k for k, v in labels.items() if v)
        elif labels.get(self.label_name):
            self.expected.add(labels[self.label_name])


def build_cases(base_url, db, dataset):
    hot = dataset.labels(0, 0)
    hot_metric = dataset.metric_names[0]
    wide = f"^{re.escape(dataset.prefix)}_.*"
    hot_sel = (("namespace", hot["namespace"]), ("workload", hot["workload"]))
    hot_pod_sel = hot_sel + (("pod", hot["pod"]),)

    def label_values_path(label):
        return f"/v1/prometheus/api/v1/label/{urllib.parse.quote(label, safe='')}/values"

    labels_path = "/v1/prometheus/api/v1/labels"
    metric_names_path = label_values_path("__name__")
    namespace_values_path = label_values_path("namespace")
    pod_values_path = label_values_path("pod")
    specs = [
        ("labels_no_match", labels_path, None, None),
        ("labels_wide_name_regex", labels_path, {"metric_regex": wide}, None),
        ("labels_narrow_single_metric", labels_path, {"metric_exact": hot_metric}, None),
        ("metric_names_no_match", metric_names_path, None, "__name__"),
        (
            "metric_names_wide_name_regex",
            metric_names_path,
            {"metric_regex": wide},
            "__name__",
        ),
        (
            "metric_names_selective_matchers",
            metric_names_path,
            {"metric_regex": wide, "matchers": hot_pod_sel},
            "__name__",
        ),
        (
            "namespace_values_wide_regex",
            namespace_values_path,
            {"metric_regex": wide},
            "namespace",
        ),
        (
            "namespace_values_selective_matcher",
            namespace_values_path,
            {"metric_regex": wide, "matchers": (("mode", "user"), ("pod", hot["pod"]))},
            "namespace",
        ),
        ("pod_values_wide_regex", pod_values_path, {"metric_regex": wide}, "pod"),
        (
            "pod_values_wide_selective",
            pod_values_path,
            {"metric_regex": wide, "matchers": hot_sel},
            "pod",
        ),
        (
            "pod_values_narrow_single_metric",
            pod_values_path,
            {"metric_exact": hot_metric, "matchers": hot_sel},
            "pod",
        ),
    ]
    cases = [
        Case(name, base_url, db, path, selector, label_name)
        for name, path, selector, label_name in specs
    ]
    return cases, {
        "hot_metric": hot_metric,
        "hot_namespace": hot["namespace"],
        "hot_workload": hot["workload"],
        "hot_pod": hot["pod"],
        "wide_name_regex": wide,
        "pod_pool": dataset.cfg.pods,
    }


def encode_varint(v):
    out = bytearray()
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def field(number, payload):
    return encode_varint((number << 3) | 2) + encode_varint(len(payload)) + payload


def encode_write_request(series, timestamp_ms):
    out = bytearray()
    for labels in series:
        body = bytearray()
        for key in sorted(labels):
            if labels[key]:
                body += field(1, field(1, key.encode()) + field(2, labels[key].encode()))
        sample = b"\x09" + struct.pack("<d", 1.0) + b"\x10" + encode_varint(timestamp_ms)
        out += field(1, bytes(body + field(2, sample)))
    return bytes(out)


def snappy_literal(data):
    if _snappy is not None:
        return _snappy.compress(data)
    out = bytearray(encode_varint(len(data)))
    for offset in range(0, len(data), 65535):
        chunk = data[offset : offset + 65535]
        length = len(chunk) - 1
        if length < 60:
            out.append(length << 2)
        else:
            extra = 1 if length < 256 else 2
            out.append((59 + extra) << 2)
            out.extend(length.to_bytes(extra, "little"))
        out.extend(chunk)
    return bytes(out)


def http_call(method, url, data=None, headers=None, timeout=120):
    request = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def sql_rows(db, statement):
    url = f"{BASE_URL}/v1/sql?{urllib.parse.urlencode({'db': db})}"
    status, body = http_call(
        "POST",
        url,
        data=urllib.parse.urlencode({"sql": statement}).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    if status != 200:
        raise RuntimeError(f"SQL HTTP {status}: {body[:400].decode('utf-8', 'replace')}")
    parsed = json.loads(body)
    if "error" in parsed:
        raise RuntimeError(f"SQL failed: {parsed['error']}")
    output = parsed.get("output") or []
    if not output:
        return []
    return (output[0].get("records") or {}).get("rows") or []


def send_batch(db, physical_table, batch):
    body = snappy_literal(encode_write_request(batch, TS_MS))
    url = f"{BASE_URL}/v1/prometheus/write?" + urllib.parse.urlencode(
        {"db": db, "physical_table": physical_table, "experimental_narthex": "true"}
    )
    started = time.perf_counter()
    status, response = http_call(
        "POST",
        url,
        data=body,
        headers={
            "Content-Type": "application/x-protobuf",
            "Content-Encoding": "snappy",
        },
        timeout=300,
    )
    if not 200 <= status < 300:
        detail = response[:400].decode("utf-8", "replace")
        raise RuntimeError(f"remote write HTTP {status}: {detail}")
    return len(body), time.perf_counter() - started


def ingest(db, physical_table, dataset):
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)
    started = time.monotonic()
    stats = {"batches": 0, "series_sent": 0, "bytes": 0, "write": 0.0}

    def record(size, elapsed, count=0):
        stats["batches"] += 1
        stats["series_sent"] += count
        stats["bytes"] += size
        stats["write"] += elapsed

    try:
        seed = []
        for metric_index in range(dataset.cfg.metrics):
            seed.append(dataset.labels(metric_index, 0))
            if len(seed) >= 128:
                record(*send_batch(db, physical_table, seed), len(seed))
                seed = []
        if seed:
            record(*send_batch(db, physical_table, seed), len(seed))
        pending, inflight = [], []
        for metric_index in range(dataset.cfg.metrics):
            for local_index in range(1, dataset.metric_counts[metric_index]):
                pending.append(dataset.labels(metric_index, local_index))
                if len(pending) >= 2000:
                    inflight.append(pool.submit(send_batch, db, physical_table, pending))
                    stats["series_sent"] += len(pending)
                    pending = []
                    if len(inflight) >= 8:
                        done, inflight = concurrent.futures.wait(
                            inflight, return_when=concurrent.futures.FIRST_COMPLETED
                        )
                        for future in done:
                            record(*future.result())
                        inflight = list(inflight)
        if pending:
            inflight.append(pool.submit(send_batch, db, physical_table, pending))
            stats["series_sent"] += len(pending)
        for future in concurrent.futures.as_completed(inflight):
            record(*future.result())
    finally:
        pool.shutdown(wait=True)
    load_seconds = time.monotonic() - started
    if stats["series_sent"] != dataset.cfg.series:
        raise RuntimeError(f"sent {stats['series_sent']} series, expected {dataset.cfg.series}")
    flush_started = time.monotonic()
    sql_rows(db, f"ADMIN FLUSH_TABLE('{db}.{physical_table}')")
    flush_seconds = time.monotonic() - flush_started
    print(
        f"loaded {stats['series_sent']} unique series in {stats['batches']} batches "
        f"({load_seconds:.2f}s), flush {flush_seconds:.2f}s",
        file=sys.stderr,
        flush=True,
    )
    return {
        "batches": stats["batches"],
        "series_sent": stats["series_sent"],
        "bytes_sent": stats["bytes"],
        "load_seconds": round(load_seconds, 3),
        "write_request_seconds_sum": round(stats["write"], 3),
        "flush_seconds": round(flush_seconds, 3),
    }


def check_narthex(db, physical_table, metrics, prefix):
    rows = sql_rows(db, f"SHOW CREATE TABLE {physical_table}")
    ddl = rows[0][1] if rows and len(rows[0]) > 1 else json.dumps(rows)
    if "narthex" not in ddl.lower():
        raise RuntimeError(f"physical table is not Narthex: {ddl[:400]}")
    rows = sql_rows(
        db,
        f"SELECT count(*) FROM information_schema.tables WHERE table_schema='{db}' "
        f"AND table_name LIKE '{prefix}_%'",
    )
    table_count = int(rows[0][0]) if rows else 0
    if table_count != metrics + 1:
        raise RuntimeError(f"expected {metrics + 1} prefixed tables, found {table_count}")
    return {"show_create_narthex": True, "prefixed_tables": table_count}


def check_physical_count(db, physical_table, expected):
    rows = sql_rows(db, f"SELECT count(*) FROM {physical_table}")
    count = int(rows[0][0]) if rows else 0
    if count != expected:
        raise RuntimeError(f"physical table row count {count}, expected {expected}")
    return {"count": count, "expected": expected}


def percentile(latencies, p):
    if not latencies:
        return None
    index = min(len(latencies) - 1, max(0, math.ceil(p / 100.0 * len(latencies)) - 1))
    return latencies[index]


def measure(case):
    started = time.perf_counter()
    status, body = http_call("GET", case.url)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    if status != 200:
        detail = body[:400].decode("utf-8", "replace")
        raise RuntimeError(f"{case.name}: HTTP {status}: {detail}")
    parsed = json.loads(body)
    if parsed.get("status") != "success":
        return (
            elapsed_ms,
            len(body),
            0,
            f"status={parsed.get('status')} error={parsed.get('error', '')}",
        )
    data = parsed.get("data")
    if not isinstance(data, list) or any(not isinstance(v, str) for v in data):
        return elapsed_ms, len(body), 0, "data is not a list of strings"
    expected, actual = case.expected, set(data)
    if data != sorted(actual):
        return elapsed_ms, len(body), len(data), "response is not a sorted distinct set"
    if actual != expected:
        return (
            elapsed_ms,
            len(body),
            len(data),
            f"set mismatch expected={len(expected)} actual={len(actual)} "
            f"missing={sorted(expected - actual)[:5]} extra={sorted(actual - expected)[:5]}",
        )
    return elapsed_ms, len(body), len(data), None


def main(argv=None):
    global BASE_URL
    parser = argparse.ArgumentParser(description="Local Prometheus labels Narthex HTTP perf case.")
    parser.add_argument("--url", required=True, help="GreptimeDB HTTP base URL")
    size = parser.add_mutually_exclusive_group()
    size.add_argument("--smoke", action="store_true", help="fast small dataset")
    size.add_argument("--large", action="store_true", help="large multi-million series dataset")
    parser.add_argument("--concurrency", type=int, default=1, help="concurrent repeated refreshes")
    args = parser.parse_args(argv)
    if args.concurrency < 1:
        parser.error("--concurrency must be >= 1")
    BASE_URL = args.url.rstrip("/")
    if args.large:
        cfg = LARGE
    elif args.smoke:
        cfg = SMOKE
    else:
        cfg = FULL
    run_id = secrets.token_hex(4)
    physical_table, db = f"plp_{run_id}_physical", "public"
    dataset = Dataset(cfg, run_id)
    cases, hot = build_cases(BASE_URL, db, dataset)
    report = {
        "status": "error",
        "url": BASE_URL,
        "database": db,
        "run_id": run_id,
        "physical_table": physical_table,
        "config": {
            "smoke": args.smoke,
            "large": args.large,
            "metrics": cfg.metrics,
            "series": cfg.series,
            "namespaces": cfg.namespaces,
            "workloads": cfg.workloads,
            "pods": cfg.pods,
            "nodes": cfg.nodes,
            "iterations": cfg.iterations,
            "concurrency": args.concurrency,
            "seed": SEED,
            "timestamp_ms": TS_MS,
        },
        "dataset": {
            "max_series_in_one_metric": max(dataset.metric_counts),
            "min_series_in_one_metric": min(dataset.metric_counts),
            "hot": hot,
        },
        "uniqueness": None,
        "ingest": None,
        "narthex": None,
        "physical_count": None,
        "queries": [],
        "errors": [],
    }
    try:
        checked = 0
        for metric_index, count in enumerate(dataset.metric_counts):
            seen = set()
            for local_index in range(count):
                labels = dataset.labels(metric_index, local_index)
                key = tuple(sorted(labels.items()))
                if key in seen:
                    raise RuntimeError(f"duplicate series in {dataset.metric_names[metric_index]}")
                seen.add(key)
                checked += 1
                for case in cases:
                    case.observe(labels)
        if checked != cfg.series:
            raise RuntimeError(f"checked {checked} series, expected {cfg.series}")
        empty = [case.name for case in cases if not case.expected]
        if empty:
            raise RuntimeError(f"empty expected sets: {empty}")
        report["uniqueness"] = {
            "unique_series_verified": True,
            "distinct_series": checked,
            "distinct_pods": cfg.pods,
            "max_series_in_one_metric": max(dataset.metric_counts),
        }
        report["ingest"] = ingest(db, physical_table, dataset)
        report["narthex"] = check_narthex(db, physical_table, cfg.metrics, dataset.prefix)
        results = {}
        for case in cases:
            ms, size, count, error = measure(case)
            results[case.name] = {
                "first": {
                    "ms": round(ms, 3),
                    "response_bytes": size,
                    "actual_count": count,
                    "verified": error is None,
                    "error": error,
                },
                "repeated": {
                    "iterations": cfg.iterations,
                    "latencies_ms": [],
                    "response_bytes": [],
                    "verified": True,
                    "errors": [],
                },
            }
            print(f"{case.name}: {ms:.2f}ms {size}B count={count}", file=sys.stderr, flush=True)
            if error:
                raise RuntimeError(f"{case.name} first: {error}")
        tasks = [case for _ in range(cfg.iterations) for case in cases]

        def run_repeated(case):
            try:
                ms, size, _, error = measure(case)
                return case.name, ms, size, error
            except Exception as exc:  # noqa: BLE001
                return case.name, None, None, str(exc)

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            outcomes = list(pool.map(run_repeated, tasks))
        for name, ms, size, error in outcomes:
            record = results[name]["repeated"]
            if error:
                record["verified"] = False
                record["errors"].append(error)
                report["errors"].append(f"{name}: {error}")
            if ms is not None:
                record["latencies_ms"].append(ms)
                record["response_bytes"].append(size)
        for case in cases:
            record = results[case.name]["repeated"]
            latencies = sorted(record.pop("latencies_ms"))
            sizes = record.pop("response_bytes")
            if latencies:
                record["p50_ms"] = round(percentile(latencies, 50), 3)
                record["p95_ms"] = round(percentile(latencies, 95), 3)
                record["min_ms"] = round(latencies[0], 3)
                record["max_ms"] = round(latencies[-1], 3)
            else:
                record["p50_ms"] = None
                record["p95_ms"] = None
                record["min_ms"] = None
                record["max_ms"] = None
            record["response_bytes_min"] = min(sizes) if sizes else None
            record["response_bytes_max"] = max(sizes) if sizes else None
            report["queries"].append(
                {
                    "name": case.name,
                    "path": case.url.split("?")[0],
                    "match": case.match_desc,
                    "expected_count": len(case.expected),
                    **results[case.name],
                }
            )
        report["physical_count"] = check_physical_count(db, physical_table, cfg.series)
        report["status"] = "ok" if not report["errors"] else "error"
    except Exception as exc:  # noqa: BLE001
        report["errors"].append(str(exc))
        report["status"] = "error"
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["status"] == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())
