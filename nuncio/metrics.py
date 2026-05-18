from __future__ import annotations

import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, Iterable, List, Optional, Tuple


ALLOWED_LABELS = {"message_type", "error_code", "auth_reason", "role"}


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels_key(labelnames: Tuple[str, ...], labels: Dict[str, str]) -> Tuple[str, ...]:
    return tuple(labels.get(name, "") for name in labelnames)


class Metric:
    def __init__(self, name: str, help_text: str, labelnames: Optional[Iterable[str]] = None) -> None:
        self.name = name
        self.help = help_text
        self.labelnames = tuple(labelnames or ())
        unknown = [l for l in self.labelnames if l not in ALLOWED_LABELS]
        if unknown:
            raise ValueError(f"Unsupported label(s): {unknown}")

    def _validate_labels(self, labels: Dict[str, str]) -> None:
        for key in labels.keys():
            if key not in self.labelnames:
                raise ValueError(f"Label '{key}' not allowed for metric '{self.name}'")
        missing = [l for l in self.labelnames if l not in labels]
        if missing:
            raise ValueError(f"Missing label(s) {missing} for metric '{self.name}'")

    def render(self) -> str:
        raise NotImplementedError


class Counter(Metric):
    def __init__(self, name: str, help_text: str, labelnames: Optional[Iterable[str]] = None) -> None:
        super().__init__(name, help_text, labelnames)
        self._values: Dict[Tuple[str, ...], float] = {}

    def inc(self, amount: float = 1.0, **labels: str) -> None:
        self._validate_labels(labels)
        key = _labels_key(self.labelnames, labels)
        self._values[key] = self._values.get(key, 0.0) + float(amount)

    def render(self) -> str:
        lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} counter"]
        if not self.labelnames:
            value = self._values.get((), 0.0)
            lines.append(f"{self.name} {value}")
            return "\n".join(lines)
        for key, value in self._values.items():
            label_pairs = []
            for idx, label in enumerate(self.labelnames):
                label_pairs.append(f'{label}="{_escape(key[idx])}"')
            lines.append(f"{self.name}{{{','.join(label_pairs)}}} {value}")
        return "\n".join(lines)


class Gauge(Metric):
    def __init__(self, name: str, help_text: str, labelnames: Optional[Iterable[str]] = None) -> None:
        super().__init__(name, help_text, labelnames)
        self._values: Dict[Tuple[str, ...], float] = {}

    def inc(self, amount: float = 1.0, **labels: str) -> None:
        self._validate_labels(labels)
        key = _labels_key(self.labelnames, labels)
        self._values[key] = self._values.get(key, 0.0) + float(amount)

    def dec(self, amount: float = 1.0, **labels: str) -> None:
        self.inc(-amount, **labels)

    def set(self, value: float, **labels: str) -> None:
        self._validate_labels(labels)
        key = _labels_key(self.labelnames, labels)
        self._values[key] = float(value)

    def render(self) -> str:
        lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} gauge"]
        if not self.labelnames:
            value = self._values.get((), 0.0)
            lines.append(f"{self.name} {value}")
            return "\n".join(lines)
        for key, value in self._values.items():
            label_pairs = []
            for idx, label in enumerate(self.labelnames):
                label_pairs.append(f'{label}="{_escape(key[idx])}"')
            lines.append(f"{self.name}{{{','.join(label_pairs)}}} {value}")
        return "\n".join(lines)


class Histogram(Metric):
    def __init__(self, name: str, help_text: str, buckets: Iterable[float], labelnames: Optional[Iterable[str]] = None) -> None:
        super().__init__(name, help_text, labelnames)
        self._buckets = sorted([float(b) for b in buckets])
        self._counts: Dict[Tuple[str, ...], List[int]] = {}
        self._sum: Dict[Tuple[str, ...], float] = {}
        self._count: Dict[Tuple[str, ...], int] = {}

    def observe(self, value: float, **labels: str) -> None:
        self._validate_labels(labels)
        key = _labels_key(self.labelnames, labels)
        if key not in self._counts:
            self._counts[key] = [0] * (len(self._buckets) + 1)
            self._sum[key] = 0.0
            self._count[key] = 0
        for idx, bound in enumerate(self._buckets):
            if value <= bound:
                self._counts[key][idx] += 1
        self._counts[key][-1] += 1
        self._sum[key] += float(value)
        self._count[key] += 1

    def render(self) -> str:
        lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} histogram"]
        for key, counts in self._counts.items():
            for idx, bound in enumerate(self._buckets):
                labels = list(self.labelnames)
                label_values = list(key)
                labels.append("le")
                label_values.append(str(bound))
                label_pairs = [f'{labels[i]}="{_escape(label_values[i])}"' for i in range(len(labels))]
                lines.append(f"{self.name}_bucket{{{','.join(label_pairs)}}} {counts[idx]}")
            labels = list(self.labelnames)
            label_values = list(key)
            labels.append("le")
            label_values.append("+Inf")
            label_pairs = [f'{labels[i]}="{_escape(label_values[i])}"' for i in range(len(labels))]
            lines.append(f"{self.name}_bucket{{{','.join(label_pairs)}}} {counts[-1]}")
            label_pairs = []
            for idx, label in enumerate(self.labelnames):
                label_pairs.append(f'{label}="{_escape(key[idx])}"')
            label_str = f"{{{','.join(label_pairs)}}}" if label_pairs else ""
            lines.append(f"{self.name}_sum{label_str} {self._sum.get(key, 0.0)}")
            lines.append(f"{self.name}_count{label_str} {self._count.get(key, 0)}")
        return "\n".join(lines)


class MetricsRegistry:
    def __init__(self) -> None:
        self._metrics: List[Metric] = []

    def register(self, metric: Metric) -> Metric:
        self._metrics.append(metric)
        return metric

    def render(self) -> str:
        return "\n".join(m.render() for m in self._metrics if m is not None).strip() + "\n"


class Metrics:
    def __init__(self, registry: MetricsRegistry, buckets: Dict[str, List[float]]) -> None:
        self.registry = registry
        self.connections_active = registry.register(Gauge("nuncio_connections_active", "Active connections"))
        self.connections_total = registry.register(Counter("nuncio_connections_total", "Total connections"))
        self.sessions_active = registry.register(Gauge("nuncio_sessions_active", "Active sessions"))
        self.sessions_created_total = registry.register(Counter("nuncio_sessions_created_total", "Sessions created"))
        self.sessions_ended_total = registry.register(Counter("nuncio_sessions_ended_total", "Sessions ended"))
        self.handshake_success_total = registry.register(Counter("nuncio_handshake_success_total", "Successful handshakes"))
        self.handshake_failure_total = registry.register(
            Counter("nuncio_handshake_failure_total", "Failed handshakes", labelnames=["error_code"])
        )
        self.auth_success_total = registry.register(Counter("nuncio_auth_success_total", "Auth success"))
        self.auth_failure_total = registry.register(
            Counter("nuncio_auth_failure_total", "Auth failure", labelnames=["auth_reason"])
        )
        self.messages_received_total = registry.register(
            Counter("nuncio_messages_received_total", "Messages received", labelnames=["message_type"])
        )
        self.messages_sent_total = registry.register(
            Counter("nuncio_messages_sent_total", "Messages sent", labelnames=["message_type"])
        )
        self.errors_total = registry.register(
            Counter("nuncio_errors_total", "Errors sent", labelnames=["error_code"])
        )
        self.handshake_latency_ms = registry.register(
            Histogram("nuncio_handshake_latency_ms", "Handshake latency in ms", buckets["handshake"])
        )
        self.route_latency_ms = registry.register(
            Histogram("nuncio_route_latency_ms", "Route latency in ms", buckets["route"], labelnames=["message_type"])
        )


class _MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        registry = self.server.registry  # type: ignore[attr-defined]
        if self.path != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        payload = registry.render().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, fmt: str, *args) -> None:
        # Silence default HTTP server logging
        return


class MetricsHTTPServer:
    def __init__(self, host: str, port: int, registry: MetricsRegistry) -> None:
        self._server = ThreadingHTTPServer((host, port), _MetricsHandler)
        self._server.registry = registry  # type: ignore[attr-defined]
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
        self._thread = None

    @property
    def address(self) -> Tuple[str, int]:
        host, port = self._server.server_address
        return str(host), int(port)


def _parse_buckets(raw: str, fallback: List[float]) -> List[float]:
    if not raw:
        return fallback
    buckets: List[float] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            buckets.append(float(item))
        except ValueError:
            continue
    return buckets or fallback


def default_buckets() -> Dict[str, List[float]]:
    handshake_default = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]
    route_default = [1, 5, 10, 25, 50, 100, 250, 500, 1000]
    return {
        "handshake": _parse_buckets(os.getenv("NUNCIO_METRICS_HANDSHAKE_BUCKETS", ""), handshake_default),
        "route": _parse_buckets(os.getenv("NUNCIO_METRICS_ROUTE_BUCKETS", ""), route_default),
    }


def enabled_from_env() -> bool:
    value = os.getenv("NUNCIO_METRICS_ENABLED", "true").strip().lower()
    return value not in ("0", "false", "no", "off")

