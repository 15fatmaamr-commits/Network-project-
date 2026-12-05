"""Live server metrics (exposed at GET /metrics and shown on /stats)."""
import collections
import time


class Metrics:
    def __init__(self):
        self.started = time.time()
        self.conns = {"ws": 0, "sse": 0, "tcp": 0}   # currently open chat connections
        self.total_connections = 0                    # ever opened
        self.msgs_in = 0       # messages accepted from senders (stored)
        self.msgs_out = 0      # message frames queued to recipients (fan-out)
        self.bytes_in = 0
        self.bytes_out = 0
        self.errors = 0
        self.slow_dropped = 0  # clients disconnected because their outbound queue overflowed
        self.abrupt = 0        # connections that vanished without a close handshake
        self._buckets = collections.deque(maxlen=12)  # [second, msgs_in, msgs_out, bytes_in, bytes_out]

    def _bucket(self):
        sec = int(time.time())
        if not self._buckets or self._buckets[-1][0] != sec:
            self._buckets.append([sec, 0, 0, 0, 0])
        return self._buckets[-1]

    def add(self, mi=0, mo=0, bi=0, bo=0):
        self.msgs_in += mi
        self.msgs_out += mo
        self.bytes_in += bi
        self.bytes_out += bo
        b = self._bucket()
        b[1] += mi
        b[2] += mo
        b[3] += bi
        b[4] += bo

    def rates(self, window=5):
        """Average per-second rates over the last `window` *completed* seconds."""
        now = int(time.time())
        sel = [b for b in self._buckets if now - window <= b[0] < now]
        tot = [sum(b[i] for b in sel) for i in range(1, 5)]
        return {"msgs_in_per_s": tot[0] / window, "msgs_out_per_s": tot[1] / window,
                "bytes_in_per_s": tot[2] / window, "bytes_out_per_s": tot[3] / window}

    def snapshot(self):
        d = {
            "uptime_s": round(time.time() - self.started, 1),
            "connections": dict(self.conns, total=sum(self.conns.values())),
            "connections_ever": self.total_connections,
            "messages_received": self.msgs_in,
            "messages_delivered": self.msgs_out,
            "bytes_in": self.bytes_in,
            "bytes_out": self.bytes_out,
            "errors": self.errors,
            "slow_clients_dropped": self.slow_dropped,
            "abrupt_disconnects": self.abrupt,
        }
        d.update({k: round(v, 2) for k, v in self.rates().items()})
        return d
