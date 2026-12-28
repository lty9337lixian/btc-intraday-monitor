"""Two local closed USD-M samples; reconstructed header, never a fresh REST response."""
import gzip
from hashlib import sha256
import json
from pathlib import Path
import tempfile
from time import process_time, perf_counter

from monitor.phase5g.guard import Budget, GiB
from monitor.phase5g.ledger import DIRECTORY, Ledger, canonical
from monitor.phase5g.replay import verify_session

ROOT = Path(__file__).resolve().parents[3]
SAMPLES = [
    ("field01", (
        ("1797228227098-8cb48a187095", "c2f5676339d19d3f4661db25f3414181d62f1f4c0f266144e2ef7e6ccc7a1b9d"),
        ("1797228300428-8cb48a187095", "ffc20b0be76e883687703770dea4e482e6dc1f5b93932165645894f69945b944"))),
    ("field02", (
        ("1797228425242-555d9b5b1791", "b749bf6eaba2262785b84a934d26dc8847b4df7f6207b7fee7c65a5b86ecbbe1"),
        ("1797228535896-555d9b5b1791", "855e7200769bf1738611f062d011af7a7e78617dde0dff0d7f5801c06bf9e5ab"))),
]


def sample(label, files):
    frames = []
    for stem, pin in files:
        path = ROOT/"runtime"/"phase5b"/label/"depth"/(stem+".ndjson.gz")
        raw = path.read_bytes()
        if sha256(raw).hexdigest() != pin:
            raise ValueError("changed fixture")
        lines = gzip.decompress(raw).splitlines()
        if not frames:
            book = json.loads(lines[0])["checkpoint"]
            if book["synced"]:
                raise ValueError("expected fresh checkpoint")
        for i, line in enumerate(lines[1:], 1):
            seq, wall, event = json.loads(line)
            if i != seq:
                raise ValueError("ordering")
            frames.append(("ws", canonical(event).decode(), wall))
    first = frames[0][2]
    anchor = {k:book[k] for k in ("lastUpdateId", "bids", "asks")}
    anchor.update(E=first, T=first)
    frames.insert(1, ("snapshot", canonical(anchor).decode(), first))
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp).resolve()/DIRECTORY
        root.mkdir(mode=0o700)
        mono = 0
        def limits():
            return Budget(8*GiB, GiB, 0, 18*GiB, mono//5000*5000, True)
        cpu, elapsed = process_time(), perf_counter()
        with Ledger(root, limits, lambda:mono) as out:
            for kind, text, wall in frames:
                mono = wall - first
                out.push(kind, text, wall, mono)
        cpu = round(process_time()-cpu, 4)
        elapsed = round(perf_counter()-elapsed, 4)
        def same(n, wall, _, kind, body):
            if (kind, body, wall) != frames[n-1]:
                raise ValueError("replay changed")
        result = verify_session(sorted(root.glob("*.seal.json")), on_record=same)
        if len(frames) != result["updates"]+result["snapshots"]:
            raise ValueError("frame count")
        return dict(source=label, events=result["updates"], replay_equal=True,
                    reconstructed_anchors=result["anchors"], observed_span_ms=mono,
                    write_cpu_s=cpu, write_elapsed_s=elapsed,
                    compressed_bytes=result["compressed_bytes"], boundary=result["boundary"])


if __name__ == "__main__":
    print(json.dumps([sample(*entry) for entry in SAMPLES], indent=2))
