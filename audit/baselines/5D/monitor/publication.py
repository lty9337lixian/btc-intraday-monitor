"""Post-commit witnesses for the single tape writer in the recorder process."""
from collections import deque
from pathlib import Path
from threading import Lock


_lock = Lock()
_writers = {}


class TapePrefix:
    """Bounded history. Only the recorder writer publishes a prefix, never a reader."""

    def __init__(self, directory, conn, clock):
        self.path = Path(directory).resolve()
        self.history = deque(maxlen=256)
        # At restart, even an old block is first witnessed NOW. Exclude any tail
        # whose payload transaction completed but publication did not.
        last = conn.execute("SELECT coalesce((SELECT min(id)-1 FROM blocks INDEXED BY "
                            "unpublished WHERE ready IS NULL),max(id),0) FROM blocks").fetchone()[0]
        self.history.append((last, clock()))
        with _lock:
            _writers[self.path] = self

    def confirm(self, last, stamp):
        # A clock step backwards cannot make an earlier late prefix visible.
        with _lock:
            if not self.history or last <= self.history[-1][0]:
                self.history.clear()
                return
            self.history.append((last, max(stamp, self.history[-1][1])))

    def close(self):
        with _lock:
            if _writers.get(self.path) is self:
                del _writers[self.path]


def tape_proof(directory, cutoff):
    path = Path(directory).resolve()
    with _lock:
        writer = _writers.get(path)
        if writer:
            return next(([last, stamp] for last, stamp in reversed(writer.history)
                         if stamp <= cutoff), None)
    return None


def tape_bound(directory, cutoff):
    witness = tape_proof(directory, cutoff)
    return witness[0] if witness is not None else None
