from dataclasses import replace
from io import BytesIO
from unittest.mock import patch, AsyncMock
import unittest
from zipfile import ZipFile

from monitor.phase6a import archives as ar, source as src

P = src.Archive("perp", 1, "2026-09")
M = src.MINUTE


def line(t=0, size=M, scale=1):
    return f"{t*scale},10,11,9,10,4,{(t+size)*scale-1},40,5,1,10,0"


def zipped(lines, member=P.name[:-4] + ".csv", header=ar.HEADER):
    buf = BytesIO()
    with ZipFile(buf, "w") as z:
        z.writestr(member, "\n".join(([header] if header else []) + lines))
    return buf.getvalue()


class PublicData(unittest.TestCase):
    def test_inventory_and_units(self):
        self.assertEqual(len({s.url for s in src.SOURCES}), 113)
        self.assertTrue(all(s.url.startswith("https://data.binance.vision/data/") for s in src.SOURCES))
        self.assertEqual(ar.unit(src.Archive("spot", 5, "2024-12")), 1)
        self.assertEqual(ar.unit(src.Archive("spot", 5, "2025-01")), 1000)
        self.assertEqual(ar.unit(P), 1)
        for bad in (("perp", 5, "2026-10"), ("spot", 5, "2026-09"), ("perp", True, "2026-01")):
            with self.assertRaises(ValueError):
                src.Archive(*bad)

    def test_exact_digest_and_name(self):
        good = ("0"*64 + "  " + P.name).encode()
        self.assertEqual(src.checksum(P, good), "0"*64)
        for raw in (good[:-1], good + b"/other", good + b"\n" + good, good.replace(b"BTC", b"ETH")):
            with self.assertRaises(ValueError):
                src.checksum(P, raw)

    def test_damaged_cache_and_source_identity(self):
        data = b"zip-payload"
        digest = src.digest(data)
        record = dict(url=P.url, checksum=digest + "  " + P.name, sha256=digest, bytes=len(data))
        with patch.object(src, "checked_file", return_value=data):
            self.assertEqual(src.read_zip(P, record), data)
            with self.assertRaises(ValueError):
                src.read_zip(P, {**record, "url": P.url + "?x"})
        with patch.object(src, "checked_file", return_value=b"ZIP-payload"), self.assertRaises(ValueError):
            src.read_zip(P, record)

    def test_manifest_must_be_complete(self):
        raw = src.encode(dict(files={}, freeze_sha256=src.FREEZE))
        with patch.object(src, "preflight"), patch.object(src, "checked_file", return_value=raw):
            for key in ("0"*64, src.digest(raw)):
                with self.assertRaises(ValueError):
                    src.snapshot(key)

    def test_bad_grid_header_member(self):
        with patch.object(ar, "bounds", return_value=(0, 2*M)):
            self.assertEqual([b.t for b in ar.decode(P, zipped([line(), line(M)]))], [M, 2*M])
            for buf in (zipped([line(), line()]), zipped([line(M), line()]), zipped([line()]),
                        zipped([line(), line(2*M)]), zipped([line(), line(M), line(2*M)]),
                        zipped([line(), line(M)], header="bad"), zipped([line(), line(M)], "../file")):
                with self.assertRaises(ValueError):
                    ar.decode(P, buf)

    def test_units_end_and_notional(self):
        self.assertEqual(ar.parse(line(scale=1000), 0, M, 1000).t, M)
        for idx, changed in ((1, "0"), (1, "NaN"), (2, "9"), (4, "-1"), (5, "0"), (6, "60000"),
                             (7, "39e0"), (8, "0"), (8, "1.5"), (9, "5"), (10, "23"), (11, "")):
            values = line().split(",")
            values[idx] = changed
            with self.assertRaises(ValueError):
                ar.parse(",".join(values), 0, M, 1)
        with self.assertRaises(ValueError):
            ar.parse(line(), 0, M, 1000)
        empty = ar.parse("0,10,10,10,10,0,59999,0,0,0,0,0", 0, M, 1)
        self.assertEqual(empty.count, 0)

    def test_native_values_not_spliced(self):
        one = [ar.parse(line(i*M), i*M, M, 1) for i in range(5)]
        first = one[0]
        five = replace(first, t=5*M, volume=20, quote=200, count=25, taker=5, buy=50)
        self.assertEqual(ar.reconcile([five], one), [])
        self.assertEqual(ar.reconcile([replace(five, count=24)], one),
                         [dict(close_exclusive=5*M, native5m_vs_aggregated1m=dict(count=["24", "25"]))])
        with self.assertRaises(ValueError):
            ar.reconcile([five], one[1:])

    def test_tail_is_trimmed_separately(self):
        whole = {("perp", size): [replace(ar.parse(line(), 0, M, 1), t=src.STOP+i*M)
                                   for i in range(size, 100, size)] for size in (1, 5)}
        with patch.object(ar, "verified_month", return_value=whole):
            trimmed = ar.study_month({}, "2026-09")
        self.assertEqual(trimmed["perp", 1][-1].t, src.STOP + 61*M)
        self.assertEqual(trimmed["perp", 5][-1].t, src.STOP + 65*M)

    def test_archive_receipt_must_stay_fixed(self):
        with patch.object(ar, "audit", return_value={"resolution_conflicts": []}), self.assertRaises(ValueError):
            ar.verify_audit()


class PublicTransport(unittest.IsolatedAsyncioTestCase):
    async def test_cache_is_rechecked_before_reuse(self):
        raw = ("0" * 64 + "  " + P.name).encode()
        with patch.object(src, "get", AsyncMock(return_value=raw)) as get, patch.object(
                src, "archive_path") as path, patch.object(src, "checked_file", return_value=b"changed"):
            path.return_value.exists.return_value = True
            path.return_value.stat.return_value.st_size = 7
            with self.assertRaises(ValueError):
                await src.fetch_one(None, P)
            get.assert_awaited_once_with(None, P.url + ".CHECKSUM", 512)
