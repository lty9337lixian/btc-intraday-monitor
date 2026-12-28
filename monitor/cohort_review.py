"""Local 5C3. Recompute one time grid, including across capture boundaries.

Only consumes externally pinned 5C1 captures sharing the same observation time.
Never connects to an exchange, a database or the live recorder.
"""
from collections import Counter
from decimal import Context, Decimal, localcontext
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re

from . import followup, supply
from .followup_page import page
from .minute_review import GRACE, groups
from .supply_source import M, S

VERSION = "btc-cohort-v1"
MAX_DAYS = 7
MAX_FILES = 16
SHA = re.compile("[0-9a-f]{64}")


def require(ok, why):
    if not ok:
        raise ValueError(why)


def authenticated(source, expected):
    path = Path(source)
    require(path.is_file() and not path.is_symlink(), "not a regular snapshot")
    require(type(expected) is str and SHA.fullmatch(expected), "invalid external digest")
    with path.open("rb") as fp:
        payload = fp.read(followup.LIMIT+1)
    require(len(payload) <= followup.LIMIT and sha256(payload).hexdigest() == expected,
            "changed snapshot")
    return list(supply.load(BytesIO(payload)))


def thin(rows, h):
    """Take the first timely signal. Lock out the next h minutes even if its result is lost."""
    selected = []
    next_start = 0
    for row in rows:
        t = row["end"]
        if row["visible"] < t+M and t >= next_start:
            selected.append(row)
            next_start = t+h*M
    return selected


def exposure(rows):
    by_horizon = {}
    for h in supply.HORIZONS:
        chosen = thin(rows, h)
        timely = sum(row["visible"] < row["end"]+M for row in rows)
        by_horizon[str(h)] = dict(accepted=[row["end"] for row in chosen],
                                 late=len(rows)-timely, withheld=timely-len(chosen),
                                 **followup.stats(chosen, h))
    return by_horizon


def quality(row):
    card = row["card"]
    if not card or card["markets"]["perp"].get("count") is None:
        traffic = "unknown"
    else:
        traffic = "peak" if card["markets"]["perp"]["count"] >= 10000 else "other"
    tape = bool(card) and all(card["markets"][m]["grade"] == "verified"
                              for m in ("spot", "perp"))
    full = row["book"]["full"]
    return traffic, ("both" if tape and full else "tape_only" if tape
                     else "book_only" if full else "neither")


def evidence(rows):
    reasons = Counter()
    states = Counter()
    for r in rows:
        traffic, state = quality(r)
        states[state] += 1
        if traffic == "peak":
            reasons[state] += 1
    return dict(all=dict(states), peak=dict(reasons))


def stricter(records, identities):
    """Reject facts the 5A publisher could not create, even in a re-sealed stream."""
    for line in records:
        if line["kind"] in ("minute", "endpoint"):
            c = line["card"]
            if c and c["generated"] > line["end"]+GRACE+2000:
                deadline = {"grade":"unknown","reason":"deadline","side":None}
                require(all(f==deadline for f in c["markets"].values()) and
                        not line.get("book",{}).get("seconds"), "late card with evidence")
        elif line["kind"] == "decision":
            follow = line.get("followup") or {}
            prices = follow.get("prices",[])
            label = follow.get("label")
            if label is not None:
                ids = label.get("input_ids")
                require(type(ids) is list and len(ids)==2 and
                        all(type(v) is int and 0<v<2**63 for v in ids) and ids[0]!=ids[1],
                        "invalid label IDs")
            for i, row in enumerate(prices):
                if row is None:
                    continue
                require(type(row) is list and len(row)==9 and type(row[0]) is int
                        and 0<row[0]<2**63 and all(type(row[j]) is int for j in (1,7,8)),
                        "invalid price ID or clock")
                key = row[0]
                require(identities.setdefault(key,row)==row, "conflicting price IDs")
                if label is not None:
                    require(i<2 and key==ids[i],"price and label IDs disagree")


def join(sources, start, stop, asof):
    """Validate each stream in full. Extension cards may confirm but never introduce events."""
    require(1 <= len(sources) <= MAX_FILES, "invalid part count")
    require(all(type(t) is int for t in (start,stop,asof)) and
            0 < start < stop <= asof-GRACE and start%M == stop%M == 0 and
            stop-start <= MAX_DAYS*1440*M, "invalid expected window")
    current = start
    identities = {}
    parts, cards, minute_rows, later, points, scores = [], {}, [], [], [], {}
    for path, pin in sources:
        records = authenticated(path, pin)
        require(bool(records), "empty snapshot")
        batch = supply.inventory(records)
        stricter(records,identities)
        require(batch["start"] == current and batch["stop"] <= stop and
                batch["asof"] == asof, "noncontiguous or different observation time")
        current = batch["stop"]
        for line in records:
            if line["kind"] in ("minute", "endpoint"):
                t, c = line["end"], line["card"]
                if t in cards:
                    require(supply.encode(c) == supply.encode(cards[t]), "endpoint mismatch")
                cards[t] = c
        minute_rows.extend(batch["minutes"])
        later.extend(batch["later"])
        points.extend(batch["decisions"])
        scores.update((q["end"],q) for q in batch["decision_followup"])
        info = supply.coverage(batch)
        parts.append(dict(source_sha256=pin,start=batch["start"],stop=current,
                          minutes=info["minutes"],cards=info["cards"],points=info["points"],
                          both_on_time=info["both_on_time"],both_decidable=info["both_decidable"],
                          physical=info["physical"],bands=info["bands"],
                          decision_results=info["decision_results"],results=info["results"],
                          first_states=info["first_states"],last_states=info["last_states"],
                          availability=evidence(batch["minutes"])))
    require(current == stop and [r["end"] for r in minute_rows] ==
            list(range(start+M,stop+M,M)) and [r["end"] for r in points] ==
            list(range((start//S+1)*S,stop+1,S)), "missing or reordered grid")
    return parts, cards, minute_rows, later, points, scores


def review(sources, start, stop, asof, *, locked=None):
    """Inputs include externally fixed bounds so dropping a whole part cannot shrink the denominator."""
    with localcontext(Context(prec=90)):
        parts, cards, minutes, later, points, scores = join(sources,start,stop,asof)
        fixed = supply.pairing({x["end"]:x["decision"] for x in points},start,stop)
        pairs = []
        for a,b in fixed["pairs"]:
            states = [scores[t]["state"] for t in (a,b)]
            tag = "pending" if "pending" in states else (
                "scorable" if states == ["scorable"]*2 else "unscored")
            pairs.append(dict(opp=a,same=b,state=tag,reasons=states))
        statuses = Counter()
        hits, labels = [], []
        for r in minutes:
            t, c = r["end"], r["card"]
            tag = c["result"] if c else "unavailable"
            statuses[tag] += 1
            if tag not in ("buy","sell"):
                continue
            f = c["markets"]["perp"]
            require(type(f["side"]) is int and f["side"] == (1 if tag == "buy" else -1),
                    "invalid direction")
            traffic, available = quality(r)
            one = dict(end=t,result=tag,visible=c["visible"],event_sha256=c["sha256"],
                       grade=f["grade"],reason=f["reason"],net=f["net"],count=f["count"],
                       traffic=traffic,evidence=available)
            hits.append(one)
        # Lock identity and chronological selection before looking at any minute outcome.
        members = dict(start=start,stop=stop,events=[dict(x) for x in hits],pairing=fixed,
                       chronological={str(h):[x["end"] for x in thin(hits,h)] for h in supply.HORIZONS})
        if locked is not None:
            require(supply.encode(locked)==supply.encode(members), "membership changed")
        visible_cards = {t:c for t,c in cards.items() if c is not None}
        for x in hits:
            xs = {str(h):followup.outcome(visible_cards,x["end"],h,asof) for h in supply.HORIZONS}
            x["outcomes"] = xs
            labels.extend(xs.values())
        clusters = groups([dict(end=x["end"],result=x["result"]) for x in reversed(hits)])
        ends = {r["end"] for r in clusters}
        full = dict(start=start,stop=stop,asof=asof,minutes=minutes,later=later,
                    decisions=points,minute_followup=labels,clusters=clusters,
                    decision_followup=list(scores.values()),pairing=fixed,pair_followup=pairs)
        totals = supply.coverage(full)
        observations = dict(version=VERSION,symbol="BTCUSDT",market="perp",start=start,stop=stop,
                            asof=asof,minutes=len(minutes),statuses=dict(statuses),
                            eligible=statuses["normal"]+len(hits),events=hits,groups=clusters,
                            utc_days=followup.daily(start,stop,hits,ends),raw=followup.summary(hits),
                            folded_latest=followup.summary([x for x in hits if x["end"] in ends]),
                            chronological=exposure(hits))
        require(all(totals["minute_hits"]["raw"][str(h)]["scorable"] ==
                    observations["raw"]["all"][str(h)]["scorable"] for h in supply.HORIZONS),
                "inconsistent denominators")
        quality_report = dict(version=VERSION,parts=parts,combined=totals,
                              availability=evidence(minutes),event_availability=evidence(
                                  [r for r in minutes if r["card"] and r["card"]["result"] in ("buy","sell")]),
                              first_and_later=trade_checks(minutes,later),pair_results=pairs)
        return observations, quality_report, members


def trade_checks(rows, later):
    out = {}
    for m in ("spot","perp"):
        counts = Counter()
        changes = []
        for r,y in zip(rows,later,strict=True):
            t, c = r["end"],r["card"]
            require(t == y["end"], "unaligned later check")
            f = c["markets"][m] if c else {}
            p = (y["checks"].get(m) or {}).get("proof",{})
            state = p.get("state","unavailable")
            if state not in ("matched","jump_equal","different"):
                counts["unresolved"] += 1
            else:
                counts["compared"] += 1
                counts["checked_trades"] += p["count"]
                counts["bar_trades"] += p["expected"]
                counts["short"] += max(p["expected"]-p["count"],0)
                counts["extra"] += max(p["count"]-p["expected"],0)
                counts[state] += 1
                counts["aggregate_equal"] += int(all(Decimal(v)==0 for v in p["differences"]))
            if state not in ("matched","jump_equal") or f.get("reason") not in ("matched","jump_equal"):
                changes.append(dict(end=t,initial=f.get("reason","unavailable"),latest=state,
                                    initial_stored=(f.get("check") or {}).get("count"),
                                    initial_official=(f.get("check") or {}).get("expected"),
                                    initial_differences=(f.get("check") or {}).get("differences"),
                                    latest_stored=p.get("count"),latest_official=p.get("expected"),
                                    latest_differences=p.get("differences")))
        require(counts["compared"] + counts["unresolved"] == len(rows),"trade denominator")
        out[m] = dict(totals=dict(counts),exceptions=changes)
    return out


def publish(sources, start, stop, asof, folder, *, locked=None):
    obs, quality_report, members = review(sources,start,stop,asof,locked=locked)
    outputs = {"events.json":supply.encode(obs), "quality.json":supply.encode(quality_report),
               "members.json":supply.encode(members), "review.html":page(obs).encode()}
    root=Path(folder)
    root.mkdir(mode=0o700,exist_ok=False)
    checks = {}
    for filename,data in outputs.items():
        with (root/filename).open("xb") as dst:
            dst.write(data)
        checks[filename] = sha256(data).hexdigest()
    index = dict(version=VERSION,start=start,stop=stop,asof=asof,
                 pins=[pin for _,pin in sources],files=checks)
    with (root/"manifest.json").open("xb") as dst:
        dst.write(supply.encode(index))
    return index
