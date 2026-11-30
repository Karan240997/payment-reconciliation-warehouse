"""Synthetic processor journal. The oracle updates totals from journal deltas,
without executing the warehouse's version selection or reconciliation SQL."""
from dataclasses import dataclass, asdict, replace
from datetime import date, timedelta
import random

START = date(2025, 1, 1)
SIGNS = {"capture": 1, "refund": -1, "fee": -1}
TUPLES = [(processor, currency, day) for day in range(30)
          for processor in ("orbit", "mesa") for currency in ("USD", "EUR")]


@dataclass(frozen=True)
class Event:
    event_id: str
    version: int
    processor: str
    currency: str
    batch: str
    effective_day: str
    ingested_day: str
    kind: str
    cents: int


def batch_id(group):
    processor, currency, day = group
    return f"{processor}-{currency}-{day:02d}"


def fixture(count=100_000, seed=173):
    if count < len(TUPLES):
        raise ValueError("fixture requires at least one event per close")
    rng = random.Random(seed)
    deposits = dict.fromkeys(map(batch_id, TUPLES), 0)
    original = []
    latest = {}
    for i in range(count):
        group = TUPLES[i % len(TUPLES)]
        processor, currency, day = group
        batch = batch_id(group)
        on = (START + timedelta(days=day)).isoformat()
        kind = ("capture", "capture", "capture", "refund", "fee")[rng.randrange(5)]
        cents = rng.randrange(1, 20_001) if kind != "fee" else rng.randrange(1, 101)
        event = Event(f"evt-{i:06d}", 1, processor, currency, batch, on, on, kind, cents)
        original.append(event)
        latest[event.event_id] = event
        deposits[batch] += SIGNS[kind] * cents
    corrections = []
    for event in rng.sample(original[1:], min(1_000, count // 20)):
        new_day = (date.fromisoformat(event.effective_day) + timedelta(days=2)).isoformat()
        corrected = replace(event, version=2, cents=event.cents + 7, ingested_day=new_day)
        corrections.append(corrected)
        latest[event.event_id] = corrected
        deposits[event.batch] += SIGNS[event.kind] * 7
    variances = {batch_id(TUPLES[i]): amount for i, amount in
                 zip((3, 17, 42, 74, 110), (71, -13, 24, -93, 121))}
    statements = [(batch_id(group), group[0], group[1], deposits[batch_id(group)] -
                   variances.get(batch_id(group), 0)) for group in TUPLES]
    duplicates = rng.sample(original, min(2_000, count // 10))
    # v1 stays valid for this ID; two dissimilar v2 payloads must not win.
    base = original[0]
    conflict = [replace(base, version=2, cents=base.cents + delta) for delta in (100, 300)]
    return original, corrections + duplicates + conflict, statements, latest, variances


def payload(event):
    return tuple(asdict(event).values())
