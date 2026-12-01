"""Hand-calculated synthetic truth. Expected states do not call either SQL implementation."""

from dataclasses import replace

from .fixture import Event, payload

BASE = "original"
MOVED = "cross_date_move_and_redelivery"
CONFLICT = "conflict_and_orphan"
OFFSET = "offsetting_corrections"

A = ("jan", "Orbit", "USD")
B = ("feb", "Nova", "USD")
C = ("mar", "Lumen", "USD")
S = ("sibling", "Orbit", "EUR")
O = ("orphan", "Kite", "EUR")


def item(id, key, day, kind, cents):
    b, p, c = key
    return Event(id, 1, p, c, b, day, day, kind, cents)


def fixture():
    moving = item("moving", A, "2026-01-15", "capture", 10000)
    a = item("a", A, "2026-01-15", "capture", 2500)
    b = item("b", B, "2026-02-20", "capture", 1500)
    c = item("euro-capture", S, "2026-02-20", "capture", 425)
    f = item("euro-fee", S, "2026-02-20", "fee", 100)
    v2 = replace(
        moving, version=2, batch=B[0], processor=B[1], effective_day="2026-02-20", ingested_day="2026-02-22"
    )
    disputed = replace(v2, batch=C[0], processor=C[1], effective_day="2026-03-03", ingested_day="2026-03-03")
    orphan = item("unmatched", O, "2026-03-03", "refund", 45)
    c2 = replace(c, version=2, cents=450, ingested_day="2026-02-22")
    f2 = replace(f, version=2, cents=125, ingested_day="2026-02-22")
    stages = [
        (BASE, [moving, a, b, c, f]),
        (MOVED, [v2, v2]),
        (CONFLICT, [disputed, orphan, replace(orphan, cents=46)]),
        (OFFSET, [c2, f2]),
    ]
    statements = [(*A, 2500), (*B, 11500), (*C, 0), (*S, 325)]
    sibling = (*S, 2, 325, 325, 0, 0, "balanced")
    final_sibling = (*S, 2, 325, 325, 0, 2, "balanced")
    clean_c = (*C, 0, 0, 0, 0, 0, "balanced")
    original_closes = [
        (*A, 2, 12500, 2500, 10000, 0, "variance"),
        (*B, 1, 1500, 11500, -10000, 0, "variance"),
        clean_c,
        sibling,
    ]
    moved_closes = [
        (*A, 1, 2500, 2500, 0, 0, "balanced"),
        (*B, 2, 11500, 11500, 0, 2, "balanced"),
        clean_c,
        sibling,
    ]
    conflicted_core = [
        (*A, 2, 12500, 2500, 10000, 0, "quarantine"),
        (*B, 1, 1500, 11500, -10000, 0, "quarantine"),
        (*C, 0, 0, 0, 0, 0, "quarantine"),
        (*O, 0, 0, None, None, 0, "quarantine"),
    ]
    conflicts = [("moving", 2, 2), ("unmatched", 1, 2)]

    def expected(winners, contested, closes):
        return {"canonical": [payload(x) for x in winners], "contested": contested, "closes": closes}

    truth = {
        BASE: expected([moving, a, b, c, f], [], original_closes),
        MOVED: expected([v2, a, b, c, f], [], moved_closes),
        CONFLICT: expected([moving, a, b, c, f], conflicts, [*conflicted_core, sibling]),
        OFFSET: expected([moving, a, b, c2, f2], conflicts, [*conflicted_core, final_sibling]),
    }
    return stages, statements, truth
