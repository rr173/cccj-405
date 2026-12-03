"""Sparse interval-set arithmetic for slot inventory.

Inventory is expressed with the *existing partitions* (zones) and integer
minute coordinates using half-open intervals ``[start, end)``.  A slot range is
a list of per-zone segments::

    [{"zone_id": "zone-a", "start": 100, "end": 110}, ...]

Every segment list stored or returned by the domain layer is kept in the
canonical form:

* per segment, ``start`` and ``end`` are non-negative integers with ``start < end``;
* segments are ordered by ``(zone_id, start)``;
* segments of the same zone never overlap and never touch (adjacent segments
  ``[a, b)`` + ``[b, c)`` are merged into ``[a, c)``).

All operations scale with the number of interval *boundaries* actually
involved; minutes are never expanded one by one, so a slot that spans e.g.
minute 0..1_000_000 with few changes costs the same as a short one.
"""

from __future__ import annotations

from typing import Any, Iterable


class IntervalError(ValueError):
    """Raised when a segment list cannot be canonicalised."""


def _as_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise IntervalError(f"{field} 必须是整数分钟坐标，收到: {value!r}")
    return value


def validate_segment(seg: Any) -> tuple[str, int, int]:
    if not isinstance(seg, dict):
        raise IntervalError(f"时段必须是对象，收到: {type(seg).__name__}")
    zone_id = seg.get("zone_id")
    if not isinstance(zone_id, str) or not zone_id:
        raise IntervalError("时段缺少有效的 zone_id")
    start = _as_int(seg.get("start"), "start")
    end = _as_int(seg.get("end"), "end")
    if start < 0:
        raise IntervalError(f"start 不能为负: {start}")
    if end <= start:
        raise IntervalError(f"半开区间要求 start < end，收到 [{start}, {end})")
    return zone_id, start, end


def normalize(segments: Iterable[Any] | None) -> list[dict[str, int | str]]:
    """Return the canonical (sorted, disjoint, merged) representation.

    Overlapping input segments are merged; callers that need to reject overlap
    (for example initial allocation) should use :func:`assert_no_overlap`.
    """
    if segments is None:
        return []
    raw = list(segments)
    by_zone: dict[str, list[tuple[int, int]]] = {}
    for seg in raw:
        zone_id, start, end = validate_segment(seg)
        by_zone.setdefault(zone_id, []).append((start, end))

    out: list[dict[str, int | str]] = []
    for zone_id in sorted(by_zone):
        intervals = sorted(by_zone[zone_id])
        merged: list[tuple[int, int]] = []
        for start, end in intervals:
            if merged and start <= merged[-1][1]:  # overlap or adjacency -> merge
                merged[-1] = (merged[-1][0], max(merged[-1][1], end))
            else:
                merged.append((start, end))
        out.extend({"zone_id": zone_id, "start": s, "end": e} for s, e in merged)
    return out


def assert_no_overlap(segments: Iterable[Any] | None) -> list[dict[str, int | str]]:
    """Canonicalise but reject any overlap inside the request itself."""
    raw = list(segments or [])
    normalized = normalize(raw)
    raw_minutes = sum(validate_segment(x)[2] - validate_segment(x)[1] for x in raw)
    if total_minutes(normalized) != raw_minutes:
        raise IntervalError("同一分区内的时段相互重叠")
    return normalized


def is_empty(segments: Iterable[Any] | None) -> bool:
    return not normalize(segments)


def total_minutes(segments: Iterable[Any] | None) -> int:
    return sum(int(s["end"]) - int(s["start"]) for s in normalize(segments))


def _by_zone(segments: list[dict[str, int | str]]) -> dict[str, list[tuple[int, int]]]:
    grouped: dict[str, list[tuple[int, int]]] = {}
    for seg in segments:
        grouped.setdefault(str(seg["zone_id"]), []).append((int(seg["start"]), int(seg["end"])))
    return grouped


def _from_zone_lists(by_zone: dict[str, list[tuple[int, int]]]) -> list[dict[str, int | str]]:
    out: list[dict[str, int | str]] = []
    for zone_id in sorted(by_zone):
        for start, end in by_zone[zone_id]:
            out.append({"zone_id": zone_id, "start": start, "end": end})
    return out


def union(*sets: Iterable[Any]) -> list[dict[str, int | str]]:
    merged: list[Any] = []
    for segments in sets:
        merged.extend(normalize(segments))
    return normalize(merged)


def intersect(a: Iterable[Any], b: Iterable[Any]) -> list[dict[str, int | str]]:
    """Intersection of two canonicalisable segment sets (boundary driven)."""
    ga = _by_zone(normalize(a))
    gb = _by_zone(normalize(b))
    out: dict[str, list[tuple[int, int]]] = {}
    for zone_id in ga.keys() & gb.keys():
        left, right = ga[zone_id], gb[zone_id]
        i = j = 0
        parts: list[tuple[int, int]] = []
        while i < len(left) and j < len(right):
            lo = max(left[i][0], right[j][0])
            hi = min(left[i][1], right[j][1])
            if lo < hi:
                parts.append((lo, hi))
            if left[i][1] < right[j][1]:
                i += 1
            else:
                j += 1
        out[zone_id] = parts
    return _from_zone_lists(out)


def subtract(a: Iterable[Any], b: Iterable[Any]) -> list[dict[str, int | str]]:
    """Return canonical ``a - b`` (per-zone half-open difference)."""
    ga = _by_zone(normalize(a))
    gb = _by_zone(normalize(b))
    out: dict[str, list[tuple[int, int]]] = {}
    for zone_id, intervals in ga.items():
        cuts = gb.get(zone_id, [])
        remaining = list(intervals)
        for c_start, c_end in cuts:
            nxt: list[tuple[int, int]] = []
            for start, end in remaining:
                if c_end <= start or c_start >= end:
                    nxt.append((start, end))  # no overlap
                    continue
                if c_start > start:
                    nxt.append((start, c_start))
                if c_end < end:
                    nxt.append((c_end, end))
            remaining = nxt
        out[zone_id] = remaining
    return _from_zone_lists(out)


def contains(container: Iterable[Any], inside: Iterable[Any]) -> bool:
    """True iff every segment of ``inside`` lies within ``container``."""
    return is_empty(subtract(inside, container))


def overlap(a: Iterable[Any], b: Iterable[Any]) -> bool:
    return not is_empty(intersect(a, b))


def filter_zone(segments: Iterable[Any], zone_id: str) -> list[dict[str, int | str]]:
    return [s for s in normalize(segments) if s["zone_id"] == zone_id]


def split_by_zones(segments: Iterable[Any]) -> dict[str, list[dict[str, int | str]]]:
    grouped: dict[str, list[dict[str, int | str]]] = {}
    for seg in normalize(segments):
        grouped.setdefault(str(seg["zone_id"]), []).append(seg)
    return grouped
