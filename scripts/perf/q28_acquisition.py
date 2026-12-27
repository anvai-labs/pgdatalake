"""Offline file 28 replay over previously verified projections and range traces."""
from collections import Counter

from q28_overlap import PAIRS, ROWS

BUDGET = 8 * 1024 * 1024


def acquire(rows, dates, returns, files):
    """Charge the two extra key ranges only where a sale date qualifies.

    The caller certifies the same pins, authorization, predicate, ordered
    file identities, int64 types and row alignment for both projections.
    rows supplies physical counts for dates, returns and each sales file.
    Each file supplies date and full range traces and two lazy loaders,
    for dates and for (customer, item), in the same row order. Loaders
    recheck immutable inputs on each call. No cross-pin reuse. Decline
    incomplete coverage, incompatible traces and over-budget work.
    """
    nd, nr, sizes = rows
    if (not sizes or len(files) != len(sizes)
            or any(type(n) is not int or n < 0 for n in (nd, nr, *sizes))
            or nd + nr + sum(sizes) > ROWS or len(dates) != nd or len(returns) != nr):
        return None

    # Fixed-width logical payload, excluding scope, validity and indexing.
    payload = 8 * len(sizes)
    if payload > BUDGET:
        return None
    domain = set()
    for key, year, month in dates:
        if year == 1999 and month is not None and 4 <= month <= 10:
            if key is None or key in domain or payload + 8 > BUDGET:
                return None
            domain.add(key)
            payload += 8

    counts = Counter()
    for day, customer, item in returns:
        if day in domain and customer is not None and item is not None:
            key = customer, item
            if key not in counts:
                if payload + 24 > BUDGET:
                    return None
                payload += 24
            counts[key] += 1

    def contribution(i):
        prefix, full, load_dates, load_keys = files[i]
        if (len(prefix) != 2 or len(full) != 4 or full[:2] != prefix
                or any(type(p) is not int or type(n) is not int or p < 0 or n <= 0
                       for p, n in full)):
            return None
        days = load_dates()
        if len(days) != sizes[i]:
            return None
        if not any(day in domain for day in days):
            return 0, False
        keys = load_keys()
        if len(keys) != sizes[i]:
            return None
        return sum(counts[key] for day, key in zip(days, keys) if day in domain), True

    contributions = []
    eligible = total = extra = avoided = 0
    largest = -1
    for i, (prefix, full, _, _) in enumerate(files):
        part = contribution(i)
        if part is None:
            return None
        pairs, hit = part
        cost = sum(n for _, n in prefix)
        key_bytes = sum(n for _, n in full[2:])
        if hit:
            eligible += 1
            cost += key_bytes
            extra += key_bytes
        else:
            avoided += key_bytes
        if cost > largest:
            largest, target, refresh_ranges = cost, i, 4 if hit else 2
        total += cost
        contributions.append(pairs)

    pairs = sum(contributions)
    if pairs > PAIRS:
        return None
    # Invalidate the first maximum by body bytes. Recompute from its
    # projections and the retained build, never from a saved pair count.
    contributions[target] = None
    refreshed = contribution(target)
    if refreshed is None or (4 if refreshed[1] else 2) != refresh_ranges:
        return None
    contributions[target] = refreshed[0]
    restored = sum(contributions)
    if restored != pairs:
        return None
    return dict(bounds=[pairs, pairs], payload=payload, eligible=eligible,
                catalog_ranges=2 * (len(files) + eligible), catalog_bytes=total,
                extra_bytes=extra, avoided_bytes=avoided, max_refresh_bytes=largest,
                refresh_ranges=refresh_ranges, refresh_bounds=[restored, restored])
