"""Python 3.10+. Run locally with python kiem_thu_tuan_1.py. No AWS calls."""
from collections import defaultdict
import random
import sqlite3


def generate(n):
    rng = random.Random(870)
    rows = []
    for i in range(1, n + 1):
        day = f"2026-12-{4 + i % 2:02d}"
        category = rng.choice(["books", "electronics", "home"])
        cents, items = rng.randint(100, 25000), rng.randint(1, 5)
        for version, state in enumerate(["CREATED", "PAID", "CANCELLED"][:3 if i % 5 == 0 else 2], 1):
            row = (i, version, day, category, state, cents, items)
            rows.append(row)
            if version == 2 and i % 10 == 0:
                rows.append(row)
    rng.shuffle(rows)
    return rows


def batch(rows):
    db = sqlite3.connect(":memory:")
    db.execute("create table orders(id, ver, day, category, state, cents, items)")
    db.executemany("insert into orders values(?,?,?,?,?,?,?)", rows)
    result = db.execute("""
        WITH ranked AS (
          SELECT *, row_number() OVER (PARTITION BY id ORDER BY ver DESC) AS rn
          FROM orders
        )
        SELECT day, category, SUM(state='PAID'), SUM(state='CANCELLED'),
               SUM(CASE WHEN state='PAID' THEN cents ELSE 0 END),
               SUM(CASE WHEN state='PAID' THEN items ELSE 0 END)
        FROM ranked WHERE rn=1 GROUP BY day, category
    """)
    values = {(day, cat): tuple(metrics) for day, cat, *metrics in result}
    db.close()
    return values


def stream(rows):
    latest = {}
    totals = defaultdict(lambda: [0, 0, 0, 0])
    for oid, ver, day, cat, state, cents, items in rows:
        old_ver, old = latest.get(oid, (0, (0, 0, 0, 0)))
        if ver <= old_ver:
            continue
        paid = int(state == "PAID")
        new = (paid, int(state == "CANCELLED"), cents * paid, items * paid)
        # Day and category are immutable. Persist both changes atomically on AWS.
        values = totals[day, cat]
        for i in range(4):
            values[i] += new[i] - old[i]
        latest[oid] = ver, new
    return {key: tuple(values) for key, values in totals.items()}


def run():
    sample = [(1, 2, "04", "books", "PAID", 1200, 2),
              (1, 3, "04", "books", "CANCELLED", 1200, 2),
              (1, 2, "04", "books", "PAID", 1200, 2)]
    assert batch(sample) == stream(sample) == {("04", "books"): (0, 1, 0, 0)}
    print("orders,records,paid,cancelled,revenue_usd,items,matched_groups")
    for n in (1000, 10000, 50000):
        rows = generate(n)
        a, b = batch(rows), stream(rows)
        assert a == b and len(a) == 6
        paid, cancelled, cents, items = map(sum, zip(*a.values()))
        assert (paid, cancelled) == (n * 4 // 5, n // 5)
        print(f"{n},{len(rows)},{paid},{cancelled},{cents//100}.{cents%100:02d},{items},{len(a)}")


if __name__ == "__main__":
    run()
