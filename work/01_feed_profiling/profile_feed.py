"""Phase 1: profile the raw shopper-event feed. Standard library only; reads files, never changes them.
Usage: python work/01_feed_profiling/profile_feed.py <folder> [<folder> ...]
Prints aggregate counts only (no row-level customer data)."""
import csv
import datetime as dt
import glob
import os
import re
import statistics
import sys
from collections import Counter, defaultdict

HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id", "category",
          "event_type", "quantity", "unit_price", "currency", "device", "city"]
NAME = re.compile(r"events_(\d{6})_(\d{8}T\d{6})\.csv$")
TIME_FORMATS = [
    ("yyyy-mm-dd hh:mm:ss", re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"),
     lambda s: dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S")),
    ("iso with +00:00", re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}$"),
     lambda s: dt.datetime.fromisoformat(s).astimezone(dt.timezone.utc).replace(tzinfo=None)),
    ("epoch milliseconds", re.compile(r"^\d{13}$"),
     lambda s: dt.datetime.fromtimestamp(int(s) / 1000, dt.timezone.utc).replace(tzinfo=None)),
    ("dd/mm/yyyy hh:mm", re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"),
     lambda s: dt.datetime.strptime(s, "%d/%m/%Y %H:%M")),
]
LATE_BUCKETS = [(-1e18, 0, "in the future"), (0, 30, "0-30 s"), (30, 120, "30 s-2 min"),
                (120, 1800, "2-30 min"), (1800, 7200, "30 min-2 h"), (7200, 1e18, "over 2 h")]


def parse_time(s):
    for name, pattern, fn in TIME_FORMATS:
        if pattern.match(s):
            try:
                return name, fn(s)
            except ValueError:
                return f"{name} (impossible value)", None
    return "unrecognised", None


def show(title, counter, top=None):
    print(f"\n{title}")
    for k, v in counter.most_common(top):
        print(f"  {v:>8}  {k!r}")


def main(folders):
    files = sorted(f for d in folders for f in glob.glob(os.path.join(d, "events_*.csv")))
    hidden = [f for d in folders for f in glob.glob(os.path.join(d, ".*"))]
    c = defaultdict(Counter)
    total = header_files = 0
    first_seen = {}                       # event_id -> row content (as text) when first seen
    late_by_format = defaultdict(Counter)
    price_by_product = defaultdict(lambda: defaultdict(list))
    product_cats = defaultdict(set)
    for f in files:
        m = NAME.search(os.path.basename(f))
        file_time = dt.datetime.strptime(m.group(2), "%Y%m%dT%H%M%S") if m else None
        with open(f, newline="", encoding="utf-8") as fh:
            rows = list(csv.reader(fh))
        if rows and rows[0][:1] == ["event_id"]:
            header_files += 1
            c["header"][f"header with {len(rows[0])} columns"] += 1
            rows = rows[1:]
        else:
            c["header"]["no header line"] += 1
        in_file = Counter(tuple(r) for r in rows)
        c["dup_in_file"]["extra identical copies within the same file"] += sum(v - 1 for v in in_file.values())
        for r in rows:
            total += 1
            c["fields"][f"{len(r)} fields"] += 1
            if len(r) < 12:
                continue
            eid, t, sid, cust, pid, cat, etype, qty, price, cur, dev, city = r[:12]
            key = ",".join(r[1:12])
            if eid in first_seen:
                c["ids"]["id seen before: same content" if first_seen[eid] == key
                         else "id seen before: DIFFERENT content"] += 1
            else:
                first_seen[eid] = key
            fmt, ts = parse_time(t)
            c["time_format"][fmt] += 1
            if ts and file_time:
                lag = (file_time - ts).total_seconds()
                bucket = next(n for lo, hi, n in LATE_BUCKETS if lo <= lag < hi)
                c["lateness"][bucket] += 1
                late_by_format[fmt][bucket] += 1
                if fmt == "dd/mm/yyyy hh:mm" and int(t[:2]) > 12:
                    c["day_first"]["dd/mm rows with day > 12 (proves day-first)"] += 1
            c["event_type"][etype] += 1
            c["category"][cat] += 1
            c["currency"][cur] += 1
            c["device"][dev] += 1
            c["city"][city] += 1
            c["quantity"][qty] += 1
            c["product_id"]["blank" if pid == "" else ("9000-9999" if pid.isdigit() and 9000 <= int(pid) < 10000
                                                       else "outside 9000-9999")] += 1
            c["session_id"]["blank" if sid == "" else "present"] += 1
            c["customer_id"]["blank (anonymous)" if cust == "" else "present"] += 1
            try:
                p = float(price)
                c["unit_price"]["numeric"] += 1
                if pid.isdigit():
                    price_by_product[pid][cur].append(p)
            except ValueError:
                c["unit_price"][f"not a number: {price!r}"] += 1
            if pid.isdigit():
                product_cats[pid].add(cat.strip().lower())

    print(f"folders: {', '.join(folders)}")
    print(f"files: {len(files)} | with header: {header_files} | hidden/partial files: {len(hidden)}")
    print(f"data rows: {total}")
    for title in ["header", "fields", "dup_in_file", "ids", "time_format", "day_first", "lateness",
                  "event_type", "category", "currency", "unit_price", "quantity", "product_id",
                  "session_id", "customer_id", "device", "city"]:
        show(title, c[title])
    print("\nlateness by time format")
    for fmt, cnt in late_by_format.items():
        print(f"  {fmt}: {dict(cnt)}")
    ratios = [statistics.median(v["GHp"]) / statistics.median(v["GHS"])
              for v in price_by_product.values() if v.get("GHp") and v.get("GHS")]
    if ratios:
        print(f"\nGHp vs GHS median price for the same product: ratio min {min(ratios):.1f}, max {max(ratios):.1f} "
              f"over {len(ratios)} products")
    multi = sum(1 for s in product_cats.values() if len(s) > 1)
    print(f"products seen with more than one category (after lower-casing/trimming): {multi}")


if __name__ == "__main__":
    main(sys.argv[1:] or ["landing"])