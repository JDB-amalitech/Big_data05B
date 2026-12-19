"""Phase 1, second pass: settle four open questions from the first profile. Read-only, counts only.
1. Are odd category labels just spellings, or a different category than the product's?
2. Is each product's GHS price constant (could a missing price be looked up)?
3. How far 'in the future' are the epoch-millisecond rows?
4. Repeated IDs: same file vs another file, same vs different content."""
import csv
import datetime as dt
import glob
import os
import re
import sys
from collections import Counter, defaultdict

CANON = {"Phones and Accessories", "Appliances", "Fashion", "Groceries"}
NAME = re.compile(r"events_(\d{6})_(\d{8}T\d{6})\.csv$")


def norm(label):
    return label.strip().lower().replace("&", "and")


def rows_of(folders):
    for f in sorted(x for d in folders for x in glob.glob(os.path.join(d, "events_*.csv"))):
        m = NAME.search(os.path.basename(f))
        ft = dt.datetime.strptime(m.group(2), "%Y%m%dT%H%M%S")
        with open(f, newline="", encoding="utf-8") as fh:
            rows = list(csv.reader(fh))
        if rows and rows[0][:1] == ["event_id"]:
            rows = rows[1:]
        for r in rows:
            if len(r) >= 12:
                yield f, ft, r[:12]


def main(folders):
    data = list(rows_of(folders))
    canon_of = defaultdict(Counter)
    for _, _, r in data:
        if r[5] in CANON:
            canon_of[r[4]][r[5]] += 1
    product_cat = {p: c.most_common(1)[0][0] for p, c in canon_of.items()}

    labels = Counter()
    for _, _, r in data:
        if r[5] not in CANON and r[4] in product_cat:
            same = norm(r[5]) == norm(product_cat[r[4]])
            labels["odd label, SAME category as the product" if same else "odd label, DIFFERENT category"] += 1
    print("1. odd category labels:", dict(labels))
    canon_mixed = sum(1 for c in canon_of.values() if len(c) > 1)
    print(f"   products with more than one CORRECTLY spelled category: {canon_mixed} of {len(canon_of)}")

    prices = defaultdict(set)
    for _, _, r in data:
        if r[9] == "GHS":
            try:
                prices[r[4]].add(float(r[8]))
            except ValueError:
                pass
    print("2. distinct GHS prices per product:", dict(Counter(len(s) for s in prices.values())))

    future = []
    for _, ft, r in data:
        if re.fullmatch(r"\d{13}", r[1]):
            ts = dt.datetime.fromtimestamp(int(r[1]) / 1000, dt.timezone.utc).replace(tzinfo=None)
            if ts > ft:
                future.append((ts - ft).total_seconds())
    if future:
        print(f"3. epoch rows after their file time: {len(future)}, max {max(future):.3f} s")

    seen = defaultdict(list)
    for f, _, r in data:
        seen[r[0]].append((f, ",".join(r[1:])))
    c = Counter()
    for occ in seen.values():
        first_file, first_content = occ[0]
        for f, content in occ[1:]:
            where = "same file" if f == first_file else "another file"
            what = "same content" if content == first_content else "different content"
            c[f"{where}, {what}"] += 1
    print("4. repeated ids:", dict(c))


if __name__ == "__main__":
    main(sys.argv[1:])