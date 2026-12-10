"""Measure map corpus (owner decision pending 2026-12-10): NHANES papers that entered PubMed from 2023 on.
Excludes papers our labels already mark as NOT using US NHANES as a main source. Newest first. No network."""
import glob, gzip, json, os
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
no = set()
for f in glob.glob(os.path.join(ROOT, "results", "nhanes", "part-*.jsonl.gz")):
    for l in gzip.open(f, "rt"):
        d = json.loads(l)
        if d.get("labels") and d["labels"].get("us_nhanes_primary") == "no":
            no.add(d["pmid"])
rows = []
for l in gzip.open(os.path.join(ROOT, "data", "nhanes_corpus.jsonl.gz"), "rt"):
    r = json.loads(l)
    if r.get("abstract") and (r.get("entry_date") or "") >= "2023" and r["pmid"] not in no:
        rows.append(r)
rows.sort(key=lambda r: r["entry_date"], reverse=True)
with gzip.open(os.path.join(ROOT, "data", "nhanes_measures_corpus.jsonl.gz"), "wt", encoding="utf-8") as f:
    for r in rows: f.write(json.dumps(r, ensure_ascii=False) + "\n")
print("measure-map corpus:", len(rows))
