"""Build a corpus of PUBLIC PubMed title+abstracts for other US surveys (owner approval 2026-12-08).
No key needed (3 requests/s limit respected). Full survey names only: the bare acronyms clash with other
things (NHIS = Korea's National Health Insurance Service; MEPS = motor evoked potentials).
Output: data/<name>_corpus.jsonl.gz, newest first, same fields as the NHANES corpus. Skips PMIDs in the NHANES corpus."""
import gzip, json, os, sys, time, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EU = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
CFG = json.load(open(os.path.join(ROOT, "data", "corpora.json")))
TOOL = "savant-labels-corpus"


def get(url, data=None):
    for t in range(6):
        try:
            time.sleep(0.4)
            return urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=120).read()
        except Exception as e:
            print("retry", t, type(e).__name__, flush=True); time.sleep(10 * (t + 1))
    raise SystemExit("PubMed unreachable")


def seen_pmids(names):
    s = set()
    for c in names:
        f = os.path.join(ROOT, "data", c + "_corpus.jsonl.gz")
        if os.path.exists(f):
            for l in gzip.open(f, "rt"):
                s.add(json.loads(l)["pmid"])
    return s


def main():
    names = ["nhanes"]
    for c in CFG["corpora"]:
        if os.path.exists(os.path.join(ROOT, "data", c["name"] + "_corpus.jsonl.gz")):
            print("already fetched:", c["name"]); names.append(c["name"]); continue
        if c.get("pmids_file"):
            fetch_ids(c["name"], open(os.path.join(ROOT, c["pmids_file"])).read().split(), seen_pmids(names))
        else:
            fetch(c["name"], c["query"] + " " + CFG["filters"], seen_pmids(names))
        names.append(c["name"])


def parse(xml, nh, out):
    root = ET.fromstring(xml)
    for a in root.iter("PubmedArticle"):
        pmid = a.findtext(".//PMID")
        t = a.find(".//ArticleTitle")
        title = "".join(t.itertext()) if t is not None else ""
        abst = " ".join("".join(x.itertext()) for x in a.findall(".//Abstract/AbstractText"))
        dt = a.find(".//PubMedPubDate[@PubStatus='entrez']")
        if dt is None: dt = a.find(".//PubMedPubDate[@PubStatus='pubmed']")
        date = "-".join((dt.findtext(k) or "01").zfill(2) for k in ("Year", "Month", "Day")) if dt is not None else ""
        if pmid and abst and pmid not in nh and pmid not in out:
            out[pmid] = {"pmid": pmid, "title": title, "abstract": abst, "journal": a.findtext(".//Journal/Title") or "",
                         "entry_date": date, "sjr_quartile": None}


def save(NAME, out):
    rows = sorted(out.values(), key=lambda x: x["entry_date"], reverse=True)
    with gzip.open(os.path.join(ROOT, "data", NAME + "_corpus.jsonl.gz"), "wt", encoding="utf-8") as f:
        for x in rows: f.write(json.dumps(x, ensure_ascii=False) + "\n")
    print("saved", NAME, len(rows), flush=True)


def fetch_ids(NAME, ids, nh):
    out = {}
    ids = [i for i in ids if i not in nh]
    for k in range(0, len(ids), 200):
        d = urllib.parse.urlencode({"db": "pubmed", "id": ",".join(ids[k:k + 200]), "retmode": "xml", "tool": TOOL}).encode()
        parse(get(EU + "efetch.fcgi", d), nh, out)
        print(NAME, k + 200, "of", len(ids), "kept", len(out), flush=True)
    save(NAME, out)


def fetch(NAME, QUERY, nh):
    """One search per publication year: PubMed only serves the first 10,000 records of a search."""
    out = {}
    for yr in range(1980, 2027):
        term = "(%s) AND %d[dp]" % (QUERY, yr)
        q = urllib.parse.urlencode({"db": "pubmed", "term": term, "usehistory": "y", "retmax": 0, "retmode": "json", "tool": TOOL})
        r = json.loads(get(EU + "esearch.fcgi?" + q))["esearchresult"]
        n, we, qk = int(r["count"]), r.get("webenv"), r.get("querykey")
        if n > 9999:
            print("WARNING", NAME, yr, "has", n, "records; only the first 9,999 are fetched", flush=True)
        for start in range(0, min(n, 9999), 200):
            d = urllib.parse.urlencode({"db": "pubmed", "WebEnv": we, "query_key": qk, "retstart": start, "retmax": 200,
                                        "retmode": "xml", "tool": TOOL}).encode()
            parse(get(EU + "efetch.fcgi", d), nh, out)
        if n: print(NAME, yr, "found", n, "kept so far", len(out), flush=True)
    save(NAME, out)


if __name__ == "__main__":
    main()
