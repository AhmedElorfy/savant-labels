"""Build a corpus of PUBLIC PubMed title+abstracts for other US surveys (owner approval 2026-12-08).
No key needed (3 requests/s limit respected). Full survey names only: the bare acronyms clash with other
things (NHIS = Korea's National Health Insurance Service; MEPS = motor evoked potentials).
Output: data/<name>_corpus.jsonl.gz, newest first, same fields as the NHANES corpus. Skips PMIDs in the NHANES corpus."""
import gzip, json, os, sys, time, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EU = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
NAME = os.environ.get("NAME", "surveys")
QUERY = os.environ.get("QUERY") or (
    '("National Health Interview Survey"[tiab] OR "Behavioral Risk Factor Surveillance System"[tiab] OR '
    '"Behavioral Risk Factor Surveillance Survey"[tiab] OR "Medical Expenditure Panel Survey"[tiab]) '
    'AND hasabstract AND english[la]')
TOOL = "savant-labels-corpus"


def get(url, data=None):
    for t in range(6):
        try:
            time.sleep(0.4)
            return urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=120).read()
        except Exception as e:
            print("retry", t, type(e).__name__, flush=True); time.sleep(10 * (t + 1))
    raise SystemExit("PubMed unreachable")


def main():
    nh = set()
    for l in gzip.open(os.path.join(ROOT, "data", "nhanes_corpus.jsonl.gz"), "rt"):
        nh.add(json.loads(l)["pmid"])
    q = urllib.parse.urlencode({"db": "pubmed", "term": QUERY, "usehistory": "y", "retmax": 0, "retmode": "json", "tool": TOOL})
    r = json.loads(get(EU + "esearch.fcgi?" + q))["esearchresult"]
    n, we, qk = int(r["count"]), r["webenv"], r["querykey"]
    print("PubMed count", n, flush=True)
    out = {}
    for start in range(0, n, 200):
        d = urllib.parse.urlencode({"db": "pubmed", "WebEnv": we, "query_key": qk, "retstart": start, "retmax": 200,
                                    "retmode": "xml", "tool": TOOL}).encode()
        root = ET.fromstring(get(EU + "efetch.fcgi", d))
        for a in root.iter("PubmedArticle"):
            pmid = a.findtext(".//PMID")
            title = "".join(a.find(".//ArticleTitle").itertext()) if a.find(".//ArticleTitle") is not None else ""
            abst = " ".join("".join(x.itertext()) for x in a.findall(".//Abstract/AbstractText"))
            dt = a.find(".//PubMedPubDate[@PubStatus='entrez']") or a.find(".//PubMedPubDate[@PubStatus='pubmed']")
            date = "-".join((dt.findtext(k) or "01").zfill(2) for k in ("Year", "Month", "Day")) if dt is not None else ""
            if pmid and abst and pmid not in nh:
                out[pmid] = {"pmid": pmid, "title": title, "abstract": abst, "journal": a.findtext(".//Journal/Title") or "",
                             "entry_date": date, "sjr_quartile": None}
        print(start + 200, "of", n, "kept", len(out), flush=True)
    rows = sorted(out.values(), key=lambda x: x["entry_date"], reverse=True)
    with gzip.open(os.path.join(ROOT, "data", NAME + "_corpus.jsonl.gz"), "wt", encoding="utf-8") as f:
        for x in rows: f.write(json.dumps(x, ensure_ascii=False) + "\n")
    print("saved", len(rows), "skipped as already in NHANES corpus:", sum(1 for p in nh if p in out))


if __name__ == "__main__":
    main()
