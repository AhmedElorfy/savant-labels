"""Savant bulk labeling (owner request 2026-12-08). Savant labels and copies text; it decides nothing.
Source: our NHANES archive (data/collect/collector_3), newest papers first, skipping papers already labelled
in savant-trial/labels/, plus the 150 papers Claude labelled blind (re-check of the new prompt).
Sends only title + abstract (public PubMed text). Output: compact gzipped JSONL parts (no reasoning text).

Stops on its own: at FREE_UNTIL (UTC), on any payment / credit / billing error, or after MAX_MINUTES.
MODE=dry writes one sample request and sends nothing (no key)."""
import glob, gzip, json, os, re, sys, threading, time, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import savant_label as L  # same label definitions as the validated job

QUEUE = [x.split()[0] for x in open(os.path.join(ROOT, "data", "queue.txt")) if x.strip() and not x.startswith("#")]
CORPUS = os.environ.get("CORPUS", "auto")
OUT = None  # set in main() once the corpus is known
API, MODEL = L.API, L.MODEL
FREE_UNTIL = datetime.fromisoformat(os.environ.get("FREE_UNTIL", "2026-12-12T23:00:00+00:00"))
MAX_MIN = float(os.environ.get("MAX_MINUTES", "300"))
THREADS = int(os.environ.get("THREADS", "16"))
PART = 500
PAY = re.compile(r"payment|billing|credit|insufficient|quota|balance|exceeded your|plan", re.I)

EXTRA = """
ALSO copy text from the abstract, WORD FOR WORD (exact characters, never paraphrase, never invent):
exposure_text, outcome_text, population_text: the shortest exact phrase from the abstract naming the main exposure, the main outcome, and the study population; "" if absent.
gap_sentences: exact sentences that state a knowledge gap (e.g. "remains unclear", "has not been examined"); empty list if none.
limitation_sentences: exact sentences that state a limitation of this study; empty list if none.
future_sentences: exact sentences that call for future research; empty list if none."""

SCHEMA = json.loads(json.dumps(L.SCHEMA))
s = SCHEMA["json_schema"]["schema"]
for k in ("exposure_text", "outcome_text", "population_text"):
    s["properties"][k] = {"type": "string"}; s["required"].append(k)
for k in ("gap_sentences", "limitation_sentences", "future_sentences"):
    s["properties"][k] = {"type": "array", "items": {"type": "string"}}; s["required"].append(k)
SCHEMA["json_schema"]["name"] = "paper_labels_v2"


SURVEY_SYSTEM = L.SYSTEM.replace(
    'us_nhanes_primary: "yes" if individual-level US NHANES data is a main data source',
    'us_nhanes_primary: (for this corpus read it as US_PUBLIC_DATA_PRIMARY) "yes" if data from a US national public '
    'dataset (NHIS = US National Health Interview Survey, BRFSS, MEPS, NHANES, CDC WONDER, NAMCS/NHAMCS, NSDUH, NHATS, '
    'HRS, SEER, USRDS, All of Us, MCBS, NVSS) is a main data source').replace(
    "if the survey is another country's (e.g. Korea's KNHANES)",
    "if the survey is another country's (e.g. Korea's KNHANES or Korea's National Health Insurance Service)").replace(
    "every data source other than US NHANES", "every data source other than the US national datasets listed in surveys_used")
SURVEY_EXTRA = """
surveys_used: list every US national dataset analysed, using only: NHIS, BRFSS, MEPS, NHANES, CDC_WONDER, NAMCS_NHAMCS, NSDUH, NHATS, HRS, SEER, USRDS, All_of_Us, MCBS, NVSS, other_US_data; empty list if none."""


MEASURE_SYSTEM = """You read the title and abstract of a published paper that uses US NHANES data. Do not judge quality.
List every NHANES MEASUREMENT the paper analyses as an exposure, outcome, mediator or effect modifier: laboratory
analytes (e.g. "serum ferritin", "urinary cadmium"), examination measures (e.g. "liver stiffness measured by
transient elastography", "grip strength"), questionnaire items or scales (e.g. "PHQ-9", "self-reported hearing"),
dietary or activity measures, and linked records (e.g. "linked mortality"). Do NOT list plain covariates such as age,
sex, race, income, education, BMI used only for adjustment, or survey weights.
Copy each measurement WORD FOR WORD as the shortest exact phrase from the title or abstract (never paraphrase, never
invent). Put composite indices or ratios built from several measures (e.g. TyG, SII) in indices_text, also word for word.
nhanes_cycles_text: the exact phrase stating the survey years, or "" if absent.
Reply with JSON only."""
MEASURE_SCHEMA = {"type": "json_schema", "json_schema": {"name": "nhanes_measures_v1", "strict": True, "schema": {
    "type": "object", "additionalProperties": False,
    "required": ["measures_text", "indices_text", "nhanes_cycles_text"],
    "properties": {"measures_text": {"type": "array", "items": {"type": "string"}},
                   "indices_text": {"type": "array", "items": {"type": "string"}},
                   "nhanes_cycles_text": {"type": "string"}}}}}


def system_for(corpus):
    if corpus == "nhanes_measures":
        return MEASURE_SYSTEM
    return (L.SYSTEM + EXTRA) if corpus == "nhanes" else (SURVEY_SYSTEM + EXTRA + SURVEY_EXTRA)


def schema_for(corpus):
    if corpus == "nhanes_measures":
        return MEASURE_SCHEMA
    if corpus == "nhanes":
        return SCHEMA
    sc = json.loads(json.dumps(SCHEMA)); ss = sc["json_schema"]["schema"]
    ss["properties"]["surveys_used"] = {"type": "array", "items": {"type": "string",
                                        "enum": ["NHIS", "BRFSS", "MEPS", "NHANES", "CDC_WONDER", "NAMCS_NHAMCS",
                                                 "NSDUH", "NHATS", "HRS", "SEER", "USRDS", "All_of_Us", "MCBS", "NVSS", "other_US_data"]}}
    ss["required"].append("surveys_used"); sc["json_schema"]["name"] = "paper_labels_surveys_v1"
    return sc


def build(p):
    return {"model": MODEL,
            "messages": [{"role": "system", "content": system_for(CORPUS)},
                         {"role": "user", "content": "Title: " + p["title"] + "\nAbstract: " + (p["abstract"] or "(no abstract)")}],
            "response_format": schema_for(CORPUS)}


def norm_ws(x):
    return re.sub(r"\s+", " ", x or "").strip().lower()


def verify(ans, abstract):
    """Automatic word-for-word check: every copied phrase/sentence must appear in title+abstract."""
    a = norm_ws(abstract)
    bad = 0
    for k in ("exposure_text", "outcome_text", "population_text"):
        v = ans.get(k) or ""
        if v and norm_ws(v) not in a:
            ans[k + "_not_verbatim"] = v; ans[k] = ""; bad += 1
    for k in ("measures_text", "indices_text"):
        if k in ans:
            keep = [v for v in ans[k] or [] if norm_ws(v) and norm_ws(v) in a]
            bad += len(ans[k] or []) - len(keep); ans[k] = keep
    v = ans.get("nhanes_cycles_text")
    if v and norm_ws(v) not in a:
        ans["nhanes_cycles_text"] = ""; bad += 1
    for k in ("gap_sentences", "limitation_sentences", "future_sentences"):
        keep = []
        for v in ans.get(k) or []:
            if norm_ws(v).rstrip(".") in a: keep.append(v)
            else: bad += 1
        ans[k] = keep
    ans["_rejected_copies"] = bad
    return ans


def corpus():
    skip = set()
    for f in (glob.glob(os.path.join(ROOT, "data", "skip_*.txt")) if CORPUS == "nhanes" else []):  # skip lists are NHANES-labelling only
        skip |= set(open(f).read().split())
    recheck = set(open(os.path.join(ROOT, "data", "recheck_pmids.txt")).read().split()) if CORPUS == "nhanes" else set()
    out = []
    for l in gzip.open(os.path.join(ROOT, "data", CORPUS + "_corpus.jsonl.gz"), "rt", encoding="utf-8"):
        r = json.loads(l)
        if r.get("abstract") and (r["pmid"] not in skip or r["pmid"] in recheck):
            r["sjr_quartile"] = r.get("sjr_quartile")
            out.append(r)
    if CORPUS == "nhanes" and os.environ.get("ORDER") == "oldest":
        out.reverse()  # the private-repo run went newest-first; going oldest-first avoids overlap
    out.sort(key=lambda r: r["pmid"] not in recheck)  # stable: re-check papers first
    return out


def done_pmids():
    d = set()
    for f in glob.glob(os.path.join(OUT or "/nonexistent", "part-*.jsonl.gz")):
        for l in gzip.open(f, "rt"):
            r = json.loads(l)
            if r.get("labels"):  # a saved answer with no parsable labels is retried, not counted as done
                d.add(r["pmid"])
    return d


def telegram(text):
    """Owner request 2026-12-08: progress alert every 500 papers. Own sender; never prints the token."""
    tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(), os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not tok or not chat:
        print("[telegram dry-run]", text); return
    try:
        import urllib.parse
        data = urllib.parse.urlencode({"chat_id": chat, "text": text[:3900]}).encode()
        urllib.request.urlopen(urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data), timeout=20)
    except Exception as e:
        print("[telegram] send failed:", type(e).__name__)


CLIN = {"eligibility", "care_gap", "prevalence", "trend", "burden", "reference_values", "diagnostic"}


def batch_note(recs, total_done, total):
    ls = [r["labels"] for r in recs if r.get("labels")]
    us = [x for x in ls if x.get("us_nhanes_primary") == "yes"]
    n = max(1, len(us))
    pct = lambda f: round(100 * sum(1 for x in us if f(x)) / n)
    return ("Savant (تصنيف فقط)\n" + CORPUS + "\n"
            f"تم: {total_done} من {total}\n"
            f"آخر {len(recs)} ورقة، منها {len(us)} تحليل للمسح الأمريكي:\n"
            f"- مؤشر مع مرض: {pct(lambda x: x.get('formulaic_index') == 'yes')}%\n"
            f"- سؤال سريري مباشر: {pct(lambda x: x.get('question_type') in CLIN)}%\n"
            f"- مصدر بيانات ثان: {pct(lambda x: bool(x.get('other_data_sources')))}%\n"
            f"- تستعمل بيانات 2021-2023: {pct(lambda x: (int(x.get('last_cycle_year') or 0) if str(x.get('last_cycle_year') or '').isdigit() else 0) >= 2021)}%\n"
            f"- جمل فجوات معرفية منسوخة حرفيا: {sum(len(x.get('gap_sentences') or []) for x in ls)}")


class Stop(Exception):
    pass


def pick():
    """First corpus in data/queue.txt whose file exists and that still has unlabelled papers."""
    global CORPUS, OUT
    names = QUEUE if CORPUS == "auto" else [CORPUS] + QUEUE  # a finished named corpus falls through to the queue
    for c in names:
        if not os.path.exists(os.path.join(ROOT, "data", c + "_corpus.jsonl.gz")):
            print("corpus file not ready:", c); continue
        CORPUS, OUT = c, os.path.join(ROOT, "results", c)
        ps = corpus()
        d = done_pmids()
        if any(p["pmid"] not in d for p in ps):
            return ps
        print("corpus done:", c)
    return None


def last_run(**kw):
    json.dump(kw, open(os.path.join(ROOT, "results", "last_run.json"), "w"))


def main():
    os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
    ps = pick()
    if ps is None:
        print("nothing left to label"); last_run(corpus="", stop_reason="all corpora done", more_work=False); return
    os.makedirs(OUT, exist_ok=True)
    if os.environ.get("MODE") == "ping":
        key = os.environ.get("SUBQ_API_KEY", "").strip()
        print("key present:", bool(key))
        req = urllib.request.Request(API, data=json.dumps(build(ps[0])).encode(), method="POST",
                                     headers={"Authorization": "Bearer " + key, "Content-Type": "application/json"})
        try:
            r = json.loads(urllib.request.urlopen(req, timeout=600).read())
            print("SubQ answered OK; labels parsed:", L_parse(r) is not None, "; usage:", r.get("usage", {}).get("total_tokens"))
        except urllib.error.HTTPError as e:
            print("SubQ HTTP", e.code, e.read().decode("utf-8", "replace")[:200]); sys.exit(1)
        telegram("Savant: اختبار المستودع العام نجح")
        return
    if os.environ.get("MODE", "dry") == "dry":
        if os.environ.get("SUBQ_API_KEY"): raise SystemExit("dry run must not have the key")
        open(os.path.join(OUT, "sample-request.md"), "w", encoding="utf-8").write(
            "# Bulk labeling: exact request for one paper (dry run, nothing sent)\n\n```json\n" +
            json.dumps(build(ps[0]), ensure_ascii=False, indent=1) + "\n```\n")
        print("corpus", len(ps)); return
    stopf = os.path.join(ROOT, "results", "STOP")
    if os.path.exists(stopf):
        print("STOP file present:", open(stopf).read()); return
    nb = os.environ.get("NOT_BEFORE")
    if nb and datetime.now(timezone.utc) < datetime.fromisoformat(nb):
        print("not before", nb); return
    if datetime.now(timezone.utc) >= FREE_UNTIL:
        print("free period over"); return
    key = os.environ["SUBQ_API_KEY"].strip()
    done = done_pmids()
    todo = [p for p in ps if p["pmid"] not in done]
    print("corpus", len(ps), "already done", len(done), "to do", len(todo), flush=True)
    t_start, lock = time.time(), threading.Lock()
    buf, state = [], {"stop": "", "n": 0, "tin": 0, "tout": 0, "err": 0, "codes": {}}
    part_no = [len(glob.glob(os.path.join(OUT, "part-*.jsonl.gz")))]
    base_done = len(done)

    def flush():
        if not buf: return
        part_no[0] += 1
        with gzip.open(os.path.join(OUT, "part-%04d.jsonl.gz" % part_no[0]), "wt", encoding="utf-8") as f:
            for x in buf: f.write(json.dumps(x, ensure_ascii=False) + "\n")
        buf.clear()

    def check_stop():
        if datetime.now(timezone.utc) >= FREE_UNTIL: state["stop"] = state["stop"] or "free period end (FREE_UNTIL)"
        if (time.time() - t_start) / 60 >= MAX_MIN: state["stop"] = state["stop"] or "time budget for this run"
        if state["stop"]: raise Stop()

    def one(p):
        if state["stop"]: return
        try: check_stop()
        except Stop: return
        body = build(p)
        for t in range(6):
            req = urllib.request.Request(API, data=json.dumps(body).encode(), method="POST",
                                         headers={"Authorization": "Bearer " + key, "Content-Type": "application/json"})
            try:
                r = json.loads(urllib.request.urlopen(req, timeout=600).read()); break
            except urllib.error.HTTPError as e:
                msg = e.read().decode("utf-8", "replace")[:300]
                if e.code == 402 or (e.code in (401, 403, 429) and PAY.search(msg) and "rate" not in msg.lower()):
                    state["stop"] = f"possible charge/credit limit: HTTP {e.code} {msg[:120]}"; return
                if e.code in (429, 500, 502, 503, 504): time.sleep(15 * (t + 1)); continue
                with lock:
                    state["err"] += 1; state["codes"][str(e.code)] = state["codes"].get(str(e.code), 0) + 1
                return
            except Exception:
                time.sleep(15 * (t + 1))
        else:
            with lock: state["err"] += 1; state["codes"]["retries_used_up"] = state["codes"].get("retries_used_up", 0) + 1
            return
        u = r.get("usage") or {}
        a = L_parse(r)
        if not a:  # unparsable answer: leave it for the next run instead of saving an empty label
            with lock: state["err"] += 1; state["codes"]["unparsable"] = state["codes"].get("unparsable", 0) + 1
            return
        rec = {"pmid": p["pmid"], "sjr_quartile": p["sjr_quartile"], "entry_date": p["entry_date"],
               "journal": p["journal"], "usage": {"in": u.get("prompt_tokens", 0), "out": u.get("completion_tokens", 0)},
               "labels": verify(a, p["title"] + " " + p["abstract"])}
        with lock:
            buf.append(rec); state["n"] += 1; state["tin"] += rec["usage"]["in"]; state["tout"] += rec["usage"]["out"]
            if len(buf) >= PART:
                telegram(batch_note(buf, base_done + state["n"], len(ps)))
                flush()
            if state["n"] % 500 == 0:
                print(state["n"], "done", round((time.time() - t_start) / 60), "min", flush=True)

    with ThreadPoolExecutor(THREADS) as ex:
        list(ex.map(one, todo))
    flush()
    prog = {"time_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "corpus": len(ps),
            "done_total": len(done_pmids()), "this_run": state["n"], "errors": state["err"], "error_codes": state["codes"],
            "stop_reason": state["stop"] or ("finished" if len(done_pmids()) >= len(ps) else "queue empty"),
            "tokens_in": state["tin"], "tokens_out": state["tout"]}
    with open(os.path.join(OUT, "progress.jsonl"), "a", encoding="utf-8") as f:
        f.write(json.dumps(prog) + "\n")
    print(prog)
    more = (state["stop"] == "time budget for this run") or (prog["stop_reason"] in ("finished", "queue empty") and CORPUS != QUEUE[-1]) \
        or (state["n"] > 0 and prog["done_total"] < prog["corpus"] and not state["stop"])
    last_run(corpus=CORPUS, stop_reason=prog["stop_reason"], more_work=bool(more))
    if state["stop"].startswith("possible charge"):
        open(stopf, "w").write(state["stop"] + "\n")
    nxt = ("التشغيل التالي يبدأ وحده." if more else "لا يوجد عمل آخر في الطابور: توقف النموذج.")
    telegram(f"Savant: انتهى تشغيل واحد (مجموعة {CORPUS}).\n"
             f"في هذه المجموعة: {prog['done_total']} من {prog['corpus']}.\n"
             f"السبب: {prog['stop_reason']}\n{nxt}")


def L_parse(r):
    try:
        t = r["choices"][0]["message"]["content"] or ""
        return json.loads(t[t.find("{"): t.rfind("}") + 1])
    except Exception:
        return None


if __name__ == "__main__":
    main()
