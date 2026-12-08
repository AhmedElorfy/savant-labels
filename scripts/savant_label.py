"""Savant labeling job (owner approval 2026-12-07). Savant only labels; it decides nothing.
MODE=dry  : build all requests, save the exact request for one paper to sample-request.md. Sends nothing; no key.
MODE=real : send title + abstract of each paper (public PubMed text only) to SubQ, save answers in responses/.
Scoring and the summary are done by score_labels.py (no network)."""
import json, os, sys, time, threading, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
RESP = os.path.join(HERE, "responses")
API = "https://api.subq.ai/v1/chat/completions"
MODEL = "subq-savant-1.4"

QTYPES = ["eligibility", "care_gap", "prevalence", "trend", "burden", "reference_values", "diagnostic",
          "prediction", "mortality", "association", "other"]
TOPICS = ["cardiovascular", "diabetes_metabolic_obesity", "kidney", "liver", "mental_health", "neurology_cognition",
          "cancer", "infectious", "respiratory", "musculoskeletal_bone", "reproductive_womens_health", "oral_eye_ear",
          "mortality_general", "other"]
EXPO = ["biomarker_or_index", "diet_nutrient", "environmental_chemical", "lifestyle_behavior", "social_determinant",
        "disease_condition", "medication_treatment", "anthropometry", "other"]
DESIGN = ["cross_sectional", "cohort_mortality_linkage", "repeated_cross_sectional_trend", "other"]
SOURCES = ["UK_Biobank", "Chinese_cohort", "KNHANES", "other_cohort_or_trial", "mendelian_randomization_or_GWAS",
           "GBD", "hospital_or_clinical_data", "other"]

SYSTEM = """You label published medical research papers from their title and abstract only. Do not judge quality. Use exactly these definitions.
us_nhanes_primary: "yes" if individual-level US NHANES data is a main data source (alone or with others); "no" if NHANES is only a comparison or reference, if the survey is another country's (e.g. Korea's KNHANES), or if only Mendelian randomization/GWAS data are analysed. A paper whose main dataset is a hospital or another cohort and that uses NHANES only for external validation is "no".
question_type (one): eligibility = share of people meeting criteria for a drug, test or guideline recommendation; care_gap = awareness, treatment, control, screening or use of recommended care among people who need it; prevalence = how common a condition or exposure is, descriptive, one period; trend = change over several survey cycles is the main aim; burden = number of people or projected events affected (including simulation of prevented cases), or burden under a new definition; reference_values = normal ranges or percentiles of a measurement; diagnostic = accuracy or agreement of a test, measure or definition against a reference; prediction = building or validating a risk model or classifier; mortality = exposure and death using linked mortality follow-up; association = exposure and a non-death outcome; other = anything else, including statistical methods papers and transmission models.
formulaic_index: "yes" if the core of the paper is a computed composite index, ratio or score (for example TyG and its variants, SII, SIRI, AISI, HALP, NHHR, NHR, MHR, BRI, WWI, VAI, eGDR, Life's Essential 8, AIP, DII, CDAI, HEI-type or other diet scores, oxidative balance score, healthy lifestyle score, CALLY, EASIX, PNI, GNRI, or any new composite index or ratio) linked to a disease or outcome; otherwise "no".
topic (one): the clinical area of the MAIN OUTCOME. If the main outcome is death from any cause, use mortality_general; cardiovascular death is cardiovascular. CKM syndrome counts as cardiovascular. Hyperuricemia and insulin resistance count as diabetes_metabolic_obesity. Use other when no listed area fits.
exposure_domain (one): the main exposure. biomarker_or_index = a lab value or a computed index or ratio from labs; diet_nutrient = foods, nutrients or diet scores; environmental_chemical = metals, PFAS, pesticides and other chemicals; lifestyle_behavior = physical activity, sedentary time, sleep, smoking, alcohol, eating timing; social_determinant = income, education, food insecurity and similar; disease_condition = a disease or condition as exposure; medication_treatment = drugs, treatments or guideline/calculator rules; anthropometry = body measurements and indices from them (BMI, waist, WWI, body composition, grip strength); other = anything else (including age, race, reproductive history).
design (one): cross_sectional; cohort_mortality_linkage = NHANES (or other survey) linked to death records; repeated_cross_sectional_trend = trend across several cycles; other = multi-cohort designs mixing different data types, hospital studies, simulations, genomics.
machine_learning: "yes" if machine-learning models are built or compared (random forest, XGBoost, SVM, neural networks, SHAP); LASSO variable selection alone is "no".
other_data_sources: list every data source other than US NHANES that is analysed (empty list if none), using only: UK_Biobank, Chinese_cohort (CHARLS, CHNS, CLHLS), KNHANES, other_cohort_or_trial, mendelian_randomization_or_GWAS, GBD, hospital_or_clinical_data, other.
first_cycle_year and last_cycle_year: first and last calendar year of the survey data used (e.g. NHANES 1999-2018 gives 1999 and 2018; 2017-March 2020 gives last 2020; 2021-2023 gives last 2023); null if not stated.
Reply with JSON only."""

SCHEMA = {"type": "json_schema", "json_schema": {"name": "paper_labels", "strict": True, "schema": {
    "type": "object", "additionalProperties": False,
    "required": ["us_nhanes_primary", "question_type", "formulaic_index", "topic", "exposure_domain", "design",
                 "machine_learning", "other_data_sources", "first_cycle_year", "last_cycle_year"],
    "properties": {
        "us_nhanes_primary": {"type": "string", "enum": ["yes", "no"]},
        "question_type": {"type": "string", "enum": QTYPES},
        "formulaic_index": {"type": "string", "enum": ["yes", "no"]},
        "topic": {"type": "string", "enum": TOPICS},
        "exposure_domain": {"type": "string", "enum": EXPO},
        "design": {"type": "string", "enum": DESIGN},
        "machine_learning": {"type": "string", "enum": ["yes", "no"]},
        "other_data_sources": {"type": "array", "items": {"type": "string", "enum": SOURCES}},
        "first_cycle_year": {"type": ["integer", "null"]},
        "last_cycle_year": {"type": ["integer", "null"]}}}}}


def papers():
    return [json.loads(l) for l in open(os.path.join(HERE, os.environ.get("PAPERS", "papers.jsonl")), encoding="utf-8")]


def build(p):
    return {"model": MODEL,
            "messages": [{"role": "system", "content": SYSTEM},
                         {"role": "user", "content": "Title: " + p["title"] + "\nAbstract: " + (p["abstract"] or "(no abstract)")}],
            "response_format": SCHEMA}


def call(body, key):
    for t in range(6):
        req = urllib.request.Request(API, data=json.dumps(body).encode(), method="POST",
                                     headers={"Authorization": "Bearer " + key, "Content-Type": "application/json"})
        try:
            return json.loads(urllib.request.urlopen(req, timeout=600).read())
        except urllib.error.HTTPError as e:
            msg = e.read().decode("utf-8", "replace")[:300]
            print("HTTP", e.code, msg, flush=True)
            if e.code in (429, 500, 502, 503, 504):
                time.sleep(15 * (t + 1)); continue
            return {"error": {"status": e.code, "body": msg}}
        except Exception as e:
            print("retry", t, type(e).__name__, flush=True); time.sleep(15 * (t + 1))
    return {"error": {"status": "gave up"}}


def main():
    mode = os.environ.get("MODE", "dry")
    ps = papers()
    if mode == "dry":
        if os.environ.get("SUBQ_API_KEY"):
            raise SystemExit("dry run must not have the key")
        sizes = [len(json.dumps(build(p))) for p in ps]
        print("built", len(ps), "requests; chars min/avg/max", min(sizes), sum(sizes) // len(sizes), max(sizes))
        p = next(x for x in ps if x["cid"] == "Q2-017")
        with open(os.path.join(HERE, "sample-request.md"), "w", encoding="utf-8") as f:
            f.write("# Savant labeling job: exact request for one paper (dry run, nothing sent)\n\n")
            f.write(f"Paper: {p['cid']} (PMID {p['pmid']}). Endpoint: `POST {API}`\n\n")
            f.write("Headers: `Authorization: Bearer <SUBQ_API_KEY from GitHub Secret, never written here>`, `Content-Type: application/json`\n\n")
            f.write("```json\n" + json.dumps(build(p), ensure_ascii=False, indent=1) + "\n```\n")
        return
    key = os.environ.get("SUBQ_API_KEY", "").strip()
    if not key:
        raise SystemExit("SUBQ_API_KEY missing")
    os.makedirs(RESP, exist_ok=True)
    todo = [p for p in ps if not os.path.exists(os.path.join(RESP, p["cid"] + ".json"))]
    lock, done = threading.Lock(), [0]

    def one(p):
        t0 = time.time()
        r = call(build(p), key)
        r.pop("id", None); r["_seconds"] = round(time.time() - t0, 1)
        json.dump(r, open(os.path.join(RESP, p["cid"] + ".json"), "w", encoding="utf-8"), ensure_ascii=False)
        with lock:
            done[0] += 1
            if done[0] % 25 == 0:
                print(done[0], "of", len(todo), flush=True)

    with ThreadPoolExecutor(int(os.environ.get("THREADS", "6"))) as ex:
        list(ex.map(one, todo))
    print("finished", done[0])


if __name__ == "__main__":
    main()
