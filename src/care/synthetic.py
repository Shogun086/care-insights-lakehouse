"""Creates fake hospital data. No real people, hospitals or medical advice."""
import math
import random
from datetime import datetime, timedelta

START = datetime(2024, 7, 1)
# Each batch covers discharges up to its cutoff. Batch 2 plays the part of "a week later".
CUTOFFS = {1: datetime(2026, 6, 30), 2: datetime(2026, 7, 7)}
REGIONS = ["north", "south", "east", "west"]


def _simulate(n_patients, seed):
    rng = random.Random(seed)
    patients, encounters, labs = [], [], []
    enc_no = lab_no = 0
    for i in range(n_patients):
        pid = f"P{i:05d}"
        frailty = rng.gauss(0, 1)
        patients.append({
            "patient_id": pid, "full_name": f"Test Person {i}", "mrn": f"MRN{100000 + i}",
            "birth_year": rng.randint(1935, 2000), "region": rng.choice(REGIONS),
        })
        admit = START + timedelta(days=rng.uniform(0, 300))
        while admit < CUTOFFS[2]:
            los = max(0.5, rng.gauss(4 + frailty, 1.5))
            discharge = admit + timedelta(days=los)
            enc_no += 1
            encounters.append({
                "encounter_id": f"E{enc_no:06d}", "patient_id": pid,
                "admit_ts": admit, "discharge_ts": discharge,
            })
            # Lab taken near discharge, but the result arrives 0 to 3 days later.
            taken = discharge - timedelta(hours=rng.uniform(1, 12))
            readmit = rng.random() < 1 / (1 + math.exp(1.6 - 1.1 * frailty))
            lab_no += 1
            labs.append(_lab(lab_no, pid, taken, rng.uniform(0, 72),
                             1.0 + 0.25 * frailty + rng.gauss(0, 0.2)))
            if readmit:
                admit = discharge + timedelta(days=rng.uniform(4, 29))
                # Taken AFTER discharge and high because the patient is getting worse.
                # Using it to predict this discharge is data leakage.
                lab_no += 1
                labs.append(_lab(lab_no, pid, admit - timedelta(days=1), 2,
                                 2.4 + rng.gauss(0, 0.3)))
            else:
                admit = discharge + timedelta(days=rng.uniform(60, 400))
    return patients, encounters, labs


def _lab(n, pid, taken, delay_hours, value):
    return {"lab_id": f"L{n:06d}", "patient_id": pid, "taken_ts": taken,
            "available_ts": taken + timedelta(hours=delay_hours),
            "creatinine": round(max(0.3, value), 2)}


def _iso(row):
    return {k: v.strftime("%Y-%m-%d %H:%M:%S") if isinstance(v, datetime) else v
            for k, v in row.items()}


def make_batch(batch, n_patients=2000, seed=7):
    """Return {table: rows} for one delivery, including a few deliberate defects."""
    patients, encounters, labs = _simulate(n_patients, seed)
    low = CUTOFFS.get(batch - 1, datetime.min)
    high = CUTOFFS[batch]
    enc = [_iso(e) for e in encounters if low < e["discharge_ts"] <= high]
    lab = [_iso(x) for x in labs if low < x["available_ts"] <= high]
    bad = max(1, len(enc) // 200)
    for e in list(enc[:bad]):
        enc.append(dict(e))                                             # exact duplicate
    for i, e in enumerate(enc[bad:2 * bad]):
        enc.append({**e, "encounter_id": f"BAD{batch}{i:04d}", "patient_id": None})
    for i, e in enumerate(enc[2 * bad:3 * bad]):
        enc.append({**e, "encounter_id": f"NEG{batch}{i:04d}",
                    "admit_ts": e["discharge_ts"], "discharge_ts": e["admit_ts"]})
    return {"patients": patients, "encounters": enc, "labs": lab}


# ---- Documents for the RAG part -------------------------------------------------------
# Invented programme names, so a model cannot answer from what it already knows.
_PROGRAMMES = ["Cedar", "Willow", "Maple", "Juniper", "Aspen", "Birch", "Rowan", "Hazel"]
_TOPICS = {
    "follow_up": ("Follow-up call",
                  "Patients on the {p} programme receive a follow-up call within {n} hours of discharge. "
                  "The call is made by the programme nurse and recorded in the care log."),
    "visit": ("Clinic visit",
              "The first clinic visit for the {p} programme is booked {n} days after discharge. "
              "Transport can be arranged through the front desk."),
    "escalation": ("Escalation",
                   "Under the {p} programme, {n} missed calls in a row trigger an escalation to the "
                   "duty manager, who decides on a home visit."),
    "retention": ("Record keeping",
                  "Care logs for the {p} programme are kept for {n} months and are then archived."),
}


def _number(programme, topic, revised=False):
    base = {"follow_up": 12, "visit": 5, "escalation": 2, "retention": 18}[topic]
    step = {"follow_up": 6, "visit": 2, "escalation": 1, "retention": 6}[topic]
    return base + step * _PROGRAMMES.index(programme) + (100 if revised else 0)


def make_documents(batch):
    """Batch 2 revises one section, withdraws one, and adds one."""
    docs = []
    for p in _PROGRAMMES:
        for topic, (title, text) in _TOPICS.items():
            key = f"{p.lower()}-{topic}"
            if batch >= 2 and key == "hazel-retention":
                continue
            revised = batch >= 2 and key == "cedar-follow_up"
            docs.append({"section_id": key, "programme": p, "title": f"{p} programme: {title}",
                         "body": text.format(p=p, n=_number(p, topic, revised))})
    if batch >= 2:
        docs.append({"section_id": "cedar-equipment", "programme": "Cedar",
                     "title": "Cedar programme: Equipment",
                     "body": "Patients on the Cedar programme may borrow a monitor for 45 days."})
    return docs


def make_questions(batch):
    """Questions with the right section and fact, plus some the documents cannot answer."""
    ask = {"follow_up": "How soon after discharge is the {p} follow-up call, in hours?",
           "visit": "How many days after discharge is the first {p} clinic visit?",
           "escalation": "How many missed calls in a row trigger an escalation on {p}?",
           "retention": "For how many months are {p} care logs kept?"}
    live = {d["section_id"] for d in make_documents(batch)}
    rows = []
    for p in _PROGRAMMES:
        for topic, q in ask.items():
            key = f"{p.lower()}-{topic}"
            ok = key in live
            revised = batch >= 2 and key == "cedar-follow_up"
            rows.append({"question": q.format(p=p), "gold_section_id": key if ok else None,
                         "expected_fact": str(_number(p, topic, revised)) if ok else None})
    for p in _PROGRAMMES:
        rows.append({"question": f"What does the {p} programme cost per month?",
                     "gold_section_id": None, "expected_fact": None})
    return rows
