import random
from collections import Counter
from math import sqrt, log2
from pathlib import Path

WORK = Path("work")
WINDOW = 80
DRIFT_LIMIT = 0.20
MISSING_LIMIT = 0.25
FAMILIES = ["A", "B", "C"]
# Synthetic, preapproved serial references for the replacement batch.
PLANNED_REPLACEMENT_SERIALS = {f"synthetic-C-{i:02}" for i in range(1, 31)}
SCENARIOS = ("normal", "anomaly", "replacement", "parser")
FEATURES = ["hour_from_shift", "distinct_hosts_1h"]

def events(scenario, seed, n=WINDOW):
    rng = random.Random(seed)
    for i in range(n):
        atypical = scenario == "anomaly" and rng.random() < 0.23
        hour = rng.choice([1, 2, 3, 4, 5, 6, 7, 8])
        hosts = rng.choices([1, 2, 3], [80, 17, 3])[0]
        if atypical:
            hosts = rng.randint(5, 9)
            hour = rng.choice([1, 2, 7, 8, 10])
        family = rng.choices(FAMILIES, [15, 20, 65] if scenario == "replacement" else [69, 29, 2])[0]
        missing = rng.random() < (0.65 if scenario == "parser" else 0.02)
        yield dict(
            seq=i, hour_from_shift=hour, distinct_hosts_1h=hosts,
            device_family=family, serial_ref=None if missing else f"synthetic-{family}-{rng.randint(1, 30):02}",
            label=int(atypical),
        )

def model_features(row):
    return [int(row[k]) for k in FEATURES]

def rule(row):
    return row["distinct_hosts_1h"] >= 6

def jensen_for_test(current, reference):
    """Independent mathematical oracle for offline tests, not the service drift detector."""
    def shares(rows):
        counts = Counter(rows)
        return [counts[k] / len(rows) for k in FAMILIES]
    p, q = shares(current), shares(reference)
    m = [(a+b)/2 for a,b in zip(p,q)]
    kl = lambda a: sum(x*log2(x/y) for x,y in zip(a,m) if x)
    return sqrt((kl(p)+kl(q))/2)

def evidently_distance(current, reference):
    import pandas as pd
    from evidently import Dataset, DataDefinition, Report
    from evidently.metrics import ValueDrift
    def typed(values):
        return Dataset.from_pandas(pd.DataFrame({"device_family": values}),
                                   data_definition=DataDefinition(categorical_columns=["device_family"]))
    snapshot = Report([ValueDrift(column="device_family", method="jensenshannon",
                                  threshold=DRIFT_LIMIT)]).run(typed(current), typed(reference))
    return float(snapshot.dict()["metrics"][0]["value"])

def summarize(rows, reference, drift=evidently_distance):
    missing = sum(row["serial_ref"] is None for row in rows) / len(rows)
    dist = drift([r["device_family"] for r in rows], reference)
    shift = dist >= DRIFT_LIMIT
    return dict(missing=missing, quality_alert=missing>=MISSING_LIMIT, distance=dist, drift=shift,
                replacement_confirmed=shift and sum(r["serial_ref"] in PLANNED_REPLACEMENT_SERIALS for r in rows)/len(rows) >= .40)

if __name__ == "__main__":
    import json
    reference = [r["device_family"] for r in events("normal",42,1000)]
    for name, seed in zip(SCENARIOS, (2001,2101,2201,2301)):
        print(name, json.dumps(summarize(list(events(name,seed)),reference)))
