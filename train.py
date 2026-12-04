import argparse
import csv
import json
import pickle

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.metrics import f1_score
from core import WORK, model_features, rule

def load_rows(filename):
    with (WORK/"datasets"/filename).open(encoding="utf-8", newline="") as file:
        return [dict(r, label=int(r["label"]), distinct_hosts_1h=int(r["distinct_hosts_1h"]))
                for r in csv.DictReader(file)]

def figures(labels, predictions):
    return dict(
        f1=float(f1_score(labels, predictions, zero_division=0)),
        false_alarms=sum(not y and bool(p) for y,p in zip(labels,predictions)),
        caught=sum(bool(y) and bool(p) for y,p in zip(labels,predictions)),
        anomalies=sum(labels),
    )

def main(skip_mlflow=False):
    train, val, test = [load_rows(n+".csv") for n in ("train","validation","test")]
    X = [model_features(row) for row in train]
    model = IsolationForest(n_estimators=80, random_state=42, n_jobs=1).fit(X)
    vals = model.score_samples([model_features(r) for r in val])
    labels = [r["label"] for r in val]
    options = np.unique(np.quantile(vals, np.linspace(.01,.45,30)))
    cutoff = float(max(options, key=lambda t: figures(labels, vals<t)["f1"]))
    val_if = figures(labels, vals<cutoff)
    val_rule = figures(labels, [rule(r) for r in val])
    # Compare only windows where telemetry is not deliberately broken.
    valid_test = [r for r in test if r["fixture"]!="parser" and r["serial_ref"]]
    ys = [r["label"] for r in valid_test]
    pred_if = model.score_samples([model_features(r) for r in valid_test]) < cutoff
    selected = "isolation_forest"
    # Research baseline is a deterministic rule; the trained model is what is registered.
    results = dict(model=selected, cutoff=cutoff, validation={"isolation_forest":val_if,"rule":val_rule},
                   holdout={"isolation_forest":figures(ys,pred_if), "rule":figures(ys,[rule(r) for r in valid_test])},
                   holdout_n=len(ys), seed=42)
    out = WORK/"model"
    out.mkdir(parents=True,exist_ok=True)
    with (out/"model.pkl").open("wb") as f:
        pickle.dump({"model":model,"cutoff":cutoff,"reference":[r["device_family"] for r in train]},f)
    (out/"results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    if not skip_mlflow:
        import mlflow
        import mlflow.sklearn
        path=WORK.resolve()
        (path/"mlartifacts").mkdir(exist_ok=True)
        mlflow.set_tracking_uri(f"sqlite:///{path/'tracking.db'}")
        client=mlflow.MlflowClient()
        exp=client.get_experiment_by_name("usb-drift-watch")
        if exp is None:
            exp_id=client.create_experiment("usb-drift-watch",artifact_location=str(path/"mlartifacts"))
        else:
            exp_id=exp.experiment_id
        for name in ("rule","isolation_forest"):
            with mlflow.start_run(experiment_id=exp_id,run_name=name):
                mlflow.log_params({"method":name,"seed":42, "validation_n":len(val)})
                mlflow.log_metrics({f"val_{k}":v for k,v in results["validation"][name].items()})
                mlflow.log_metrics({f"test_{k}":v for k,v in results["holdout"][name].items()})
                mlflow.log_artifact(str(out/"results.json"))
                if name == "isolation_forest":
                    mlflow.log_param("score_cutoff",cutoff)
                    mlflow.sklearn.log_model(model, name="isolation_forest",
                                             registered_model_name="usb-isolation-forest",
                                             input_example=np.asarray(X[:2]))
    print(json.dumps(results,indent=2))

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--skip-mlflow",action="store_true",help="Local smoke test only")
    main(parser.parse_args().skip_mlflow)
