"""Offline smoke test: real model, API/SQLite, independent drift oracle."""
import contextlib
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
import generate
import train
import server
from core import SCENARIOS, events, jensen_for_test

@contextlib.contextmanager
def working_dir(path):
    before=Path.cwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(before)

with tempfile.TemporaryDirectory() as tmp, working_dir(tmp):
    generate.main()
    train.main(skip_mlflow=True)
    server.drift_detector=jensen_for_test
    web=TestClient(server.app)
    assert web.get("/health").json()["ready"]
    observed={}
    for i,name in enumerate(SCENARIOS):
        seed=[2001,2101,2201,2301][i]
        for row in events(name,seed):
            row.pop("label")
            row["batch_id"]=name
            import json
            wrapped={"message":{"value":json.dumps(row)}}
            res=web.post("/event",json=wrapped)
            assert res.status_code==200,res.text
        assert web.post("/event",json=row).json()["duplicate"]
        observed[name]=web.get("/windows/"+name).json()
    assert observed["normal"]["anomalies"]<5 and not observed["normal"]["drift"]
    assert observed["anomaly"]["anomalies"]>=10 and not observed["anomaly"]["drift"]
    assert observed["replacement"]["drift"] and observed["replacement"]["replacement_confirmed"]
    assert not observed["replacement"]["quality_alert"]
    assert observed["parser"]["quality_alert"] and observed["parser"]["abstained"]>=35
    assert not observed["parser"]["drift"]
    assert "usb_events_total 320" in web.get("/metrics").text
    for k,v in observed.items():
        print(k,v)
    print("PASS: 320 events through API/SQLite, duplicates ignored, four scenarios separate")
