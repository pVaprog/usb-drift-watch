import json
import pickle
import sqlite3
from contextlib import closing
from functools import lru_cache
from threading import Lock
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field, ValidationError

from core import DRIFT_LIMIT, MISSING_LIMIT, WINDOW, WORK, evidently_distance, model_features, summarize
app = FastAPI(title="USB Drift Watch")
db_lock = Lock()
drift_detector = evidently_distance

class Event(BaseModel):
    batch_id: str = Field(min_length=1,max_length=50,pattern=r"^[a-zA-Z0-9-]+$")
    seq: int = Field(ge=0,lt=WINDOW)
    hour_from_shift: int = Field(ge=0,le=23)
    distinct_hosts_1h: int = Field(ge=1,le=100)
    device_family: Literal["A","B","C"]
    serial_ref: str | None = Field(max_length=65)

def database():
    WORK.mkdir(exist_ok=True)
    db = sqlite3.connect(WORK/"events.db",timeout=15)
    db.execute("""CREATE TABLE IF NOT EXISTS events (
        batch_id TEXT NOT NULL, seq INTEGER NOT NULL, payload TEXT NOT NULL,
        anomaly INTEGER, PRIMARY KEY(batch_id,seq))""")
    db.execute("""CREATE TABLE IF NOT EXISTS windows (
        batch_id TEXT PRIMARY KEY, summary TEXT NOT NULL)""")
    return db

@lru_cache(maxsize=1)
def bundle():
    path=WORK/"model"/"model.pkl"
    if not path.exists():
        raise HTTPException(503,"Model missing: run generate.py and train.py first.")
    # The only accepted model is our local training-stage artifact.
    with path.open("rb") as f:
        return pickle.load(f)

def unwrap(value):
    # Accept a direct event or n8n Kafka output (a JSON string inside an envelope).
    for _ in range(5):
        if isinstance(value,str):
            value=json.loads(value)
        elif isinstance(value,dict):
            if "batch_id" in value:
                return value
            fields = [k for k in ("message","value","body","data") if k in value]
            if not fields:
                break
            value=value[fields[0]]
        else:
            break
    raise ValueError("No event in message")

@app.get("/health")
def health():
    return {"ready":(WORK/"model"/"model.pkl").exists(),"window":WINDOW}

@app.post("/event")
def ingest(payload:dict):
    try:
        e=Event.model_validate(unwrap(payload))
    except (ValueError, ValidationError) as err:
        raise HTTPException(422,"Invalid Kafka event or envelope") from err
    data=e.model_dump()
    m=bundle()
    decision=None
    if e.serial_ref is not None:
        score=m["model"].score_samples([model_features(data)])[0]
        decision=int(score<m["cutoff"])
    window=None
    with db_lock, closing(database()) as db, db:
        cur=db.execute("INSERT OR IGNORE INTO events VALUES(?,?,?,?)",
                       (e.batch_id,e.seq,json.dumps(data),decision))
        if not cur.rowcount:
            return {"duplicate":True}
        old=db.execute("SELECT payload,anomaly FROM events WHERE batch_id=? ORDER BY seq",(e.batch_id,)).fetchall()
        if len(old)==WINDOW:
            window=summarize([json.loads(row[0]) for row in old],m["reference"],drift_detector)
            window["anomalies"]=sum(v==1 for _,v in old)
            window["abstained"]=sum(v is None for _,v in old)
            db.execute("INSERT INTO windows VALUES(?,?)",(e.batch_id,json.dumps(window)))
    return {"batch_id":e.batch_id,"seq":e.seq,"anomaly":decision,"window":window}

@app.get("/windows/{batch_id}")
def get_window(batch_id:str):
    with closing(database()) as db:
        row=db.execute("SELECT summary FROM windows WHERE batch_id=?",(batch_id,)).fetchone()
    if not row:
        raise HTTPException(404,"Window is waiting for events")
    return json.loads(row[0])

@app.get("/latest")
def latest():
    with closing(database()) as db:
        row=db.execute("SELECT batch_id,summary FROM windows ORDER BY rowid DESC LIMIT 1").fetchone()
    return {"batch_id":row[0],**json.loads(row[1])} if row else {}

@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    with closing(database()) as db:
        count, count_anomaly, count_abstain=db.execute(
            "SELECT COUNT(*), SUM(anomaly=1), SUM(anomaly IS NULL) FROM events").fetchone()
    a=latest()
    metrics=[
        ("usb_events_total", "counter", count),
        ("usb_anomalies_total", "counter", count_anomaly or 0),
        ("usb_abstained_total", "counter", count_abstain or 0),
        ("usb_window_anomalies", "gauge", a.get("anomalies",0)),
        ("usb_window_drift", "gauge", int(a.get("drift",False))),
        ("usb_window_quality_alert", "gauge", int(a.get("quality_alert",False))),
        ("usb_window_replacement_confirmed", "gauge", int(a.get("replacement_confirmed",False))),
        ("usb_window_drift_score", "gauge", a.get("distance",0)),
        ("usb_window_missing_ratio", "gauge", a.get("missing",0)),
        ("usb_drift_threshold", "gauge", DRIFT_LIMIT),
        ("usb_missing_threshold", "gauge", MISSING_LIMIT),
    ]
    body="".join(f"# TYPE {name} {kind}\n{name} {value}\n" for name,kind,value in metrics)
    return PlainTextResponse(body,media_type="text/plain; version=0.0.4")
