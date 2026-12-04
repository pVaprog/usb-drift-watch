import argparse
import json
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from core import SCENARIOS, events

def await_result(url, batch_id):
    stop = time.monotonic()+75
    while time.monotonic()<stop:
        try:
            with urlopen(f"{url}/windows/{batch_id}",timeout=8) as response:
                return json.load(response)
        except HTTPError as ex:
            if ex.code!=404:
                raise
        time.sleep(.75)
    raise SystemExit("No result. Check n8n Executions and API logs; make sure the workflow is Published.")

def main():
    parser=argparse.ArgumentParser(description="Stream one or four deterministic synthetic windows")
    parser.add_argument("scenario", choices=(*SCENARIOS,"all"))
    parser.add_argument("--direct",action="store_true",help="Local HTTP smoke test, bypasses Kafka and n8n")
    parser.add_argument("--api",default="http://api:8000")
    parser.add_argument("--delay",type=float,default=.06)
    parser.add_argument("--pause",type=float,default=10)
    args=parser.parse_args()
    producer=None
    errors=[]
    if not args.direct:
        from confluent_kafka import Producer
        producer=Producer({"bootstrap.servers":"kafka:9092","message.timeout.ms":20000,
                           "compression.type":"none","enable.idempotence":True})
    for name in SCENARIOS if args.scenario=="all" else [args.scenario]:
        batch_id=uuid4().hex
        print(f"{name}: producing {batch_id}",flush=True)
        for row in events(name, {"normal":2001,"anomaly":2101,"replacement":2201,"parser":2301}[name]):
            row.pop("label")
            row["batch_id"]=batch_id
            data=json.dumps(row).encode()
            if producer is None:
                with urlopen(Request(args.api+"/event",data,{"Content-Type":"application/json"}),timeout=30) as r:
                    r.read()
            else:
                def delivered(error,message):
                    if error is not None:
                        errors.append(str(error))
                producer.produce("usb.events",key=batch_id.encode(),value=data,on_delivery=delivered)
                producer.poll(0)
            time.sleep(max(0,args.delay))
        if producer is not None:
            if producer.flush(22) or errors:
                raise SystemExit(f"Kafka delivery failed: {errors}")
        print(json.dumps(await_result(args.api,batch_id),ensure_ascii=False,indent=2),flush=True)
        if args.scenario=="all":
            time.sleep(max(0,args.pause))

if __name__=="__main__":
    main()
