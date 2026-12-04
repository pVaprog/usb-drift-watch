import csv
from core import WORK, SCENARIOS, events

def write(path, rows):
    rows = list(rows)
    with path.open("w", newline="", encoding="utf-8") as file:
        out = csv.DictWriter(file, fieldnames=list(rows[0]))
        out.writeheader()
        out.writerows(rows)

def main():
    directory = WORK/"datasets"
    directory.mkdir(parents=True, exist_ok=True)
    write(directory/"train.csv", events("normal", 42, 1000))
    write(directory/"validation.csv", events("anomaly", 140, 500))
    summaries = []
    for scenario_id, scenario in enumerate(SCENARIOS):
        for replicate in range(5):
            for row in events(scenario, 2000+scenario_id*100+replicate):
                summaries.append(dict(row, fixture=scenario))
    write(directory/"test.csv", summaries)
    print("Generated data: train 1000, validation 500, test 1600")
if __name__=="__main__":
    main()
