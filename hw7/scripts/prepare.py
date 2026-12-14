import csv
import json
from pathlib import Path
from zipfile import ZipFile

from common import WORK, log
from lake import ROOT, SILVER, catalog

DATASET = Path("/input/it_vacancies_2024.csv")
BATCH_SIZE = 150


def prepare():
    if not (ROOT / "catalog.sqlite").exists():
        if any(ROOT.iterdir()):
            raise RuntimeError("The catalog volume must contain HW6 or be empty")
        with ZipFile("/input/hw6.zip") as archive:
            archive.extractall(ROOT)
    silver = catalog().load_table(SILVER)
    ordered = silver.scan(selected_fields=("vacancy_id", "name", "published_at")).to_arrow().to_pylist()
    ordered.sort(key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)

    # HW6 Silver has no description column. Bring it back from the source for Silver IDs only.
    by_id = {str(row["vacancy_id"]): (row["name"], row["published_at"].isoformat()) for row in ordered}
    descriptions = {}
    csv.field_size_limit(1 << 28)
    with DATASET.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream, strict=True):
            key = row["vacancy_id"]
            if by_id.get(key) == (row["name"], row["published_at"]):
                if key in descriptions and descriptions[key] != row["description"]:
                    raise ValueError(f"Conflicting descriptions for {key}")
                descriptions[key] = row["description"]

    seen = set()
    batch = []
    skipped = 0
    for row in ordered:
        description = descriptions[str(row["vacancy_id"])]
        if description in seen:
            skipped += 1
            continue
        seen.add(description)
        batch.append({**row, "published_at": row["published_at"].isoformat(), "description": description})
        if len(batch) == BATCH_SIZE:
            break
    if len(batch) != BATCH_SIZE or len({row["vacancy_id"] for row in batch}) != BATCH_SIZE:
        raise ValueError("Invalid input batch")
    (WORK / "batch.json").write_text(json.dumps(batch, ensure_ascii=False), encoding="utf-8")
    log("selected", silver_rows=len(ordered), silver_snapshot=silver.current_snapshot().snapshot_id,
        selected=len(batch), duplicate_descriptions_skipped=skipped, newest=batch[0]["published_at"],
        oldest=batch[-1]["published_at"], first_id=batch[0]["vacancy_id"], last_id=batch[-1]["vacancy_id"])


if __name__ == "__main__":
    prepare()
