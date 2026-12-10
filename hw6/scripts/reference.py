"""Reproduce the original HW3 MapReduce CSVs from a local copy of the input."""

import argparse
import csv
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "hw3"))
from vac import combos, is_java, salary_of, skills_of


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    sizes = (1, 2, 3)
    counts = {size: Counter() for size in sizes}
    salaries = {size: defaultdict(list) for size in sizes}
    with args.dataset.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream, strict=True):
            if not is_java(row["name"]):
                continue
            skills = skills_of(row["key_skills"])
            salary = salary_of(row["currency"], row["salary_from"], row["salary_to"], row["gross"])
            for size in sizes:
                for stack in combos(skills, size):
                    counts[size][stack] += 1
                    if salary is not None:
                        salaries[size][stack].append(salary)
    args.output.mkdir(parents=True, exist_ok=True)
    for size in sizes:
        path = args.output / f"skills_k{size}.csv"
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow([f"skill_{i + 1}" for i in range(size)] + ["vacancies", "n_salary", "median_salary"])
            for stack in sorted(counts[size], key=lambda stack: (-counts[size][stack], stack)):
                values = salaries[size].get(stack, [])
                writer.writerow([
                    *stack, counts[size][stack], len(values), round(statistics.median(values), 2) if values else "",
                ])


if __name__ == "__main__":
    main()
