from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog

ROOT = Path("/lake")
SILVER = ("vacancies", "silver")
ANSWERS_TABLE = ("vacancies", "answers")


def catalog():
    return SqlCatalog(
        "lake", uri="sqlite:////lake/catalog.sqlite", warehouse="file:///lake/warehouse",
    )
