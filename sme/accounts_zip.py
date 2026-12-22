"""
Unzip one Companies House accounts zip into the lake, keeping only the accounts files.

Data Factory used to unzip the batch, but some files inside the daily zip are zips
themselves: Community Interest Companies file their accounts and CIC report as one
zip package. Data Factory's unzip stops at the first one it can't open. Python's
zipfile lets us choose what to keep, so the nested zips are skipped and counted.
"""

import shutil
import zipfile
from pathlib import Path

KEEP_SUFFIXES = (".html",)  # the iXBRL accounts that notebook 02 parses


def extract_accounts(zip_path: str, out_dir: str) -> dict:
    """Extract the accounts files from zip_path into out_dir.
    """
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    counts = {"extracted": 0, "skipped": 0}

    with zipfile.ZipFile(zip_path) as zf:
        for entry in zf.infolist():
            if entry.is_dir():
                continue
            # keep the file name only, so nothing can be written outside out_dir
            name = Path(entry.filename).name
            if not name.lower().endswith(KEEP_SUFFIXES):
                counts["skipped"] += 1  # nested CIC zips and anything else we don't parse
                continue
            # stream each file, so a big zip never has to fit in memory
            with zf.open(entry) as src, open(out / name, "wb") as dst:
                shutil.copyfileobj(src, dst)
            counts["extracted"] += 1

    return counts
