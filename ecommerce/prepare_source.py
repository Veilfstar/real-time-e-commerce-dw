"""Verify the supplied Olist archive and materialize the original nine CSV files."""
import argparse
import shutil
import tempfile
import zipfile
from pathlib import Path

from .source import DATASETS, TABLES, checksum


def prepare(archive, destination):
    with zipfile.ZipFile(archive) as content:
        entries = [entry for entry in content.infolist() if not entry.is_dir()]
        destination.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=destination) as temp:
            stage = Path(temp)
            for spec in TABLES.values():
                target = stage / spec["path"]
                target.parent.mkdir(parents=True, exist_ok=True)
                path = spec["path"]
                matches = [entry for entry in entries if entry.filename == path or entry.filename.endswith("/" + path)]
                if len(matches) != 1:
                    raise ValueError(f"Expected exactly one archive entry for {path}")
                entry = matches[0]
                with content.open(entry) as src, target.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                if checksum(target) != spec["sha256"]:
                    raise ValueError(f"Unexpected checksum for {path}")
            for spec in TABLES.values():
                file = destination / spec["path"]
                file.parent.mkdir(parents=True, exist_ok=True)
                if file.exists() and checksum(file) != spec["sha256"]:
                    raise FileExistsError(f"Existing data file differs from the archive: {file}")
            for spec in TABLES.values():
                (stage / spec["path"]).replace(destination / spec["path"])
    return len(TABLES)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--destination", type=Path, default=DATASETS)
    args = parser.parse_args()
    print(f"Prepared {prepare(args.archive, args.destination)} verified Olist files")
