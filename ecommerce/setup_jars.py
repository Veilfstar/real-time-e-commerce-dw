"""Download the exact locked artifacts after checking SHA-256."""
import shutil
import tempfile
from pathlib import Path
from urllib.request import urlopen

from .source import ROOT, checksum


def main():
    import yaml

    lock = yaml.safe_load((ROOT / "versions.lock.yaml").read_text(encoding="utf-8"))
    for name, item in lock["jars"].items():
        target = ROOT / item.get("local_path", f"local-state/flink-libs/{name}")
        if target.exists() and checksum(target) == item["sha256"]:
            print(f"Verified {name}")
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        url = (f"https://repo.maven.apache.org/maven2/{item['group']}/"
               f"{item['artifact']}/{item['version']}/{name}")
        with tempfile.TemporaryDirectory(dir=target.parent) as directory:
            pending = Path(directory) / name
            with urlopen(url, timeout=45) as response, pending.open("wb") as stream:
                shutil.copyfileobj(response, stream)
            if checksum(pending) != item["sha256"]:
                raise ValueError(f"SHA-256 mismatch for {name}")
            pending.replace(target)
        print(f"Downloaded and verified {name}")


if __name__ == "__main__":
    main()
