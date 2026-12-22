"""Run the F6 finite-work probe as an external Rust consumer."""

import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent
CORE = HERE.parents[2] / "backend/access/lakehouse/core"


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        shutil.copyfile(CORE / "Cargo.lock", root / "Cargo.lock")
        (root / "Cargo.toml").write_text(f"""[package]
name = "finite-worker-check"
version = "0.1.0"
edition = "2021"

[[test]]
name = "finite_worker"
path = {json.dumps(str(HERE / "finite_worker_consumer.rs"))}

[dev-dependencies]
pgdatalake-core = {{ path = {json.dumps(str(CORE / "pgdatalake-core"))}, default-features = false }}
ctrlstep-graph = "=0.0.3"
tokio = {{ version = "1", features = ["macros", "rt", "time"] }}
""")
        subprocess.run(["cargo", "test", "--test", "finite_worker"], cwd=root, check=True)


if __name__ == "__main__":
    main()
