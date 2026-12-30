"""Share locked Rust fixture examples within a CI run."""

import argparse
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import shutil
import subprocess


COMMON = ("published_reader_fixture", "managed_deletion_vector_fixture")
FORK = (*COMMON, "bound_publication_fixture")
STREAM = "recorded_stream_fixture"
STANDALONE = ("--offline", "-p", "pgdatalake-core", "--no-default-features", "--example", STREAM)
STOCK = (*COMMON, "catalog_run_fixture", "local_run_arrow_fixture", STREAM)
ALL = tuple(dict.fromkeys(FORK + STOCK))
BUILD = ("cargo", "build", "--locked", "--release")
CORE = Path("src/backend/access/lakehouse/core")


def filename(example):
    return "liblocal_run_arrow_fixture.so" if example == "local_run_arrow_fixture" else example


def digest(path):
    if path.is_symlink() or not path.is_file() or not path.stat().st_size:
        raise ValueError("expected a nonempty regular file")
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def identity(core):
    # Compare actual bytes in the checkout or verified workspace, including
    # the lockfile, rust-toolchain and hidden .cargo config. Targets live outside.
    sources = {}
    for path in core.rglob("*"):
        if path.is_symlink():
            raise ValueError("unexpected symlink in workspace")
        if not path.is_dir():
            sources[str(path.relative_to(core))] = sha256(path.read_bytes()).hexdigest()
    configs = [parent / ".cargo" for parent in core.parents]
    configs.append(Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo")))
    settings = [digest(folder / name) for folder in configs for name in ("config", "config.toml")
                if (folder / name).exists()]
    run = [os.environ[key] for key in ("GITHUB_REPOSITORY", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT",
                                       "GITHUB_SHA")]
    env = {key: value for key, value in os.environ.items()
           if key.startswith(("CARGO_", "RUST", "CC_", "CFLAGS_", "CXX_", "AR_"))
           or key in ("CC", "CFLAGS", "CXX", "CXXFLAGS", "AR", "LDFLAGS", "CPPFLAGS",
                      "RUNNER_OS", "RUNNER_ARCH", "ImageOS", "ImageVersion")}
    versions = [subprocess.check_output(command, cwd=core, text=True) for command in
                (("rustc", "-vV"), ("cargo", "-Vv"), (env["CC"], "--version"))]
    # Keep environment values out of logs and artifacts.
    inputs = json.dumps([BUILD, STANDALONE, ALL, run, sources, settings, env, versions], sort_keys=True)
    return sha256(inputs.encode()).hexdigest()


def build(core, target, examples):
    command = [*BUILD, "--target-dir", target]
    defaults = [part for name in examples if name != STREAM for part in ("--example", name)]
    subprocess.run([*command, *defaults], cwd=core, check=True)
    # Reuse the compiled dev dependencies without unifying host features.
    if STREAM in examples:
        subprocess.run([*command, *STANDALONE], cwd=core, check=True)
    return target / "release/examples"


def verify(bundle, core, pin):
    if bundle.is_symlink() or {path.name for path in bundle.iterdir()} != {
            "manifest.json", *map(filename, ALL)}:
        raise ValueError("unexpected example bundle layout")
    manifest = bundle / "manifest.json"
    if manifest.is_symlink() or not manifest.is_file() or manifest.stat().st_size > 4096:
        raise ValueError("unexpected example manifest")
    recorded = json.loads(manifest.read_bytes())
    if pin and recorded["candidate"] != pin:
        raise ValueError("different Reader candidate")
    if recorded["inputs"] != identity(core):
        raise ValueError("different source, run or compiler inputs")
    if recorded["outputs"] != {filename(name): digest(bundle / filename(name)) for name in ALL}:
        raise ValueError("different example bytes")


def install(source, destination, examples):
    destination.mkdir()
    for example in examples:
        name = filename(example)
        shutil.copyfile(source / name, destination / name)
        (destination / name).chmod(0o755)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("produce", "fork", "stock"))
    mode = parser.parse_args().mode
    temp = Path(os.environ["RUNNER_TEMP"])
    bundle = temp / "example-bundle"
    core = (Path.cwd() if mode == "fork" else temp / "io") / CORE
    pin = None if mode == "fork" else digest(temp / "candidate/manifest.json")
    if mode == "produce":
        inputs = identity(core)
        source = build(core, temp / "example-target", ALL)
        install(source, bundle, ALL)
        outputs = {filename(name): digest(bundle / filename(name)) for name in ALL}
        (bundle / "manifest.json").write_text(json.dumps(
            {"candidate": pin, "inputs": inputs, "outputs": outputs}, sort_keys=True))
        print(f"Prepared {len(outputs)} examples ({sum(p.stat().st_size for p in bundle.iterdir())} bytes)")
        return

    examples = FORK if mode == "fork" else STOCK
    try:
        if os.environ["DOWNLOAD"] != "success":
            raise ValueError("download unavailable")
        verify(bundle, core, pin)
    except (OSError, ValueError, KeyError, TypeError, RecursionError) as error:
        print(f"Fixture examples unavailable ({error}), building locally", flush=True)
        target = Path.cwd() / "build" / CORE.parent / "rust-target"
        source = build(core, target, examples)
    else:
        print("Fixture examples reused from this workflow attempt")
        source = bundle
    install(source, temp / "examples", examples)


if __name__ == "__main__":
    main()
