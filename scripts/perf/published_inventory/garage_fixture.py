"""One disposable, loopback-only Garage node. No persistent server volumes."""

import argparse
import ipaddress
import json
import os
import re
import secrets
import subprocess
import time
from pathlib import Path

IMAGE = "dxflrs/garage@sha256:fdb8272fcbe643eef830ee17874d5d4ed623a86501f1acbac8012583113b1c26"
LABEL = "com.anvai.local-qualification"
BUCKET = "published-inventory"


def docker(*args):
    return subprocess.check_output(["docker", *args], stderr=subprocess.PIPE, text=True).strip()


def check_network(network):
    found = False
    for entry in network["IPAM"]["Config"]:
        subnet = ipaddress.ip_network(entry["Subnet"])
        if subnet.version == 4:
            found = True
            if subnet.overlaps(ipaddress.ip_network("192.168.1.0/24")):
                raise ValueError("Docker bridge overlaps the reserved subnet")
    if not found:
        raise ValueError("expected an IPv4 bridge")


def launch(root):
    check_network(json.loads(docker("network", "inspect", "bridge"))[0])
    if IMAGE not in json.loads(docker("image", "inspect", IMAGE))[0]["RepoDigests"]:
        raise RuntimeError("unexpected image distribution")
    root.mkdir(parents=True, exist_ok=False, mode=0o700)
    config = root / "garage.toml"
    config.write_text(f"""metadata_dir = "/var/lib/garage/meta"
data_dir = "/var/lib/garage/data"
db_engine = "sqlite"
replication_factor = 1
rpc_bind_addr = "127.0.0.1:3901"
rpc_public_addr = "127.0.0.1:3901"
rpc_secret = "{secrets.token_hex(32)}"
[s3_api]
s3_region = "garage"
api_bind_addr = "0.0.0.0:3900"
""")
    name = "px-inventory-" + secrets.token_hex(6)
    cid = docker(
        "run",
        "--rm",
        "--detach",
        "--label",
        LABEL + "=" + name,
        "--name",
        name,
        "--network",
        "bridge",
        "--publish",
        "127.0.0.1::3900",
        "--volume",
        str(config) + ":/etc/garage.toml:ro",
        IMAGE,
    )
    if not re.fullmatch("[0-9a-f]{64}", cid):
        raise RuntimeError("invalid container id")

    def cli(*args):
        return docker("exec", cid, "/garage", *args)

    try:
        (root / "owner.json").write_text(json.dumps({"cid": cid, "label": name}))
        for _ in range(120):
            try:
                node = cli("node", "id", "-q").split("@")[0]
                if re.fullmatch("[0-9a-f]{64}", node):
                    break
            except subprocess.CalledProcessError:
                pass
            time.sleep(0.1)
        else:
            raise RuntimeError("Garage did not start")
        cli("layout", "assign", "-z", "local", "-c", "6G", node)
        cli("layout", "apply", "--version", "1")
        cli("bucket", "create", BUCKET)
        keys = cli("key", "create", "trial")
        key = re.search(r"(?im)^\s*key id:\s*(\S+)", keys).group(1)
        secret = re.search(r"(?im)^\s*secret key:\s*(\S+)", keys).group(1)
        cli("bucket", "allow", "--read", "--write", "--key", "trial", BUCKET)
        port = docker("port", cid, "3900/tcp")
        if not re.fullmatch(r"127.0.0.1:\d+", port):
            raise RuntimeError("expected loopback service")
        (root / "client.json").write_text(
            json.dumps(dict(bucket=BUCKET, endpoint="http://" + port, key=key, secret=secret))
        )
        print("Garage v1.1.0 ready on loopback")
    except BaseException:
        docker("stop", cid)
        raise


def stop(root):
    owner = json.loads((root / "owner.json").read_bytes())
    cid = owner["cid"]
    if not re.fullmatch("[0-9a-f]{64}", cid) or not re.fullmatch(
        "px-inventory-[0-9a-f]{12}", owner["label"]
    ):
        raise ValueError("invalid disposable fixture")
    info = json.loads(docker("inspect", cid))[0]
    if (
        info["Id"] != cid
        or info["Config"]["Labels"].get(LABEL) != owner["label"]
        or info["Config"]["Image"] != IMAGE
        or not any(
            m["Source"] == str(root / "garage.toml") and m["Destination"] == "/etc/garage.toml"
            for m in info["Mounts"]
        )
    ):
        raise RuntimeError("refusing to stop an unrelated container")
    docker("stop", cid)
    for file in ["client.json", "garage.toml", "owner.json"]:
        (root / file).unlink(missing_ok=True)
    root.rmdir()
    print("Retired disposable Garage fixture")


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["start", "stop"])
    parser.add_argument("state", type=Path)
    args = parser.parse_args()
    {"start": launch, "stop": stop}[args.operation](args.state.resolve())
