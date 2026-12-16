#!/usr/bin/env python3
"""Mirror cached fixture images and export an immutable CI image selection."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys


COMPOSE = Path(__file__).resolve().parents[1] / "src/test/lakehouse/docker-compose.yml"
IMAGE_VARIABLES = {
    "s3": "LAKEHOUSE_FIXTURE_S3_IMAGE",
    "s3-setup": "LAKEHOUSE_FIXTURE_RCLONE_IMAGE",
    "fake-gcs": "LAKEHOUSE_FIXTURE_GCS_IMAGE",
    "lakekeeper-db": "LAKEHOUSE_FIXTURE_POSTGRES_IMAGE",
    "trino": "LAKEHOUSE_FIXTURE_TRINO_IMAGE",
    "azurite": "LAKEHOUSE_FIXTURE_AZURITE_IMAGE",
    "lakekeeper": "LAKEHOUSE_FIXTURE_LAKEKEEPER_IMAGE",
}
DOCKER_HUB_SERVICES = ("s3", "s3-setup", "fake-gcs", "lakekeeper-db", "trino")
DOMAIN_COMPONENT = r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?"
REGISTRY = (
    rf"(?:(?:localhost|{DOMAIN_COMPONENT}(?:\.{DOMAIN_COMPONENT})+)(?::[0-9]+)?"
    rf"|{DOMAIN_COMPONENT}:[0-9]+)"
)
IMAGE_COMPONENT = r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"
NAMESPACE = re.compile(rf"{REGISTRY}(?:/{IMAGE_COMPONENT})+")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


def fixture_manifest(pairs):
    manifest = {}
    for service, image in pairs:
        if service in manifest:
            raise ValueError(f"duplicate fixture service {service}")
        manifest[service] = image
    return manifest


def digest_pinned_environment(manifest):
    missing = set(DOCKER_HUB_SERVICES) - manifest.keys()
    extra = manifest.keys() - IMAGE_VARIABLES.keys()
    if missing or extra:
        raise ValueError(f"missing services {sorted(missing)}, unknown services {sorted(extra)}")
    environment = {}
    for service, image in manifest.items():
        name, separator, digest = image.partition("@") if isinstance(image, str) else ("", "", "")
        if not separator or not NAMESPACE.fullmatch(name) or not DIGEST.fullmatch(digest):
            raise ValueError(f"{service} requires a registry image pinned by SHA-256 digest")
        # The workflow logs in to the canonical Docker credential key.
        if name.startswith("ghcr.io:443/"):
            image = "ghcr.io/" + image.removeprefix("ghcr.io:443/")
        environment[IMAGE_VARIABLES[service]] = image
    return environment


def mirror_plan(namespace):
    if not NAMESPACE.fullmatch(namespace):
        raise ValueError("use a registry and namespace, for example ghcr.io/anvai-labs/pgdatalake-fixtures")
    env = {key: value for key, value in os.environ.items() if key not in IMAGE_VARIABLES.values()}
    compose = subprocess.check_output(
        ["docker", "compose", "--env-file", os.devnull, "--profile", "trino",
         "-f", str(COMPOSE), "config", "--format", "json"], env=env, text=True)
    services = json.loads(compose)["services"]
    plan = []
    for service in DOCKER_HUB_SERVICES:
        source = services[service]["image"]
        result = subprocess.run(["docker", "image", "inspect", source], check=False,
                                capture_output=True, text=True)
        if result.returncode:
            raise ValueError(f"{source} must already be available in the local Docker cache")
        image = json.loads(result.stdout)[0]
        if (image["Os"], image["Architecture"]) != ("linux", "amd64"):
            raise ValueError(f"{source} must be a linux/amd64 image for the integration runners")
        image_digest = image["Id"]
        if not DIGEST.fullmatch(image_digest):
            raise ValueError(f"{source} has an invalid image identifier")
        destination = f"{namespace}:{service}-{image_digest.removeprefix('sha256:')}"
        plan.append((service, source, image_digest, destination))
    return plan


def publish(plan):
    manifest = {}
    for service, _, image_id, destination in plan:
        subprocess.run(["docker", "tag", image_id, destination], check=True)
        receipt = subprocess.run(["docker", "push", destination], check=True,
                                 stdout=subprocess.PIPE, text=True).stdout
        digest = re.search(r"\bdigest: (sha256:[0-9a-f]{64})\b", receipt)
        if digest is None:
            raise ValueError(f"Docker did not report a registry digest for {service}")
        manifest[service] = f"{destination.rsplit(':', 1)[0]}@{digest[1]}"
    digest_pinned_environment(manifest)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("environment", help="validate a JSON manifest from stdin and print CI variables")
    mirror = commands.add_parser("mirror", help="plan or publish the cached linux/amd64 Docker Hub fixtures")
    mirror.add_argument("namespace")
    mirror.add_argument("--publish", action="store_true", help="push the images and print their registry digests")
    args = parser.parse_args()

    if args.command == "environment":
        manifest = json.load(sys.stdin, object_pairs_hook=fixture_manifest)
        if not isinstance(manifest, dict):
            raise ValueError("the fixture image manifest must be a JSON object")
        for name, image in digest_pinned_environment(manifest).items():
            print(f"{name}={image}")
    else:
        plan = mirror_plan(args.namespace)
        result = publish(plan) if args.publish else {
            service: {"source": source, "image_id": image_id, "destination": destination}
            for service, source, image_id, destination in plan
        }
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
