"""Pin the complete mirror and the immutable references exported to CI."""

import subprocess
import unittest
from unittest.mock import patch

import lakehouse_fixture_images as fixtures


DIGEST = "sha256:" + "0" * 64
NAMESPACE = "ghcr.io/anvai-labs/pgdatalake-fixtures"


class FixtureImages(unittest.TestCase):
    def manifest(self):
        return {service: f"{NAMESPACE}@{DIGEST}" for service in fixtures.DOCKER_HUB_SERVICES}

    def test_exports_all_docker_hub_replacements(self):
        manifest = self.manifest()
        values = fixtures.digest_pinned_environment(manifest)
        self.assertEqual(values, {
            fixtures.IMAGE_VARIABLES[service]: image for service, image in manifest.items()
        })
        compose = fixtures.COMPOSE.read_text()
        for name in fixtures.IMAGE_VARIABLES.values():
            self.assertIn("${" + name + ":-", compose)

    def test_rejects_incomplete_or_mutable_manifests(self):
        manifest = self.manifest()
        del manifest["trino"]
        with self.assertRaisesRegex(ValueError, "missing services"):
            fixtures.digest_pinned_environment(manifest)
        for invalid in (
            f"{NAMESPACE}/trino:latest",
            f"{NAMESPACE}/trino@{DIGEST}\nFAKE=1",
            f"owner/image@{DIGEST}",
            f"ghcr.io:port/owner/image@{DIGEST}",
            f"ghcr.io/owner/image..bad@{DIGEST}",
        ):
            with self.subTest(image=invalid):
                manifest["trino"] = invalid
                with self.assertRaisesRegex(ValueError, "pinned"):
                    fixtures.digest_pinned_environment(manifest)

    def test_accepts_an_explicit_local_registry(self):
        manifest = self.manifest()
        manifest["trino"] = f"localhost:5000/owner/ci__trino@{DIGEST}"
        values = fixtures.digest_pinned_environment(manifest)
        self.assertEqual(values["LAKEHOUSE_FIXTURE_TRINO_IMAGE"], manifest["trino"])

    @patch("lakehouse_fixture_images.subprocess.run")
    def test_publish_records_the_destination_digest(self, run):
        registry_digests = {
            service: f"sha256:{index:064x}"
            for index, service in enumerate(fixtures.DOCKER_HUB_SERVICES, start=1)
        }
        calls = []
        for digest in registry_digests.values():
            calls.extend([
                subprocess.CompletedProcess([], 0),
                subprocess.CompletedProcess([], 0, f"tag: digest: {digest} size: 1024\n"),
            ])
        run.side_effect = calls
        plan = [(service, f"source/{service}:stable", DIGEST, f"{NAMESPACE}:{service}-build")
                for service in fixtures.DOCKER_HUB_SERVICES]
        self.assertEqual(fixtures.publish(plan), {
            service: f"{NAMESPACE}@{digest}" for service, digest in registry_digests.items()
        })
        run.assert_any_call(["docker", "tag", DIGEST, f"{NAMESPACE}:s3-build"], check=True)
        run.side_effect = None
        run.return_value = subprocess.CompletedProcess([], 0, "no registry digest")
        with self.assertRaisesRegex(ValueError, "registry digest"):
            fixtures.publish(plan)


if __name__ == "__main__":
    unittest.main()
