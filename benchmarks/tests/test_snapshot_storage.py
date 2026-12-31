# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from snapshot_benchmarks import measurement, snapshot_storage


def agent_pod(**claims):
    """An agent Pod that mounts each claim at the given path."""
    volumes = [
        SimpleNamespace(name=name, persistent_volume_claim=SimpleNamespace(claim_name=name))
        for name in claims
    ]
    mounts = [SimpleNamespace(name=name, mount_path=path) for name, path in claims.items()]
    return SimpleNamespace(
        spec=SimpleNamespace(
            volumes=volumes + [SimpleNamespace(name="tmp", persistent_volume_claim=None)],
            containers=[SimpleNamespace(name="agent", volume_mounts=mounts)],
        )
    )


def content(store=None):
    return {"spec": {"storage": {"snapshotStoreName": store}} if store else {}}


class FindTests(unittest.TestCase):
    def find(self, body, store=None, **claims):
        with (
            patch.object(snapshot_storage.k8s, "read_pod", return_value=agent_pod(**claims)),
            patch.object(snapshot_storage.stores, "get_store", return_value=store),
        ):
            return snapshot_storage.find("snapshot", "agent-pod", body)

    def test_snapshot_without_a_store_is_in_the_agent_volume(self):
        found = self.find(content(), main="/checkpoints")
        self.assertEqual((found.type, found.store, found.claim), ("pvc", None, "main"))
        self.assertEqual(found.artifact_path("uid"), "/checkpoints/artifacts/uid/containers/main")

    def test_store_on_another_claim_with_a_directory(self):
        store = {"spec": {"pvc": {"claimName": "fast", "subPath": "team/a"}}}
        found = self.find(
            content("team"), store, main="/checkpoints", fast="/checkpoints/.claims/fast"
        )
        self.assertEqual((found.store, found.claim), ("team", "fast"))
        self.assertEqual(found.directory, "/checkpoints/.claims/fast/team/a")

    def test_s3_store_has_no_directory(self):
        found = self.find(content("bucket"), {"spec": {"s3": {"bucket": "b"}}}, main="/checkpoints")
        self.assertEqual((found.type, found.store, found.claim), ("s3", "bucket", None))
        self.assertIsNone(found.artifact_path("uid"))

    def test_claim_that_the_agent_does_not_mount(self):
        store = {"spec": {"pvc": {"claimName": "other"}}}
        with self.assertRaisesRegex(RuntimeError, "does not mount"):
            self.find(content("team"), store, main="/checkpoints")


class CheckStoreTests(unittest.TestCase):
    def check(self, store):
        with patch.object(snapshot_storage.stores, "get_store", return_value=store):
            snapshot_storage.check_store("bucket")

    def test_only_a_ready_store_passes(self):
        def store(*conditions):
            return {"status": {"conditions": list(conditions)}}

        self.check(store({"type": "Ready", "status": "True"}))
        with self.assertRaisesRegex(RuntimeError, "does not exist"):
            self.check(None)
        with self.assertRaisesRegex(RuntimeError, "bindNewContents"):
            self.check(store())
        with self.assertRaisesRegex(RuntimeError, "StoreUnreachable: no route"):
            self.check(
                store({"type": "Ready", "status": "False", "reason": "StoreUnreachable", "message": "no route"})
            )


class MeasurementTests(unittest.TestCase):
    def test_s3_snapshot_has_a_time_and_no_size(self):
        text = 'Checkpoint timing summary {"content":"c", "checkpoint":{"duration":"1.2s"}}'
        cfg = SimpleNamespace(snapshot_e2e_config=lambda: None, snapshot_namespace="snapshot")
        warnings = []
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(measurement.lifecycle, "checkpoint_agent_pod", return_value="agent"),
            patch.object(measurement, "agent_log", return_value=text),
            patch.object(measurement.k8s, "exec_command") as execute,
        ):
            size, duration = measurement.checkpoint_measurement(
                cfg, "node", "uid", "c", Path(tmp), warnings=warnings, files=False
            )
        execute.assert_not_called()
        self.assertEqual((size, duration), (None, 1.2))
        self.assertIn("S3", warnings[0])
