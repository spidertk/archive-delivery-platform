import io
import json
import tempfile
import unittest
from unittest import mock
from pathlib import Path

from scripts import pipeline_registry


class PipelineRegistryTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        target_dir = self.root / "deploy" / "pipelines"
        target_dir.mkdir(parents=True)
        for name in ("archive-delivery-jun.md", "archive-batch-jun.md"):
            source = Path(pipeline_registry.ROOT, "deploy", "pipelines", name)
            (target_dir / name).write_text(source.read_text(encoding="utf-8"), encoding="utf-8")
        self.source_text = (target_dir / "archive-delivery-jun.md").read_text(encoding="utf-8")

    def tearDown(self):
        self.temp.cleanup()

    def test_current_markdown_pipelines_have_complete_contracts(self):
        rows = pipeline_registry.cases(self.root)
        self.assertEqual([row["caseId"] for row in rows], ["archive-batch-jun", "archive-delivery-jun"])
        delivery = pipeline_registry.select("archive-delivery-jun", self.root)
        self.assertEqual(delivery["golden"]["expected"]["taskCount"], 100)
        self.assertNotIn("maxPackageBytes", delivery["definition"]["config"]["assignment"])
        batch = pipeline_registry.select("archive-batch-jun", self.root)
        self.assertEqual(batch["definition"]["config"]["assignment"]["maxPackageBytes"], 104857600)
        self.assertEqual(batch["definition"]["config"]["assignment"]["entityWorkers"][0]["workers"][0]["maxPackagesPerRound"], 100)
        mappings = batch["definition"]["config"]["assignment"]["entityWorkers"]
        self.assertEqual({item["entityCode"]: item["workers"][0]["workerGroup"] for item in mappings},
                         {"june": "group2", "june-1": "group3", "june-2": "group1", "june-3": "group4"})
        extension = next(item for item in mappings if item["entityCode"] == "june")
        self.assertEqual(extension["vendorCode"], "alibaba")
        self.assertEqual(extension["workers"], [{"workerGroup": "group2", "maxPackagesPerRound": 6000}])

    def test_missing_external_evidence_is_rejected(self):
        path = self.root / "deploy" / "pipelines" / "archive-delivery-jun.md"
        path.write_text(self.source_text.replace('"NO_PARTIAL"', '"OPTIONAL_CHECK"'), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "every golden case requires"):
            pipeline_registry.cases(self.root)

    def test_duplicate_case_id_is_rejected(self):
        duplicate = self.root / "deploy" / "pipelines" / "duplicate.md"
        duplicate.write_text(self.source_text, encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "caseId values must be globally unique"):
            pipeline_registry.cases(self.root)

    def test_case_environment_contains_target_and_unique_batch(self):
        case = pipeline_registry.select("archive-batch-jun", self.root)
        # 黄金资料保留目标身份与数量，运行时地址仅出现在生产环境与生成快照中。
        with mock.patch.dict("os.environ", {"PROD_ENTITY_2_HOST": "ftp-extension.example",
                                           "PROD_OSS_URI": "oss://test-source/products/"}), \
             mock.patch("sys.stdout", new=io.StringIO()) as output:
            pipeline_registry.emit_shell(case)
            targets = pipeline_registry.production_targets(case["golden"])
        text = output.getvalue()
        self.assertIn("PROD_ENTITY_COUNT=2", text)
        self.assertIn("PROD_TARGET_COUNT=100", text)
        self.assertIn("PROD_OSS_URI=oss://test-source/products/", text)
        self.assertIn("PROD_ENTITY_2_HOST=ftp-extension.example", text)
        self.assertEqual("ftp-extension.example", targets[1]["host"])
        self.assertEqual("replace-ftp-host", case["golden"]["targets"][1]["host"])
        self.assertIn("alibaba", text)
        self.assertIn("REGISTRY_DELIVERY_BATCH=PROD-ARCHIVE-BATCH-JUN-", text)

    def test_missing_production_host_is_rejected(self):
        case = pipeline_registry.select("archive-batch-jun", self.root)
        with mock.patch.dict("os.environ", {"PROD_ENTITY_2_HOST": ""}), \
             self.assertRaisesRegex(ValueError, "PROD_ENTITY_2_HOST is required"):
            pipeline_registry.production_targets(case["golden"])


if __name__ == "__main__":
    unittest.main()
