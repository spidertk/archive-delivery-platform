import gzip
import importlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


PLANNER = importlib.import_module('production-history-shared-plan')
CONSUMER = importlib.import_module('production-history-shared-consumer')


class SharedHistoryPlanTest(unittest.TestCase):
    def test_sealed_shards_and_consumer_mapping_exclude_the_same_source(self):
        # 同一旧规划包含新提交和待补原料。切换只移除重叠源，保留包边界和历史序号。
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            archive = home / 'approved.jsonl.gz'
            excluded = f'{5:064x}'
            with gzip.open(archive, 'wt', encoding='utf-8') as stream:
                for index, (entity, group) in enumerate(PLANNER.GROUPS.items(), 1):
                    sources = []
                    for sequence in (1, 2):
                        identity = f'{index * 4 + sequence:064x}'
                        sources.append({'ossUri': f'oss://{PLANNER.BUCKET}/internal/a/products/{identity}.tar.gz',
                                        'sha256': identity, 'sizeBytes': 2, 'etag': '0' * 32, 'sourceSeq': sequence})
                    stream.write(json.dumps({'packageKey': f'legacy{index}', 'plannedEntity': entity,
                                             'plannedGroup': group, 'sourceCount': 2, 'previousSourceCount': 2,
                                             'originalPackageRefs': [{'originalTaskId': index}],
                                             'sources': sources}) + '\n')
            approved = {'pendingPackages': 4, 'counts': {'pending': {'sources': 8}}}
            facts = {'excluded': [excluded], 'at': '2026-12-01T14:00:00+08:00', 'lastChild': 1775}
            with patch.object(PLANNER, 'PACKS_PER_PART', 2):
                bundle = PLANNER.build_bundle(home, archive, approved, facts)
            index_path = home / bundle['indexFile']
            index = json.loads(index_path.read_bytes())
            self.assertEqual((index['packageCount'], index['sourceCount'], len(index['parts'])), (4, 7, 2))
            self.assertEqual(PLANNER.sha_file(index_path), bundle['indexSha256'])
            self.assertIn(bundle['indexSha256'][:12], bundle['deliveryBatch'])
            for part in index['parts']:
                self.assertEqual(PLANNER.sha_file(home / part['file']), part['sha256'])
            mapping = home / 'packages.jsonl.gz'
            mapping.chmod(0o600)
            release = home / 'release.json'
            release.write_text(json.dumps({
                'parentId': 2000, 'parentPipelineVersion': 764, 'deliveryPipelineVersion': 760,
                'parentBatch': bundle['deliveryBatch'], 'parentURI': bundle['ossUri'],
                'packagesSha256': bundle['bindingSha256'],
            }), encoding='utf-8')
            release.chmod(0o600)
            _, packages = CONSUMER.load_release(release, mapping)
            self.assertEqual(list(packages), [f'batch_{index:07}.tar.gz' for index in range(1, 5)])
            survivor, = packages['batch_0000001.tar.gz']['sources']
            self.assertEqual((survivor['sourceSeq'], survivor['originalSourceSeq']), (1, 2))
            self.assertNotIn(excluded, {source['sha256'] for pack in packages.values() for source in pack['sources']})


if __name__ == '__main__':
    unittest.main()
