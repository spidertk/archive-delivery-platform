"""按实际目录采样共享盘，测试只使用固定 proc 和挂载事实。"""
from collections import namedtuple
import importlib.util
import os
from pathlib import Path
import types
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('observe_delivery', Path(__file__).with_name('observe-delivery.py'))
observer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(observer)


class ObserveDeliveryTest(unittest.TestCase):
    def test_work_and_ftp_are_reported_with_their_actual_device_counters(self):
        work, ftp = Path('/work'), Path('/ftp')
        diskstats = '8 3 vda3 10 0 0 34 20 0 0 45 2 55 66\n\n8 4 vdb 40 0 0 39 25 0 0 51 0 56 75'
        usage = namedtuple('Usage', 'total used free')(100, 25, 75)
        with patch.object(Path, 'read_text', return_value=diskstats), \
             patch.object(observer.shutil, 'disk_usage', return_value=usage):
            for ftp_minor in (3, 4):
                # Linux st_dev 逻辑在测试主机通过 os.makedev 构造；全程不读取真实 /proc。
                paths = {work: 3, ftp: ftp_minor}
                with patch.object(Path, 'stat', autospec=True, side_effect=lambda p:
                        types.SimpleNamespace(st_dev=os.makedev(8, paths[p]))):
                    sample = observer.volume_sample(work, ftp)
                self.assertEqual(ftp_minor == 3, sample['sharedFilesystem'])
                self.assertEqual({'8:3', f'8:{ftp_minor}'}, set(sample['blockIo']))
                self.assertEqual(75, sample['volumes']['ftp']['free'])
                self.assertEqual(45, sample['blockIo']['8:3']['writeMillis'])


if __name__ == '__main__':
    unittest.main()
