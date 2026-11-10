"""Exact pinned native Pipeline methods with real Tokio child-task guards."""
import os
from pathlib import Path
import subprocess
import unittest
class HdfsWriterPipeline(unittest.TestCase):
    def test_native_child_tasks_are_joined(self):
        sdk=Path(os.environ['CSPARK_HDFS_WRITER_ROOT'])
        subprocess.run([sdk/'bin/hdfs-writer-contract','cspark_','--nocapture'],check=True,timeout=20)
