"""Optional pinned native-client contract fixtures, prepared by run_tests."""
import os
from pathlib import Path
import subprocess
import unittest
class NativeClientContracts(unittest.TestCase):
    def test_rpc_cancellation_and_failure(self):
        sdk=Path(os.environ['CSPARK_HDFSPP_ROOT'])/'install/bin'
        subprocess.run([sdk/'cspark_hdfspp_rpc','--gtest_filter=RpcEngineTest.CancelInflightMetadataWithoutWaitingForTimeout:RpcEngineTest.TestRoundTrip:RpcEngineTest.TestConnectionResetAndFail:RpcEngineTest.TestTimeout'],check=True,timeout=15)
    def test_pending_connect_cancellation(self):
        sdk=Path(os.environ['CSPARK_HDFSPP_ROOT'])/'install/bin'
        subprocess.run([sdk/'cspark_hdfspp_connect'],check=True,timeout=10)
    def test_reader_cancellation_and_bytes(self):
        sdk=Path(os.environ['CSPARK_HDFSPP_ROOT'])/'install/bin'
        subprocess.run([sdk/'cspark_hdfspp_reader'],check=True,timeout=30)
