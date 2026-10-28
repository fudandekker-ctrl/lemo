#!/usr/bin/env python3
"""Check bounded process ownership without launching a JVM."""
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from hudi_oracle_session import OracleSession


class SessionOwnershipTest(unittest.TestCase):
    def test_startup_failure_closes_owned_process(self):
        process=Mock();process.poll.return_value=1
        with tempfile.TemporaryDirectory() as root,patch('hudi_oracle_session.subprocess.Popen',return_value=process):
            with self.assertRaisesRegex(RuntimeError,'oracle exited'):
                OracleSession('/unused',Path(root)/'session',{})
        process.stdin.close.assert_called_once()
        process.wait.assert_called_once()

    def test_cleanup_escalates_only_owned_process(self):
        session=OracleSession.__new__(OracleSession)
        session.process=Mock();session.log=Mock()
        session.process.wait.side_effect=[subprocess.TimeoutExpired('oracle',10),subprocess.TimeoutExpired('oracle',5),0]
        session.close()
        session.process.terminate.assert_called_once()
        session.process.kill.assert_called_once()
        session.log.close.assert_called_once()

    def test_broken_pipe_still_reaps_process(self):
        session=OracleSession.__new__(OracleSession)
        session.process=Mock();session.log=Mock()
        session.process.stdin.close.side_effect=BrokenPipeError()
        session.close()
        session.process.wait.assert_called_once()
        session.log.close.assert_called_once()

    def test_request_preserves_callers_timeout(self):
        session=OracleSession.__new__(OracleSession)
        session.process=Mock();session.requests=0;session.timeout=150
        with tempfile.TemporaryDirectory() as root:
            session.root=Path(root)
            (session.root/'reply-1.json').write_text('{"ok": true}')
            with patch.object(session,'wait') as wait:
                self.assertTrue(session.run(['read','table','output'])['ok'])
                wait.assert_called_once_with(session.root/'reply-1.json',150)

    def test_request_timeout_is_bounded(self):
        session=OracleSession.__new__(OracleSession)
        session.process=Mock();session.process.poll.return_value=None
        with tempfile.TemporaryDirectory() as root,patch('hudi_oracle_session.time.monotonic',side_effect=[0,101]):
            session.root=Path(root)
            with self.assertRaises(TimeoutError):session.wait(Path(root)/'missing',100)


if __name__=='__main__':
    unittest.main()
