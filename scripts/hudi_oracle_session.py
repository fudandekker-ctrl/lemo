"""Own one native Spark oracle process per test, with bounded requests and cleanup."""
import json
from pathlib import Path
import subprocess
import time


class OracleSession:
    def __init__(self, executable, root, env, timeout=100):
        self.root=Path(root);self.root.mkdir()
        self.log=(self.root/'oracle.log').open('w')
        self.process=None;self.requests=0;self.timeout=timeout
        self.started=time.monotonic()
        try:
            self.process=subprocess.Popen([str(executable),'--session',str(self.root)],
                                          stdin=subprocess.PIPE,stdout=self.log,stderr=self.log,
                                          text=True,env=env)
            self.wait(self.root/'ready',self.timeout)
            self.startup_seconds=time.monotonic()-self.started
        except BaseException:
            self.close();raise

    def wait(self, path, seconds):
        deadline=time.monotonic()+seconds
        while not path.exists():
            if self.process.poll() is not None:
                raise RuntimeError('oracle exited (rebuild the Spark oracle when sources change); inspect '+str(self.root/'oracle.log'))
            if time.monotonic()>=deadline:
                raise TimeoutError('oracle deadline; inspect '+str(self.root/'oracle.log'))
            time.sleep(.02)

    def run(self, args):
        self.requests+=1
        self.process.stdin.write(json.dumps(list(map(str,args)))+'\n')
        self.process.stdin.flush()
        reply=self.root/('reply-'+str(self.requests)+'.json')
        self.wait(reply,self.timeout)
        result=json.loads(reply.read_text())
        if not result['ok']:raise RuntimeError(result.get('error','oracle failed'))
        return result

    def close(self):
        try:
            if self.process is not None:
                if self.process.stdin is not None:
                    try:self.process.stdin.close()
                    except (BrokenPipeError, OSError):pass
                try:self.process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.process.terminate()
                    try:self.process.wait(timeout=5)
                    except subprocess.TimeoutExpired:self.process.kill();self.process.wait(timeout=5)
        finally:
            self.log.close()
