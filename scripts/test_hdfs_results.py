"""Private native-writer contract fixture; no external HDFS or shared process."""
import http.server
import json
import os
import signal
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import urllib.parse

def main():
    with tempfile.TemporaryDirectory(prefix='lemo-hdfs-results-') as directory:
        root=Path(directory).resolve();(root/'remote').mkdir()
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def respond(self,code,body=b'',location=None):
                self.send_response(code);self.send_header('Content-Length',str(len(body)))
                if location:self.send_header('Location',location)
                self.end_headers();self.wfile.write(body)
            def path_info(self):
                parsed=urllib.parse.urlsplit(self.path)
                name=urllib.parse.unquote(parsed.path).removeprefix('/webhdfs/v1/')
                path=(root/'remote'/name).resolve()
                assert path.is_relative_to(root/'remote')
                return path,urllib.parse.parse_qs(parsed.query)
            def do_DELETE(self):
                path,query=self.path_info()
                assert query['op']==['DELETE'] and query['recursive']==['false']
                if (root/'delete-fail').exists():return self.respond(503)
                path.unlink(missing_ok=True);self.respond(200,b'{"boolean":true}')
            def do_GET(self):
                path,query=self.path_info()
                if not path.exists():return self.respond(404)
                if query['op']==['GETFILESTATUS']:
                    return self.respond(200,json.dumps({'FileStatus':{'type':'FILE','length':path.stat().st_size,'modificationTime':1,'fileId':1}}).encode())
                if query['op']==['OPEN']:
                    return self.respond(307,location=f'http://127.0.0.1:{self.server.server_port}'+self.path.replace('op=OPEN','op=DATA'))
                offset=int(query.get('offset',['0'])[0]);length=int(query.get('length',[str(path.stat().st_size)])[0])
                self.respond(200,path.read_bytes()[offset:offset+length])
        server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            process=subprocess.Popen([sys.argv[1],str(root),f'http://127.0.0.1:{server.server_port}'],
                start_new_session=True,env=dict(os.environ,LEMO_STORAGE_HDFS_READ_BACKEND='webhdfs'))
            try:
                code=process.wait(timeout=40)
                if code:
                    # A crashed contract parent cannot run its C++ child guards.
                    try:os.killpg(process.pid,signal.SIGKILL)
                    except ProcessLookupError:pass
                    raise subprocess.CalledProcessError(code,process.args)
            except subprocess.TimeoutExpired:
                # This process group contains only this private fixture and its
                # explicitly spawned Master/Worker children, never shared jobs.
                try:os.killpg(process.pid,signal.SIGKILL)
                except ProcessLookupError:pass
                process.wait()
                raise
        finally:server.shutdown();server.server_close();thread.join()
if __name__=='__main__':main()
