"""Console session expiration, reader leases and asynchronous directory reclamation."""
from contextlib import redirect_stderr
import io
import json
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'modules/application/console'))
from retention import SessionWorkspace
from server import Console, options
import retention
import server


class RetentionContracts(unittest.TestCase):
    def setUp(self):
        def rows(*args):
            yield b'"n"\r\n'
            yield b'"1"\r\n'
        mock=patch.object(server,'result_csv',side_effect=rows)
        self.csv=mock.start()
        self.addCleanup(mock.stop)

    def console(self,base):
        console=Console.__new__(Console)
        console.workspace=SessionWorkspace(base);console.root=console.workspace.root
        console.closed=threading.Event();console.lock=threading.RLock();console.cleanup_event=threading.Event()
        console.retention_seconds=3600;console.cleanup_interval=.02;console.cleanup_error=''
        console.jobs={};console.retiring={};console.downloads=0;console.query_threads=[];console.cancels={}
        console.master='master';console.config={};console.gate=threading.Semaphore(2);console.pg=Mock();console.executions=[]
        console.pg.connect.return_value.query.return_value=[['plan']]
        console.pg.connect.return_value.execute.return_value=[([{'name':'n'}],[['1']])]
        console._associate=lambda job:None
        console.sampler=threading.Thread(target=lambda:None);console.sampler.start()
        return console

    def job(self,console,identity='a',status='succeeded',deadline=None,mode='execute'):
        folder=console.root/identity;folder.mkdir()
        job={'id':identity,'status':status,'mode':mode,'folder':folder,'compile_plan':'plan',
             'execution_id':'q-'+identity,'preview':{'columns':[{'name':'n'}],'row_count':'1'},'finished_at':time.time(),'_deadline':deadline or time.monotonic()+100}
        if status in ('queued','planning','running'):job.pop('_deadline')
        console.jobs[identity]=job
        return job

    def start(self,console):
        console.cleaner=threading.Thread(target=console._cleanup_loop,name='console-cleaner-test',daemon=True)
        console.cleaner.start()

    def stop(self,console):
        console.close()
        if hasattr(console,'cleaner') and console.cleaner.ident is not None:
            console.cleaner.join(5);self.assertFalse(console.cleaner.is_alive())
        else:console.workspace.remove()

    def test_default_duration_and_invalid_options(self):
        base=['--console-frontend-directory','unused','--console-metadata-endpoint','localhost:1']
        opts=options(base)
        self.assertEqual(opts.result_retention_seconds,3600)
        self.assertEqual(opts.cleanup_interval_seconds,300)
        for value in ('0','-1','nan','inf'):
            with self.subTest(value=value),redirect_stderr(io.StringIO()),self.assertRaises(SystemExit):
                options(base+['--console-result-retention-ms',value])

    def test_notifications_preserve_the_periodic_session_sweep_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            console = self.console(directory)
            console.cleanup_interval = 300
            waits = []
            def wake(seconds):
                waits.append(seconds)
                if len(waits) == 2:
                    console.closed.set()
            with patch.object(console.cleanup_event, 'wait', side_effect=wake), \
                 patch.object(console.workspace, 'collect_stale', return_value=[]) as sweep, \
                 patch.object(server, 'time') as clock:
                clock.monotonic.side_effect = [0, 0, 0, 240, 240, 240, 300, 300]
                console._cleanup_loop()
            self.assertEqual(waits, [300, 60])
            self.assertEqual(sweep.call_count, 2)

    def test_slow_job_removal_crossing_deadline_sweeps_before_sleep(self):
        with tempfile.TemporaryDirectory() as directory:
            console = self.console(directory)
            console.cleanup_interval = 300
            sweeps = []
            with patch.object(server, 'time') as clock:
                clock.monotonic.return_value = 0
                def wake(seconds):
                    clock.monotonic.return_value = 299
                    console.closed.set()
                def retire(now):
                    if now == 299:
                        clock.monotonic.return_value = 301
                    return []
                with patch.object(console.cleanup_event, 'wait', side_effect=wake), \
                     patch.object(console, '_retire_completed', side_effect=retire), \
                     patch.object(console.workspace, 'collect_stale',
                                  side_effect=lambda: sweeps.append(clock.monotonic()) or []):
                    console._cleanup_loop()
            self.assertEqual(sweeps, [0, 301])

    def test_terminal_states_expire_but_active_queries_do_not(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.console(directory)
            try:
                terminal=[]
                for index,status in enumerate(('succeeded','failed','interrupted')):
                    job=self.job(console,str(index),status)
                    console._set(job,status=status,finished_at=10)
                    self.assertEqual(job['expires_at'],3610)
                    self.assertNotIn('_deadline',json.loads((job['folder']/'query.json').read_text()))
                    terminal.append(job)
                preview=self.job(console,'preview',mode='explain');terminal.append(preview)
                for status in ('queued','planning','running'):self.job(console,status,status)
                before=min(job['_deadline'] for job in terminal)-1
                self.assertEqual(console._retire_completed(before),[])
                self.assertEqual(len(console.jobs),7)
                now=max(job['_deadline'] for job in terminal)
                self.assertEqual(console._retire_completed(now),[])
                self.assertEqual(set(console.jobs),{'queued','planning','running'})
                self.assertTrue(all(not job['folder'].exists() for job in terminal))
            finally:self.stop(console)

    def test_close_joins_snapshot_while_cleaner_reaps_dead_prefix(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.console(directory)
            first=threading.Event();advance=threading.Event();active_joined=threading.Event()
            release=threading.Event();done=threading.Event()
            class Dead:
                def is_alive(self):return False
                def join(self,timeout=None):
                    first.set();advance.wait(5)
            class Active:
                def is_alive(self):return not release.is_set()
                def join(self,timeout=None):
                    active_joined.set();release.wait(5)
            console.query_threads=[Dead(),Active()]
            def close():
                console.close();done.set()
            closer=threading.Thread(target=close)
            try:
                closer.start();self.assertTrue(first.wait(2))
                console._retire_completed(time.monotonic())
                advance.set()
                self.assertTrue(active_joined.wait(2),'close skipped the active suffix after list pruning')
                self.assertFalse(done.is_set())
            finally:
                advance.set();release.set()
                if closer.ident is not None:closer.join(5)
                self.assertFalse(closer.is_alive());console.workspace.remove()

    def test_download_keeps_expired_payload_until_reader_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.console(directory)
            try:
                job=self.job(console)
                with console.result_stream('a') as (header,stream):
                    job['_deadline']=time.monotonic()-1
                    with self.assertRaises(KeyError):console.detail('a')
                    console._retire_completed(time.monotonic())
                    with self.assertRaises(KeyError),console.result_stream('a'):pass
                    self.assertTrue(job['folder'].exists())
                    self.assertEqual(header+b''.join(stream), b'"n"\r\n"1"\r\n')
                self.assertEqual(console.downloads,0)
                console._retire_completed(time.monotonic())
                self.assertFalse(job['folder'].exists());self.assertFalse(console.retiring)
                job=self.job(console,'disconnect')
                with self.assertRaises(BrokenPipeError),console.result_stream('disconnect'):
                    raise BrokenPipeError('client disconnected')
                self.assertEqual(job['_readers'],0)
                self.assertEqual(console.downloads,0)
                self.csv.side_effect=FileNotFoundError('expired query')
                with self.assertRaises(FileNotFoundError),console.result_stream('disconnect'):pass
                self.assertEqual(job['_readers'],0)
                self.assertEqual(console.downloads,0)
            finally:self.stop(console)

    def test_slow_download_open_is_leased_without_holding_query_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.console(directory);job=self.job(console)
            entered=threading.Event();release=threading.Event();received=[];errors=[]
            def open_stream(*args):
                entered.set()
                if not release.wait(5):raise RuntimeError('test open gate deadline')
                yield b'header'
                yield b'row'
            def download():
                try:
                    with console.result_stream('a') as (header,stream):received.append(header+b''.join(stream))
                except Exception as error:errors.append(error)
            reader=threading.Thread(target=download)
            try:
                with patch.object(server,'result_csv',open_stream):
                    reader.start();self.assertTrue(entered.wait(2))
                    with console.lock:job['_deadline']=1
                    console._retire_completed(time.monotonic())
                    self.assertTrue(job['folder'].exists())
                    result=console.submit({'sql':'SELECT 2','mode':'explain'})
                    query=console.query_threads[-1];query.join(2)
                    self.assertFalse(query.is_alive());self.assertEqual(console.jobs[result['id']]['status'],'succeeded')
                    release.set();reader.join(2)
                self.assertFalse(errors);self.assertEqual(received,[b'headerrow'])
                console._retire_completed(time.monotonic());self.assertFalse(job['folder'].exists())
            finally:
                release.set()
                if reader.ident is not None:reader.join(5)
                self.stop(console)

    def test_deletion_failure_is_retried_without_restoring_visibility(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.console(directory)
            try:
                for identity,error in [('busy',PermissionError('busy')),('partial',FileNotFoundError('missing child'))]:
                    job=self.job(console,identity,deadline=1)
                    with patch.object(server.shutil,'rmtree',side_effect=error):
                        self.assertTrue(console._retire_completed(2))
                    self.assertNotIn(identity,console.jobs);self.assertIn(identity,console.retiring)
                    self.assertTrue(job['folder'].exists())
                    self.assertEqual(console._retire_completed(3),[])
                    self.assertFalse(console.retiring)
                gone=self.job(console,'gone',deadline=1)
                server.shutil.rmtree(gone['folder'])
                self.assertEqual(console._retire_completed(2),[])
                self.assertFalse(console.retiring)
            finally:self.stop(console)

    def test_slow_cleanup_does_not_block_sql_completion_or_admission(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.console(directory);entered=threading.Event();release=threading.Event()
            original=retention.shutil.rmtree
            job=self.job(console,deadline=1)
            def remove(path,*args,**kwargs):
                if Path(path)==job['folder']:
                    self.assertEqual(threading.current_thread().name,'console-cleaner-test')
                    entered.set()
                    if not release.wait(5):raise RuntimeError('test deletion gate deadline')
                return original(path,*args,**kwargs)
            try:
                with patch.object(server.shutil,'rmtree',side_effect=remove):
                    self.start(console);self.assertTrue(entered.wait(2))
                    result=console.submit({'sql':'SELECT 1','mode':'execute'})
                    thread=console.query_threads[-1];thread.join(2)
                    self.assertFalse(thread.is_alive())
                    self.assertEqual(console.jobs[result['id']]['status'],'succeeded')
                    self.assertFalse(release.is_set())
                    release.set()
            finally:
                release.set();self.stop(console)

    def test_periodic_sweep_recovers_missed_notifications_and_retries(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.console(directory);job=self.job(console)
            first=threading.Event();removed=threading.Event();failed=threading.Event()
            original=retention.shutil.rmtree
            def remove(path,*args,**kwargs):
                if Path(path)==job['folder']:
                    if not failed.is_set():failed.set();raise PermissionError('retry')
                    original(path,*args,**kwargs);removed.set();return
                return original(path,*args,**kwargs)
            try:
                with patch.object(console.workspace,'collect_stale',side_effect=lambda:(first.set() or [])), \
                        patch.object(server.shutil,'rmtree',side_effect=remove):
                    self.start(console);self.assertTrue(first.wait(2))
                    with console.lock:job['_deadline']=1
                    # Deliberately omit cleanup_event.set().
                    self.assertTrue(removed.wait(2));self.assertTrue(failed.is_set())
            finally:self.stop(console)

    def test_shutdown_keeps_session_lease_for_outstanding_download(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.console(directory);other=SessionWorkspace(directory)
            self.job(console)
            try:
                self.start(console)
                with console.result_stream('a') as (header,stream):
                    console.close()
                    with self.assertRaises(KeyError):console.detail('a')
                    self.assertEqual(other.collect_stale(),[])
                    self.assertTrue(console.root.exists())
                    self.assertEqual(header+b''.join(stream), b'"n"\r\n"1"\r\n')
                console.cleaner.join(3);self.assertFalse(console.cleaner.is_alive())
                self.assertFalse(console.root.exists())
            finally:
                self.stop(console);other.remove()

    def test_restart_collects_only_leased_sessions_and_unpublished_locks(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as foreign:
            base = Path(directory)
            old = SessionWorkspace(base)
            (old.root/'partial.csv').write_text('partial')
            old.lease.close()
            workspace = SessionWorkspace(base)
            orphan = base/('.resident-'+'0'*32+'.lock')
            orphan.touch()
            link = base/('resident-'+'1'*32)
            link.symlink_to(foreign, target_is_directory=True)
            unowned = base/('resident-'+'2'*32)
            unowned.mkdir()
            short = base/'resident-abcdefgh'
            short.mkdir()
            (Path(foreign)/'keep').write_text('data')
            try:
                self.assertEqual(workspace.collect_stale(), [])
                self.assertFalse(old.root.exists())
                self.assertFalse(old.lock_path.exists())
                self.assertFalse(orphan.exists())
                self.assertTrue(link.is_symlink())
                self.assertTrue((Path(foreign)/'keep').exists())
                self.assertTrue(unowned.is_dir())
                self.assertFalse((base/('.'+unowned.name+'.lock')).exists())
                self.assertTrue(short.is_dir())
                self.assertTrue(workspace.root.is_dir())
            finally:
                workspace.remove()

    def test_slow_stale_deletion_does_not_block_new_session_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            workspace=SessionWorkspace(directory);old=SessionWorkspace(directory);old.lease.close()
            entered=threading.Event();release=threading.Event();published=threading.Event();created=[];errors=[]
            original=retention.shutil.rmtree
            def remove(path,*args,**kwargs):
                if Path(path)==old.root:
                    entered.set()
                    if not release.wait(5):raise RuntimeError('stale deletion gate deadline')
                return original(path,*args,**kwargs)
            def publish():
                try:created.append(SessionWorkspace(directory))
                except BaseException as error:errors.append(error)
                finally:published.set()
            def collect():
                try:errors.extend(workspace.collect_stale())
                except BaseException as error:errors.append(error)
            collector=threading.Thread(target=collect)
            publisher=threading.Thread(target=publish)
            try:
                with patch.object(retention.shutil,'rmtree',side_effect=remove):
                    collector.start();self.assertTrue(entered.wait(2))
                    publisher.start();self.assertTrue(published.wait(2))
                    release.set();collector.join(3);publisher.join(3)
                self.assertFalse(errors);self.assertFalse(old.root.exists());self.assertTrue(created[0].root.exists())
            finally:
                release.set()
                if collector.ident is not None:collector.join(5)
                if publisher.ident is not None:publisher.join(5)
                for current in created:current.remove()
                workspace.remove()

    def test_process_lease_prevents_cleanup_until_process_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            code="from retention import SessionWorkspace;import sys;w=SessionWorkspace(sys.argv[1]);print(w.root,flush=True);sys.stdin.readline()"
            child=subprocess.Popen([sys.executable,'-c',code,directory],cwd=ROOT/'modules/application/console',
                                   stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            workspace=None
            try:
                workspace=SessionWorkspace(directory)
                self.assertTrue(select.select([child.stdout],[],[],5)[0])
                old=Path(child.stdout.readline().strip());self.assertTrue(old.is_dir())
                self.assertEqual(workspace.collect_stale(),[]);self.assertTrue(old.is_dir())
                child.terminate();child.wait(5)
                self.assertEqual(workspace.collect_stale(),[]);self.assertFalse(old.exists())
            finally:
                try:
                    if child.poll() is None:
                        child.terminate()
                        try:child.wait(5)
                        except subprocess.TimeoutExpired:child.kill();child.wait(5)
                finally:
                    for stream in (child.stdin,child.stdout,child.stderr):stream.close()
                    if workspace is not None:workspace.remove()
