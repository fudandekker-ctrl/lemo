"""Read-only host observations around selected SQL traces; no workload lifecycle."""
import json
import re
import shlex
import subprocess

# Compatible with the pinned site's Python 2 host runtime. Never emits cmdlines.
COLLECTOR = r'''
import glob,json,os,select,sys,time

def read(path):
    try:
        with open(path) as f:return f.read()
    except IOError:return None

def sample():
    procs=[]
    for path in glob.glob('/proc/[0-9]*/comm'):
        name=read(path)
        if not name or name.strip() not in ('cspark','java'):continue
        base=path.rsplit('/',1)[0]
        if name.strip()=='java' and 'DataNode' not in (read(base+'/cmdline') or ''):continue
        stat=read(base+'/stat')
        if not stat:continue
        fields=stat[stat.rfind(')')+2:].split()
        procs.append(dict(pid=int(base.split('/')[-1]),name=name.strip(),utime=int(fields[11]),stime=int(fields[12]),threads=int(fields[17]),starttime=int(fields[19]),rss_pages=int(fields[21]),io=read(base+'/io'),cgroup=read(base+'/cgroup')))
    speeds={}
    for path in glob.glob('/sys/class/net/*/speed'):speeds[path.split('/')[-2]]=read(path)
    return dict(epoch=time.time(),uptime=read('/proc/uptime'),stat=read('/proc/stat'),diskstats=read('/proc/diskstats'),netdev=read('/proc/net/dev'),meminfo=read('/proc/meminfo'),processes=procs,nic_speed_mbps=speeds,clock_ticks=os.sysconf('SC_CLK_TCK'),page_size=os.sysconf('SC_PAGE_SIZE'))

for unused in range(900):
    print(json.dumps(sample()));sys.stdout.flush()
    if select.select([sys.stdin],[],[],0.5)[0]:break
'''


class ResourceSampling:
    def __init__(self, site, directory):
        self.site, self.directory = site, directory
        self.running = []
        self.status = []

    def __enter__(self):
        from nightly_remote import Remote
        hosts = {self.site['host']}
        hdfs = self.site.get('hdfs_dataset')
        if hdfs:
            try:
                report = Remote(self.site).run(['env', 'JAVA_HOME='+self.site['java'],
                    'HADOOP_CONF_DIR='+hdfs['conf'], hdfs['hadoop']+'/bin/hdfs', 'dfsadmin', '-report'])
                hosts.update(re.findall(r'^Name: ([0-9.]+):', report, re.M))
            except Exception as error:
                self.status.append({'discovery_error': str(error)})
        for host in sorted(hosts):
            entry = {'host': host}
            self.status.append(entry)
            try:
                remote = Remote(dict(self.site, host=host))
                stdout = (self.directory / ('resources-'+host+'.jsonl')).open('w')
                stderr = (self.directory / ('resources-'+host+'.stderr')).open('w')
                process = subprocess.Popen([*remote.prefix, 'ssh', *remote.options, remote.target,
                    shlex.join(['python', '-u', '-c', COLLECTOR])], stdin=subprocess.PIPE,
                    stdout=stdout, stderr=stderr, env=remote.environment)
                self.running.append((process, stdout, stderr, entry))
            except Exception as error:
                entry['error'] = str(error)
        return self

    def __exit__(self, *unused):
        for process, stdout, stderr, entry in self.running:
            process.stdin.close()
            try:
                entry['exit_code'] = process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.terminate()
                entry['exit_code'] = process.wait(timeout=10)
            stdout.close()
            stderr.close()
        (self.directory / 'resource-sampling.json').write_text(json.dumps(self.status, indent=2)+'\n')
