"""Explicit remote compiler-cache contracts; no cspark engine or SQL build."""
import copy
import json
from pathlib import Path
import time
from types import SimpleNamespace
import unittest
import uuid

from nightly_remote import Deployment, Remote, ResourceLease, compiler_cache_settings, site_config

ROOT = Path(__file__).resolve().parents[1]


class CompilerCacheRemote(unittest.TestCase):
    def test_cross_worktree_hit_and_input_invalidation(self):
        site = copy.deepcopy(site_config())
        self.assertTrue(site.get('compiler_cache'), 'site compiler cache must be enabled')
        site['resources']['control_cpus'] = '0'  # Count only; admission picks an available CPU.
        site['build_memory'] = '512m'
        site['minimum_run_disk'] = '64m'
        site['ports'] = {}
        tag = 'ccache-' + time.strftime('%Y%m%dT%H%M%SZ', time.gmtime()) + '-' + uuid.uuid4().hex[:6]
        out = ROOT / 'runs/compiler-cache-remote' / tag
        out.mkdir(parents=True)
        remote = Remote(site)
        lease = ResourceLease(remote, site, ROOT, tag, True, False, False)
        deployment = None
        evidence = {'status': 'running', 'stages': []}
        try:
            site = lease.acquire(SimpleNamespace(update=lambda message: print(message, flush=True)))
            deployment = Deployment(site, out, tag)
            remote = deployment.remote
            remote.run(['mkdir', deployment.base])
            settings = compiler_cache_settings(site)
            remote.run(['mkdir', '-p', settings['root']])
            evidence.update(image=site['images']['build'], cache=settings['root'])
            source = ('#include "value.hpp"\nextern "C" int printf(const char*, ...);\n'
                      'int main(){printf("' + tag + ':%d\\n", VALUE + OFFSET);}\n')
            for stage, value, offset in [('first', 42, 0), ('second', 42, 0),
                                         ('header-change', 43, 0), ('flags-change', 42, 1)]:
                base = deployment.base + '/' + stage
                remote.run(['mkdir', '-p', base + '/source'])
                local = out / stage
                local.mkdir()
                (local / 'probe.cpp').write_text(source)
                (local / 'value.hpp').write_text('#define VALUE %d\n' % value)
                remote.upload(local / 'probe.cpp', base + '/source/probe.cpp')
                remote.upload(local / 'value.hpp', base + '/source/value.hpp')
                container = deployment.launch(stage, site['images']['build'], ['sleep', 'infinity'],
                    site['resources']['control_cpus'], site['build_memory'],
                    [(base, '/work', False), settings['mount']], settings['environment'], network='none')
                command = ['exec', '-w', '/work/source', container]
                deployment.docker(*command, 'ccache', 'c++', '-O2', '-DOFFSET=' + str(offset),
                                  '-c', '/work/source/probe.cpp', '-o', '/work/source/probe.o')
                deployment.docker(*command, 'c++', 'probe.o', '-o', 'probe')
                actual = deployment.docker(*command, './probe').strip()
                self.assertEqual(actual, tag + ':' + str(value + offset))
                stats = json.loads(deployment.docker(*command, 'ccache', '--print-log-stats', '--format=json'))
                object_sha = deployment.docker(*command, 'sha256sum', 'probe.o').split()[0]
                remote.download(base + '/ccache-stats.log', out / (stage + '-ccache-stats.log'))
                evidence['stages'].append({'name': stage, 'statistics': stats,
                                           'object_sha256': object_sha, 'result': actual})
                hits = stats.get('direct_cache_hit', 0) + stats.get('preprocessed_cache_hit', 0)
                if stage == 'second':
                    self.assertGreaterEqual(hits, 1)
                    self.assertEqual(object_sha, evidence['stages'][0]['object_sha256'])
                else:
                    self.assertEqual(hits, 0)
                    self.assertGreaterEqual(stats.get('cache_miss', 0), 1)
                # The next worktree must hit after this container has gone away.
                deployment.docker('rm', '-f', container)
                deployment.owned.remove(container)
            evidence['status'] = 'passed'
        except Exception as error:
            evidence.update(status='failed', error=str(error))
            raise
        finally:
            if deployment:
                evidence['cleanup_ok'] = deployment.cleanup()
            lease.close()
            if evidence['status'] == 'passed' and not evidence.get('cleanup_ok', False):
                evidence.update(status='failed', error='owned container cleanup failed')
            (out / 'report.json').write_text(json.dumps(evidence, indent=2) + '\n')
            print('Compiler cache evidence: ' + str(out / 'report.json'), flush=True)
            if evidence['status'] == 'failed' and evidence.get('error') == 'owned container cleanup failed':
                self.fail(evidence['error'])
