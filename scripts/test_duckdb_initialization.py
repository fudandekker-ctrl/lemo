"""Opt-in standalone constructor measurement; no cspark build or timing threshold."""
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import unittest
import uuid

from test_environment import verify_duckdb

ROOT = Path(__file__).resolve().parents[1]
SOURCE = r'''
#include "duckdb.hpp"
#include "duckdb/main/config.hpp"
#include <chrono>
#include <iostream>
#include <memory>
using Clock = std::chrono::steady_clock;
double ms(Clock::time_point a, Clock::time_point b) {
    return std::chrono::duration<double, std::milli>(b-a).count();
}
int main() {
    std::cout << "version," << duckdb::DuckDB::LibraryVersion() << '\n';
    for (int profile=0; profile<2; ++profile) {
        for (int round=0; round<10; ++round) {
            for (int position=0; position<2; ++position) {
                const bool empty = (round+position)%2;
                const auto begin=Clock::now();
                duckdb::DBConfig config;
                if (profile) {
                    config.SetOptionByName(duckdb::Identifier("enable_external_access"), duckdb::Value::BOOLEAN(false));
                    config.SetOptionByName(duckdb::Identifier("autoload_known_extensions"), duckdb::Value::BOOLEAN(false));
                    config.SetOptionByName(duckdb::Identifier("autoinstall_known_extensions"), duckdb::Value::BOOLEAN(false));
                }
                const auto configured=Clock::now();
                auto database=empty ? duckdb::DuckDB::CreateEmpty(&config)
                                    : duckdb::make_shared_ptr<duckdb::DuckDB>(nullptr, &config);
                const auto opened=Clock::now();
                duckdb::Connection connection(*database);
                const auto connected=Clock::now();
                // Check usability outside the timed region, before normal RAII destruction.
                auto result=connection.Query("SELECT abs(-42)");
                if (result->HasError()) return 1;
                auto chunk=result->Fetch();
                if (!chunk || chunk->size()!=1 || chunk->GetValue(0,0).GetValue<int>()!=42) return 1;
                std::cout << profile << ',' << empty << ',' << round << ','
                          << ms(begin,configured) << ',' << ms(configured,opened) << ','
                          << ms(opened,connected) << ',' << ms(begin,connected) << '\n';
            }
        }
    }
}
'''


class Initialization(unittest.TestCase):
    def test_measure(self):
        dependency = Path(os.environ['CSPARK_INIT_DUCKDB_ROOT']).resolve()
        self.assertTrue(verify_duckdb(ROOT, dependency), 'Pinned DuckDB provenance mismatch')
        output = ROOT / 'runs' / ('duckdb-initialization-' + uuid.uuid4().hex[:12])
        output.mkdir()
        source = output / 'main.cpp'
        source.write_text(SOURCE)
        library = dependency / ('libduckdb.dylib' if platform.system() == 'Darwin' else 'libduckdb.so')
        compiler = shutil.which('clang++') or shutil.which('c++')
        self.assertIsNotNone(compiler)
        command = [compiler, '-std=c++17', '-O2', '-pthread', str(source),
                   '-I' + str(dependency / 'source/src/include'), str(library),
                   '-Wl,-rpath,' + str(dependency), '-o', str(output / 'measure')]
        compiled = subprocess.run(command, capture_output=True, text=True, timeout=120)
        (output / 'compile.log').write_text(compiled.stdout + compiled.stderr)
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        raw = subprocess.check_output([str(output / 'measure')], text=True, timeout=120)
        (output / 'samples.csv').write_text(raw)
        rows = []
        for line in raw.splitlines()[1:]:
            profile, empty, ordinal, config, instance, connection, total = line.split(',')
            rows.append(dict(profile='planning_restrictions' if int(profile) else 'default',
                             mode='CreateEmpty' if int(empty) else 'DuckDB', ordinal=int(ordinal),
                             config_ms=float(config), instance_ms=float(instance),
                             connection_ms=float(connection), total_ms=float(total)))
        summary = []
        for profile in ('default', 'planning_restrictions'):
            for mode in ('DuckDB', 'CreateEmpty'):
                samples = [r for r in rows if r['profile'] == profile and r['mode'] == mode]
                summary.append(dict(profile=profile, mode=mode, count=len(samples),
                                    first_ms=samples[0]['total_ms'],
                                    median_ms={key: statistics.median(r[key] for r in samples)
                                               for key in ('config_ms', 'instance_ms', 'connection_ms', 'total_ms')}))
        report = dict(platform=platform.platform(), library=str(library), compiler=command,
                      version=raw.splitlines()[0], warmup=0, samples=rows, summary=summary,
                      scope='standalone config + instance + connection; excludes query and destruction; no timing assertions')
        (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
        print(json.dumps(dict(output=str(output), summary=summary)), flush=True)
