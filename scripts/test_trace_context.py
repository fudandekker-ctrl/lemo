"""The shared trace decision ABI links from PG C and both C++ toolchains."""
from pathlib import Path
import shutil
import os
import subprocess
import tempfile
import unittest

import build_cache

ROOT = Path(__file__).resolve().parents[1]


class TraceContextAbi(unittest.TestCase):
    def test_c_session_hook_and_cpp17_cpp23_share_thread_scoped_decisions(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            c = root / 'session.c'
            c.write_text('''#include "lemo/common/query_trace.h"
int assign_trace(int value) { return lemo_query_trace_exchange(value); }
int session_trace(void) { return lemo_query_trace_enabled(); }
''')
            cpp = root / 'test.cpp'
            cpp.write_text('''#include "lemo/common/query_trace.h"
#include <cstdlib>
#include <pthread.h>
extern "C" int assign_trace(int);
extern "C" int session_trace(void);
void check(bool ok) { if (!ok) std::abort(); }
void *thread_decision(void *value) {
    const int flag=value ? 1 : 0;
    check(!session_trace());
    check(assign_trace(flag)==-1 && lemo_query_trace_enabled()==flag);
    check(assign_trace(-1)==flag);
    return nullptr;
}
int main() {
    unsetenv("LEMO_QUERY_TRACE_ENABLED");
    unsetenv("CSPARK_QUERY_TRACE_ENABLED");
    unsetenv("LEMO_QUERY_TRACE");
    unsetenv("CSPARK_QUERY_TRACE");
    check(!session_trace());
    check(assign_trace(1)==-1 && lemo_query_trace_enabled());
    pthread_t off,on;
    check(!pthread_create(&off,nullptr,thread_decision,nullptr));
    check(!pthread_create(&on,nullptr,thread_decision,&on));
    check(!pthread_join(off,nullptr) && !pthread_join(on,nullptr) && session_trace());
    check(assign_trace(0)==1 && !session_trace());
    setenv("LEMO_QUERY_TRACE_ENABLED","1",1);
    check(!session_trace());
    check(assign_trace(-1)==0 && session_trace());
    return 0;
}
''')
            cc, cxx = shutil.which('cc'), shutil.which('c++')
            self.assertTrue(cc and cxx, 'C/C++ compilers are required')
            launcher = build_cache.launcher('auto')
            launch = [launcher] if launcher else []
            subprocess.run([*launch, cc, '-std=c11', '-I', str(ROOT / 'modules/foundation/common/include'), '-c', str(c),
                            '-o', str(root / 'session.o')], check=True, capture_output=True)
            modern = os.environ.get('CXX') or ('/opt/homebrew/opt/llvm/bin/clang++'
                if Path('/opt/homebrew/opt/llvm/bin/clang++').exists() else shutil.which('clang++') or cxx)
            for standard, compiler in [('c++17', cxx), ('c++23', modern)]:
                with self.subTest(standard=standard):
                    binary = root / standard
                    subprocess.run([*launch, compiler, '-std=' + standard, '-pthread', '-I', str(ROOT / 'modules/foundation/common/include'),
                                    str(ROOT / 'modules/foundation/common/src/query_trace.cpp'), str(cpp), str(root / 'session.o'),
                                    '-o', str(binary)], check=True, capture_output=True)
                    subprocess.run([str(binary)], check=True, capture_output=True)
