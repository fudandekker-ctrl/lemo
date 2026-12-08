#!/usr/bin/env python3
"""Build pinned V8 standalone cppgc using its complete GN collector targets.

Called by the managed dependency entry, never a replacement for prepare_dev.
Git commits are content-addressed source checksums; fetched objects are fsck'd.
No gclient hooks, compiler downloads, private libc++ or JS engine are installed.
"""
import argparse
import ast
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess
import sys
import tempfile

from bootstrap_provenance import verify_receipt, write_receipt

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ['scripts/bootstrap_cppgc.py', 'scripts/cppgc-sources.json',
           'scripts/bootstrap_provenance.py']
OUTPUTS = ['include', 'lib', 'cmake', 'licenses', 'cppgc-manifest.json']
# Official option retains each concrete type's Trace/finalizer callbacks so an
# invalid base-offset allocation can be rejected after placement and reclaimed.
COLLECTOR_OPTIONS = {'cppgc_enable_object_names': True, 'use_rtti': True}


def run(command, cwd=None, capture=False, env=None):
    result = subprocess.run(list(map(str, command)), cwd=cwd, env=env, check=True,
                            text=True, stdout=subprocess.PIPE if capture else None)
    return result.stdout.strip() if capture else None


def digest(path):
    value = hashlib.sha256()
    with Path(path).open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            value.update(block)
    return value.hexdigest()


def tool(name):
    found = shutil.which(name)
    if not found:
        raise RuntimeError('cppgc system toolchain missing: ' + name)
    return str(Path(found).absolute())


def identity(root=ROOT, build_type='Release'):
    root = Path(root)
    environment = {name: os.environ.get(name, '') for name in
                   ('SDKROOT', 'MACOSX_DEPLOYMENT_TARGET', 'FORCE_MAC_SDK_MIN', 'CC', 'CXX',
                    'CFLAGS', 'CXXFLAGS', 'CPPFLAGS', 'LDFLAGS')}
    for name in ('CFLAGS', 'CXXFLAGS', 'CPPFLAGS', 'LDFLAGS'):
        if environment[name]:
            raise RuntimeError('cppgc GN recipe does not consume ambient ' + name +
                               '; use an explicitly recorded toolchain configuration')
    if environment['MACOSX_DEPLOYMENT_TARGET']:
        raise RuntimeError('cppgc ambient MACOSX_DEPLOYMENT_TARGET needs an explicit GN deployment-target recipe')
    if environment['FORCE_MAC_SDK_MIN']:
        raise RuntimeError('cppgc does not accept an ambient FORCE_MAC_SDK_MIN override')
    compiler = tool(os.environ.get('CXX', 'clang++'))
    if 'clang' not in run([compiler, '--version'], capture=True).lower():
        raise RuntimeError('Standalone cppgc requires a Clang system toolchain')
    cc = str(Path(compiler).parent / 'clang')
    if environment['CC'] and Path(tool(environment['CC'])).resolve() != Path(cc).resolve():
        raise RuntimeError('cppgc CC must belong to the selected Clang CXX toolchain')
    ar = (str(Path(compiler).parent / 'llvm-ar') if (Path(compiler).parent / 'llvm-ar').is_file()
          else tool('llvm-ar') if shutil.which('llvm-ar') else tool('ar'))
    sdk, platform_tools, runtime = {}, {}, {}
    if sys.platform == 'darwin':
        for name, option in [('path', '--show-sdk-path'), ('version', '--show-sdk-version'),
                             ('build', '--show-sdk-build-version')]:
            sdk[name] = run(['xcrun', option], capture=True)
        sdk['settings_sha256'] = digest(Path(sdk['path']) / 'SDKSettings.json')
        if environment['SDKROOT'] and Path(environment['SDKROOT']).resolve() != Path(sdk['path']).resolve():
            raise RuntimeError('cppgc SDKROOT differs from the selected xcrun SDK')
        for name in ('libtool', 'nm', 'otool', 'clang', 'clang++'):
            path = run(['xcrun', '--find', name], capture=True)
            platform_tools[name] = {'path': path, 'sha256': digest(path)}
        # Apple tools have no common --version protocol: identify their exact
        # executable bytes and the Xcode build which supplied them.
        platform_tools['developer_directory'] = run(['xcode-select', '-p'], capture=True)
        xcode = subprocess.run(['xcodebuild', '-version'], text=True, capture_output=True)
        platform_tools['developer_package_version'] = (xcode.stdout.strip() if xcode.returncode == 0
            else run(['pkgutil', '--pkg-info=com.apple.pkg.CLTools_Executables'], capture=True))
        platform_tools['kind'] = 'xcode' if xcode.returncode == 0 else 'command-line-tools'
        runtime['files'] = {}
        for relative in ('usr/lib/libc++.tbd', 'usr/lib/libc++.1.tbd', 'usr/include/c++/v1/__config',
                         'usr/include/c++/v1/__config_site', 'usr/include/c++/v1/memory'):
            path = Path(sdk['path']) / relative
            if path.is_file():
                runtime['files'][str(path)] = digest(path)
        for relative in ('../include/c++/v1/__config', '../include/c++/v1/memory'):
            path = (Path(compiler).parent / relative).resolve()
            if path.is_file():
                runtime['files'][str(path)] = digest(path)
    if sys.platform.startswith('linux'):
        for required in ('llvm-ar', 'llvm-nm', 'llvm-readelf'):
            if not (Path(compiler).parent / required).is_file():
                raise RuntimeError('cppgc Linux Clang toolchain lacks sibling ' + required)
        library = run([compiler, '-print-file-name=libstdc++.so'], capture=True)
        if not Path(library).is_file():
            raise RuntimeError('cppgc system libstdc++ cannot be identified: ' + library)
        runtime['libstdc++'] = {'path': str(Path(library).resolve()), 'sha256': digest(library)}
        runtime['glibc'] = run(['getconf', 'GNU_LIBC_VERSION'], capture=True)
    return {'version': 1, 'pins': json.loads((root / SOURCES[1]).read_text()),
            'recipe': {name: digest(root / name) for name in SOURCES},
            'build_type': build_type, 'collector_options': dict(COLLECTOR_OPTIONS), 'system': platform.system(),
            'machine': platform.machine(), 'sdk': sdk, 'environment': environment,
            'platform_tools': platform_tools, 'runtime': runtime,
            'toolchain': {name: {'path': path, 'sha256': digest(path),
                                'version': (run([path, '--version'], capture=True) if name != 'ar' or sys.platform != 'darwin'
                                            else run(['xcrun', '--show-sdk-version'], capture=True))}
                          for name, path in [('cxx', compiler), ('cc', cc), ('ar', ar),
                                             ('ninja', tool('ninja'))]}}


def verify_object_names(words, filename, source):
    """Check actual collector compile flags, not just the generated interface."""
    feature = 'CPPGC_SUPPORTS_OBJECT_NAMES'
    enabled = False
    for word in words:
        if word == '-D' + feature or word == '-D' + feature + '=1':
            enabled = True
        elif word == '-U' + feature or word.startswith('-D' + feature + '='):
            raise RuntimeError('cppgc object has conflicting object-names ABI flags: ' + filename)
    # libbase/platform helpers do not consume cppgc GCInfo headers. Record their
    # real flags rather than fabricating a define on unrelated translation units.
    requires_feature = Path(filename).resolve().is_relative_to(Path(source).resolve() / 'src/heap/cppgc')
    if requires_feature and not enabled:
        raise RuntimeError('cppgc object omits concrete-type callback ABI flag: ' + filename)
    return 'enabled' if enabled else 'not-a-cppgc-translation-unit'


def verified(root, destination):
    destination = Path(destination)
    try:
        data = json.loads((destination / 'cppgc-manifest.json').read_text())
        return (not destination.is_symlink() and
                not any(path.is_symlink() for path in destination.rglob('*')) and
                data['identity'] == identity(root, data['identity']['build_type']) and
                all(data['gn_args'].get(key) is value for key, value in COLLECTOR_OPTIONS.items()) and
                'CPPGC_SUPPORTS_OBJECT_NAMES' in data['defines'] and
                verify_receipt(root, destination, SOURCES, OUTPUTS))
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError):
        return False


def checkout(pin, destination, offline):
    """Private source material only. Never modify another checkout's repository."""
    destination = Path(destination)
    if not (destination / '.git').exists():
        if offline:
            raise RuntimeError('Offline cppgc material missing: ' + str(destination))
        destination.mkdir(parents=True, exist_ok=True)
        run(['git', 'init', '--quiet', destination])
        run(['git', '-C', destination, 'remote', 'add', 'origin', pin['url']])
    present = subprocess.run(['git', '-C', str(destination), 'cat-file', '-e', pin['commit'] + '^{commit}'],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
    if not present:
        if offline:
            raise RuntimeError('Offline cppgc commit missing: ' + pin['commit'])
        run(['git', '-C', destination, 'fetch', '--no-tags', '--depth=1', 'origin', pin['commit']])
    run(['git', '-C', destination, 'fsck', '--no-reflogs', '--no-dangling'])
    # The material directory is exclusively owned by this bootstrap recipe.
    run(['git', '-C', destination, 'checkout', '--quiet', '--detach', pin['commit']])
    run(['git', '-C', destination, 'reset', '--hard', '--quiet', pin['commit']])
    if run(['git', '-C', destination, 'rev-parse', 'HEAD'], capture=True) != pin['commit']:
        raise RuntimeError('cppgc source identity mismatch')


def cmake_quote(value):
    return '"' + str(value).replace('\\', '/').replace('"', '\\"') + '"'


def probe_split_threshold(ident, directory):
    """Probe one upstream backend tuning option inside managed preparation.

    A failed compilation is not evidence that this option is unsupported
    unless LLVM explicitly rejects this exact command-line argument.
    identity() and cache lookup remain compile-free.
    """
    option = '-split-threshold-for-reg-with-hint=0'
    command = [ident['toolchain']['cxx']['path'], '-x', 'c++', '-std=c++17',
               '-fPIC', '-mllvm', option, '-c', 'empty.cpp', '-o', 'empty.o']
    with tempfile.TemporaryDirectory(prefix='cppgc-backend-probe-', dir=directory) as temporary:
        location = Path(temporary)
        (location / 'empty.cpp').write_text('// Backend option capability probe; intentionally empty.\n')
        result = subprocess.run(command, cwd=location, text=True, capture_output=True)
        diagnostic = result.stdout + result.stderr
        lines = [line.strip() for line in result.stderr.splitlines() if line.strip()]
        rejected = [line for line in lines if 'Unknown command line argument' in line and
                    ("'" + option + "'" in line or '"' + option + '"' in line)]
        unsupported = (bool(rejected) and not result.stdout.strip() and
                       all(line in rejected or ('LLVM option parsing' in line and
                                               ': Did you mean ' in line) for line in lines))
        if result.returncode == 0:
            if not (location / 'empty.o').is_file():
                raise RuntimeError('cppgc backend capability probe produced no object')
            supported = True
        elif unsupported:
            supported = False
        else:
            raise RuntimeError('cppgc backend capability probe failed for an unclassified reason:\n' + diagnostic)
    return {'option': option, 'supported': supported, 'command': command,
            'returncode': result.returncode,
            'diagnostic_sha256': hashlib.sha256(diagnostic.encode()).hexdigest(),
            'diagnostic': diagnostic,
            'identity_sha256': hashlib.sha256(json.dumps(ident, sort_keys=True).encode()).hexdigest()}


def prepare_gn_history(source, pin, offline):
    """Supply the real history required by GN's official version generator.

    gen.py uses git describe --match initial-commit, not a supplied build
    number. Pin the annotated tag object and its root commit, and require the
    complete ancestry of the already pinned GN HEAD before invoking gen.py.
    """
    shallow = run(['git', '-C', source, 'rev-parse', '--is-shallow-repository'], capture=True)
    if shallow == 'true':
        if offline:
            raise RuntimeError('Offline GN bootstrap requires complete pinned HEAD history')
        run(['git', '-C', source, 'fetch', '--unshallow', '--no-tags',
             'origin', pin['commit']])
    tag_ref = 'refs/tags/' + pin['root_tag']
    present = subprocess.run(['git', '-C', str(source), 'rev-parse', '--verify', tag_ref],
                             text=True, capture_output=True)
    if present.returncode != 0:
        if offline:
            raise RuntimeError('Offline GN bootstrap requires the pinned official initial-commit tag')
        run(['git', '-C', source, 'fetch', '--no-tags', 'origin', tag_ref + ':' + tag_ref])
    if run(['git', '-C', source, 'rev-parse', tag_ref], capture=True) != pin['root_tag_object']:
        raise RuntimeError('GN official initial-commit tag object checksum mismatch')
    if run(['git', '-C', source, 'rev-parse', tag_ref + '^{commit}'], capture=True) != pin['root_commit']:
        raise RuntimeError('GN official initial-commit peeled root mismatch')
    if run(['git', '-C', source, 'rev-list', '--parents', '-n', '1', pin['root_commit']],
           capture=True) != pin['root_commit']:
        raise RuntimeError('Pinned GN initial commit unexpectedly has parents')
    run(['git', '-C', source, 'merge-base', '--is-ancestor', pin['root_commit'], pin['commit']])
    run(['git', '-C', source, 'fsck', '--no-reflogs', '--no-dangling'])
    description = run(['git', '-C', source, 'describe', 'HEAD', '--abbrev=12',
                       '--match', pin['root_tag']], capture=True)
    if not description.startswith(pin['root_tag'] + '-') or not description.endswith('-g' + pin['commit'][:12]):
        raise RuntimeError('GN official commit-position description mismatch: ' + description)
    return description


def generate_gclient_args(source, pin):
    """Generate only the empty argument file declared by pinned V8 DEPS.

    This is gclient's declared output, not a replacement set of guessed build
    settings. In particular build_with_chromium remains owned by the upstream
    build_overrides/build.gni. Do not execute DEPS or invoke gclient hooks.
    """
    deps = source / 'DEPS'
    if digest(deps) != pin['deps_sha256']:
        raise RuntimeError('Pinned V8 DEPS checksum mismatch for gclient arguments')
    declarations = {}
    for node in ast.parse(deps.read_text()).body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in ('gclient_gn_args_file', 'gclient_gn_args'):
                    if target.id in declarations:
                        raise RuntimeError('Duplicate V8 gclient argument declaration')
                    declarations[target.id] = ast.literal_eval(node.value)
    if declarations != {'gclient_gn_args_file': pin['path'], 'gclient_gn_args': []}:
        raise RuntimeError('V8 gclient argument declaration differs from the empty pinned contract')
    target = source / pin['path']
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text('# Generated by lemo bootstrap_cppgc.py from pinned V8 DEPS.\n'
                      '# gclient_gn_args = []; no GN arguments are exported by DEPS.\n')
    return {'path': pin['path'], 'deps_sha256': pin['deps_sha256'],
            'sha256': digest(target), 'arguments': []}


def apply_clt_overlay(source, pin, ident):
    """Adapt the fixed macOS SDK plumbing for a CLT-only static cppgc build.

    Keep Xcode's original discovery branch intact. No Xcode version is
    synthesized: the only former consumer in this closure was a rebuild-key
    macro, replaced by the actual CLT/SDK/toolchain identity fingerprint.
    """
    if ident['system'] != 'Darwin' or ident['platform_tools']['kind'] != 'command-line-tools':
        return None
    sdk_path = Path(ident['sdk']['path'])
    if not sdk_path.is_dir() or tuple(map(int, ident['sdk']['version'].split('.'))) < (10, 15):
        raise RuntimeError('CLT cppgc requires an actual macOS SDK >= 10.15')
    bins = {str(Path(ident['platform_tools'][name]['path']).parent) for name in ('libtool', 'nm', 'otool')}
    if len(bins) != 1:
        raise RuntimeError('CLT archive/inspection tools must share the selected tool directory')
    fingerprint = hashlib.sha256(json.dumps(ident, sort_keys=True).encode()).hexdigest()
    generated = source / pin['facts_path']
    facts = {'lemo_cppgc_clt_sdk_path': str(sdk_path),
             'lemo_cppgc_clt_sdk_version': ident['sdk']['version'],
             'lemo_cppgc_clt_sdk_build': ident['sdk']['build'],
             'lemo_cppgc_clt_sdk_bin_path': bins.pop() + '/',
             'lemo_cppgc_clt_fingerprint': fingerprint}
    generated.write_text('# Generated from verified CLT/SDK identity; no Xcode version fields.\n' +
                         '\n'.join(name + ' = ' + json.dumps(value) for name, value in facts.items()) + '\n')
    sdk = source / pin['sdk_path']
    compiler = source / pin['compiler_path']
    for file, expected in [(sdk, pin['sdk_sha256']), (compiler, pin['compiler_sha256'])]:
        if digest(file) != expected:
            raise RuntimeError('CLT overlay input checksum mismatch: ' + str(file))
    original = sdk.read_text()
    marker = '# The path to the hermetic install of Xcode.'
    if original.count(marker) != 1:
        raise RuntimeError('CLT SDK overlay boundary differs from fixed source')
    prelude, discovery = original.split(marker, 1)
    branch = ('declare_args() {\n  lemo_cppgc_clt = false\n}\n'
              'if (lemo_cppgc_clt) {\n'
              '  assert(current_os == "mac" && target_os == "mac")\n'
              '  assert(!build_with_chromium && !is_official_build)\n'
              '  assert(use_system_xcode && !use_goma && !use_remoteexec && !use_siso)\n'
              '  import("//' + pin['facts_path'] + '")\n'
              '  mac_sdk_path = lemo_cppgc_clt_sdk_path\n'
              '  mac_sdk_version = lemo_cppgc_clt_sdk_version\n'
              '  mac_sdk_build_version = lemo_cppgc_clt_sdk_build\n'
              '  mac_bin_path = lemo_cppgc_clt_sdk_bin_path\n'
              '} else {\n' + marker + discovery + '\n}\n')
    sdk.write_text(prelude + branch)
    macro = '  defines = [ "CR_XCODE_VERSION=$xcode_version" ]'
    original = compiler.read_text()
    if original.count(macro) != 1:
        raise RuntimeError('CLT rebuild-key overlay boundary differs from fixed source')
    compiler.write_text(original.replace(macro,
        '  if (defined(lemo_cppgc_clt) && lemo_cppgc_clt) {\n'
        '    defines = [ "LEMO_CPPGC_CLT_TOOLCHAIN_FINGERPRINT_${lemo_cppgc_clt_fingerprint}" ]\n'
        '  } else {\n' + macro + '\n  }'))
    return {'inputs': {pin['sdk_path']: pin['sdk_sha256'], pin['compiler_path']: pin['compiler_sha256']},
            'outputs': {str(path.relative_to(source)): digest(path) for path in (sdk, compiler, generated)},
            'toolchain_fingerprint': fingerprint, 'facts': facts,
            'scope': 'macos-standalone-static-cppgc-only'}


def install(root, destination, jobs=4, build_type='Release', offline=False, **unused):
    destination = Path(destination).resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    # ABI cache keys have separate preparation locks, but all keys use this
    # one source material tree. Serialize checkout, overlays, GN and export.
    with (destination.parent / '.cppgc-material.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _install_locked(root, destination, jobs, build_type, offline, **unused)


def build_gn(source, ident, environment, jobs):
    generator = source / 'build/gen.py'
    original = generator.read_bytes()
    adapted = original
    if sys.platform == 'darwin':
        sdk_path = Path(ident['sdk']['path'])
        settings = json.loads((sdk_path / 'SDKSettings.json').read_text())
        minimum = settings['SupportedTargets']['macosx']['MinimumDeploymentTarget']
        version = max((10, 9), tuple(int(part) for part in minimum.split('.')))
        target = '.'.join(map(str, version))
        upstream_flag = b"min_mac_version_flag = '-mmacosx-version-min=10.9'"
        if original.count(upstream_flag) != 1:
            raise RuntimeError('GN macOS deployment flag differs from the pinned source')
        adapted = original.replace(
            upstream_flag, f"min_mac_version_flag = '-mmacosx-version-min={target}'".encode())
        environment = dict(environment, SDKROOT=str(sdk_path))
    try:
        if adapted != original:
            generator.write_bytes(adapted)
        run([sys.executable, 'build/gen.py'], cwd=source, env=environment)
        run([ident['toolchain']['ninja']['path'], '-C', 'out', '-j', jobs, 'gn'],
            cwd=source, env=environment)
    finally:
        if adapted != original:
            generator.write_bytes(original)


def _install_locked(root, destination, jobs=4, build_type='Release', offline=False, **unused):
    if unused:
        raise TypeError('Unknown cppgc preparation options: ' + ', '.join(unused))
    root, destination = Path(root).resolve(), Path(destination).resolve()
    if jobs < 1 or build_type not in ('Release', 'Debug', 'RelWithDebInfo'):
        raise ValueError('Invalid cppgc build jobs/type')
    if verified(root, destination):
        return destination
    ident = identity(root, build_type)
    backend_probe = probe_split_threshold(ident, destination.parent)
    pins = ident['pins']
    material = destination.parent / 'cppgc-material'
    source = material / 'v8'
    for pin in pins['sources']:
        checkout(pin, source if pin['path'] == '.' else source / pin['path'], offline)
    gclient_args = generate_gclient_args(source, pins['gclient_args'])
    clt_overlay = apply_clt_overlay(source, pins['clt_overlay'], ident)
    gn_source = material / 'gn'
    checkout(pins['gn'], gn_source, offline)
    gn_description = prepare_gn_history(gn_source, pins['gn'], offline)
    gn = gn_source / 'out/gn'
    environment = dict(os.environ, CXX=ident['toolchain']['cxx']['path'],
                       CC=ident['toolchain']['cc']['path'], AR=ident['toolchain']['ar']['path'])
    build_gn(gn_source, ident, environment, jobs)
    overlay = pins['overlay']
    overlay_path = source / overlay['path']
    original = subprocess.check_output(['git', '-C', str(source / 'build'), 'show',
                                        'HEAD:config/compiler/BUILD.gn']).decode()
    if hashlib.sha256(original.encode()).hexdigest() != overlay['sha256']:
        raise RuntimeError('cppgc C++17 overlay input checksum mismatch')
    adaptations = []
    for replacement in overlay.get('replacements', []):
        if replacement.get('requires_unsupported_split_threshold') and backend_probe['supported']:
            continue
        if original.count(replacement['before']) != 1:
            raise RuntimeError('cppgc compiler adaptation boundary mismatch: ' + replacement['reason'])
        original = original.replace(replacement['before'], replacement['after'])
        adaptations.append(replacement['reason'])
    overlay_path.write_text(overlay['prefix'] + original)
    compiler_overlay = {'input_sha256': overlay['sha256'], 'output_sha256': digest(overlay_path),
                        'language': 'C++17',
                        'adaptations': adaptations, 'backend_probe': backend_probe}
    arch = {'arm64': 'arm64', 'aarch64': 'arm64', 'x86_64': 'x64', 'amd64': 'x64'}.get(platform.machine().lower())
    if not arch:
        raise RuntimeError('Unregistered cppgc target architecture')
    args = {'cppgc_is_standalone': True, 'v8_use_perfetto': False,
            'is_component_build': False, 'is_debug': build_type == 'Debug',
            'target_cpu': arch, 'clang_base_path': str(Path(ident['toolchain']['cxx']['path']).parent.parent),
            'clang_use_chrome_plugins': False, 'use_custom_libcxx': False,
            **COLLECTOR_OPTIONS,
            'v8_enable_i18n_support': False, 'v8_enable_webassembly': False,
            'use_lld': False, 'treat_warnings_as_errors': False,
            'symbol_level': 2 if build_type != 'Release' else 0}
    if sys.platform.startswith('linux'):
        args['use_sysroot'] = False
    if clt_overlay:
        args['lemo_cppgc_clt'] = True
    out = source / 'out/lemo-cppgc'
    out.mkdir(parents=True, exist_ok=True)
    gn_args = '\n'.join(key + ' = ' + json.dumps(value) for key, value in args.items()) + '\n'
    (out / 'args.gn').write_text(gn_args)
    run([gn, 'gen', out, '--root-pattern=//:cppgc', '--fail-on-unused-args'], cwd=source, env=environment)
    graph = json.loads(run([gn, 'desc', out, '*', '--root-pattern=//:cppgc', '--format=json'], cwd=source, capture=True))
    top = next((name for name in graph if name.split('(')[0] == '//:cppgc'), None)
    if not top:
        raise RuntimeError('GN did not describe the standalone collector target')
    closure, pending = set(), [top]
    while pending:
        name = pending.pop()
        if name in closure:
            continue
        if name not in graph:
            raise RuntimeError('Incomplete GN dependency description: ' + name)
        closure.add(name)
        pending.extend(graph[name].get('deps', []))
        pending.extend(graph[name].get('public_deps', []))
    if clt_overlay:
        if any(graph[name].get('type') in ('create_bundle', 'bundle_data', 'shared_library', 'loadable_module')
               for name in closure):
            raise RuntimeError('CLT adapter cannot publish bundles or dynamic collector dependencies')
        if any(str(path).endswith('.swift') for name in closure for path in graph[name].get('sources', [])):
            raise RuntimeError('CLT adapter does not support Swift compilation')
    files, definitions, libraries, frameworks = set(), set(), set(), set()
    for name in closure:
        item = graph[name]
        if item.get('type') in ('shared_library', 'loadable_module'):
            raise RuntimeError('Unexpected shared dependency in cppgc static closure: ' + name)
        files.update(str((source / path[2:]).resolve()) for path in item.get('sources', []) if path.startswith('//'))
        definitions.update(item.get('defines', []))
        libraries.update(item.get('libs', []))
        frameworks.update(item.get('frameworks', []))
    run([ident['toolchain']['ninja']['path'], '-C', out, '-j', jobs, 'cppgc'], cwd=source, env=environment)
    commands = json.loads(run([ident['toolchain']['ninja']['path'], '-C', out, '-t', 'compdb'], capture=True))
    objects, cxx_abi = [], {}
    for entry in commands:
        directory = Path(entry.get('directory', out))
        if not directory.is_absolute():
            directory = out / directory
        filename = str((directory / entry['file']).resolve())
        if filename not in files:
            continue
        words = shlex.split(entry['command'])
        if '-o' not in words:
            continue
        obj = (directory / words[words.index('-o') + 1]).resolve()
        if obj.suffix not in ('.o', '.obj'):
            continue
        if filename.endswith(('.cc', '.cpp', '.cxx', '.mm')):
            if '-std=c++17' not in words:
                raise RuntimeError('cppgc object does not use verified C++17: ' + filename)
            if '-fno-rtti' in words:
                raise RuntimeError('cppgc object disables required RTTI: ' + filename)
            exception_flags = [word for word in words if word in ('-fexceptions', '-fno-exceptions')]
            if not exception_flags or exception_flags[-1] != '-fno-exceptions':
                raise RuntimeError('cppgc object differs from the retained upstream no-exceptions policy: ' + filename)
            object_names = verify_object_names(words, filename, source)
            cxx_abi[str(obj.relative_to(out))] = {
                'rtti': 'explicit-enabled' if '-frtti' in words else 'clang-driver-default-enabled',
                'exceptions': 'explicit-disabled', 'object_names': object_names}
        if '-fPIC' not in words:
            raise RuntimeError('cppgc object is not PIC: ' + filename)
        objects.append(obj)
    objects = sorted(set(objects))
    if not objects or any(not path.is_file() for path in objects):
        raise RuntimeError('Incomplete cppgc object closure')
    with tempfile.TemporaryDirectory(prefix='cppgc-install-', dir=destination.parent) as temporary:
        stage = Path(temporary)
        shutil.copytree(source / 'include', stage / 'include')
        for generated in out.rglob('v8-gn.h'):
            shutil.copy2(generated, stage / 'include/v8-gn.h')
        (stage / 'lib').mkdir()
        # Flatten object names: llvm-ar otherwise silently replaces duplicate
        # basenames when adding the same source from different target configs.
        object_dir = stage / 'objects'
        object_dir.mkdir()
        staged_objects = []
        for index, obj in enumerate(objects):
            target = object_dir / ('%06d.o' % index)
            shutil.copy2(obj, target)
            staged_objects.append(target)
        run([ident['toolchain']['ar']['path'], 'rcs', stage / 'lib/liblemo_cppgc.a', *staged_objects])
        shutil.rmtree(object_dir)
        # Only external feature definitions belong in consuming translation units.
        abi_features = {'CPPGC_SUPPORTS_OBJECT_NAMES', 'CPPGC_CAGED_HEAP',
                        'CPPGC_YOUNG_GENERATION', 'CPPGC_POINTER_COMPRESSION',
                        'CPPGC_2GB_CAGE', 'CPPGC_ENABLE_LARGER_CAGE',
                        'CPPGC_SLIM_WRITE_BARRIER', 'V8_GN_HEADER'}
        public_defines = sorted(value for value in definitions if value in abi_features)
        if 'CPPGC_SUPPORTS_OBJECT_NAMES' not in public_defines:
            raise RuntimeError('cppgc GN graph omits required concrete-type callback ABI definition')
        if any('/' in value or value.startswith('-') for value in libraries):
            raise RuntimeError('Non-system cppgc link item requires explicit packaging: ' + repr(libraries))
        (stage / 'cmake').mkdir()
        config = ['# Generated from the pinned GN standalone collector closure.',
                  'if(NOT TARGET lemo_cppgc)',
                  '  add_library(lemo_cppgc STATIC IMPORTED GLOBAL)',
                  '  get_filename_component(_lemo_cppgc_root "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)',
                  '  set_target_properties(lemo_cppgc PROPERTIES',
                  '    IMPORTED_LOCATION "${_lemo_cppgc_root}/lib/liblemo_cppgc.a"',
                  '    INTERFACE_INCLUDE_DIRECTORIES "${_lemo_cppgc_root}/include"',
                  '    INTERFACE_COMPILE_DEFINITIONS ' + cmake_quote(';'.join(public_defines)),
                  '    INTERFACE_LINK_LIBRARIES ' + cmake_quote(';'.join(sorted(libraries))) + ')']
        for framework in sorted(frameworks):
            if not framework.removesuffix('.framework').isalnum():
                raise RuntimeError('Unexpected framework name: ' + framework)
            config.append('  target_link_options(lemo_cppgc INTERFACE ' + cmake_quote('SHELL:-framework ' + framework.removesuffix('.framework')) + ')')
        config.extend(['endif()', ''])
        (stage / 'cmake/lemo-cppgc-config.cmake').write_text('\n'.join(config))
        (stage / 'licenses').mkdir()
        for base, label in ([(source if pin['path'] == '.' else source / pin['path'],
                             'v8' if pin['path'] == '.' else pin['path'].replace('/', '-'))
                            for pin in pins['sources']] + [(gn_source, 'gn')]):
            for license_file in base.glob('LICENSE*'):
                if license_file.is_file():
                    shutil.copy2(license_file, stage / 'licenses' / (label + '-' + license_file.name))
        manifest = {'identity': ident, 'gn_args': args, 'gn_root_patterns': ['//:cppgc'],
                    'targets': sorted(closure),
                    'cxx_abi': {'requested_rtti': True, 'requested_object_names': True,
                                'gc_info': 'per-concrete-type callbacks; official object-names option disables GCInfo folding',
                                'objects': cxx_abi,
                                'exception_boundary': 'GC construction, Trace and finalization must not throw; collector retains upstream -fno-exceptions'},
                    'objects': {str(obj.relative_to(out)): digest(obj) for obj in objects},
                    'defines': public_defines, 'libraries': sorted(libraries), 'frameworks': sorted(frameworks),
                    'gn_binary_sha256': digest(gn), 'gn_commit_description': gn_description,
                    'gn_version_header_sha256': digest(gn_source / 'out/last_commit_position.h'),
                    'generated_gclient_args': gclient_args, 'clt_overlay': clt_overlay,
                    'compiler_overlay': compiler_overlay}
        (stage / 'cppgc-manifest.json').write_text(json.dumps(manifest, indent=2, sort_keys=True) + '\n')
        write_receipt(root, stage, SOURCES, OUTPUTS)
        if destination.exists():
            raise RuntimeError('Refusing to overwrite unverified cppgc installation: ' + str(destination))
        shutil.copytree(stage, destination)
    if not verified(root, destination):
        raise RuntimeError('Installed cppgc provenance mismatch')
    return destination


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--destination', type=Path, required=True)
    parser.add_argument('--jobs', type=int, default=4)
    parser.add_argument('--build-type', default='Release', choices=['Release', 'Debug', 'RelWithDebInfo'])
    parser.add_argument('--offline', action='store_true')
    parser.add_argument('--check-only', action='store_true')
    args = parser.parse_args()
    if args.check_only:
        if not verified(ROOT, args.destination):
            raise SystemExit('cppgc provenance/toolchain mismatch')
    else:
        install(ROOT, args.destination, args.jobs, args.build_type, args.offline)


if __name__ == '__main__':
    main()
