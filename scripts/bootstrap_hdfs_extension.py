"""Pinned HDFS extension writer bridge; called only by the managed runner."""
import argparse
import concurrent.futures
import re
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tarfile
import time
import urllib.error
import urllib.request
from bootstrap_provenance import fingerprint
from repository_downloads import copy_archive, archive as repository_archive, manifest as downloads_manifest

REF = '3fb20ef426a65b78c620ba79a8c23da6d8d45bc2'
ARCHIVE_SHA = '3984c124338c09e50378c593f753ecbaf145e85f9042507e5f0301173ed3f88e'
SOURCES = ['scripts/bootstrap_hdfs_extension.py', 'patches/hdfs-extension']
RUST_VERSION = '1.88.0'
RUST = {
 ('Darwin','arm64'): ('aarch64-apple-darwin', ['71c08c8fab9b7a9cd13b6119886d50ce48efa8261d08e1fd328ed3ee1c84e2e0','249f4cacd3fac1f718af19373c73e9d3b9a595965972d8b1f3947c578110f520','532be07511af557cb67f33bfc77044a787363ab281b963752542bc837ce90e96']),
 ('Linux','x86_64'): ('x86_64-unknown-linux-gnu', ['856962610ee821648cee32e3d6abac667af7bb7ea6ec6f3d184cc31e66044f6b','b049fd57fce274d10013e2cf0e05f215f68f6580865abc52178f66ae9bf43fd8','36d7eacf46bd5199cb433e49a9ed9c9b380d82f8a0ebc05e89b43b51c070c955'])}

def range_download(url, temporary, workers=4):
    # Large toolchain transfers are slow on the remote site's single stream.
    # Every assembled archive still passes its fixed whole-file SHA256 below.
    request=urllib.request.Request(url,headers={'Range':'bytes=0-0'})
    with urllib.request.urlopen(request,timeout=30) as response:
        header=response.headers.get('Content-Range','')
        matched=re.fullmatch(r'bytes 0-0/(\d+)',header)
        if response.status!=206 or not matched:return False
        size=int(matched[1]);response.read(1)
    if not 0<size<=512*1024*1024:raise RuntimeError('unexpected toolchain archive size')
    chunk=2*1024*1024;parts=temporary.with_name(temporary.name+'.parts');parts.mkdir(exist_ok=True)
    if temporary.is_file():
        with temporary.open('rb') as existing:
            for index in range(size//chunk):
                data=existing.read(chunk)
                if len(data)!=chunk:break
                part=parts/str(index)
                if not part.exists():part.write_bytes(data)
    def fetch(index):
        start=index*chunk;end=min(size,start+chunk)-1;part=parts/str(index)
        if part.is_file() and part.stat().st_size==end-start+1:return part
        request=urllib.request.Request(url,headers={'Range':f'bytes={start}-{end}'})
        with urllib.request.urlopen(request,timeout=120) as response:
            if response.status!=206 or response.headers.get('Content-Range')!=f'bytes {start}-{end}/{size}':
                raise RuntimeError('toolchain range response differs')
            data=response.read(end-start+2)
        if len(data)!=end-start+1:raise OSError('short toolchain archive range')
        part.write_bytes(data);return part
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        completed=list(pool.map(fetch,range((size+chunk-1)//chunk)))
    with temporary.open('wb') as output:
        for part in completed:
            with part.open('rb') as source:shutil.copyfileobj(source,output)
    return True

def download(url, path, sha):
    if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != sha:
        if copy_archive(Path(__file__).resolve().parents[1], path.name, sha, path):
            return
        tmp=path.with_suffix('.download')
        for attempt in range(4):
            try:
                ranged=url.startswith('https://static.rust-lang.org/dist/') and range_download(url,tmp)
                if not ranged:
                    with urllib.request.urlopen(url,timeout=120) as src, tmp.open('wb') as out:shutil.copyfileobj(src,out)
                # A short HTTP body may end without a transport exception.
                # Retry it, while keeping the fixed digest as the publish gate.
                if hashlib.sha256(tmp.read_bytes()).hexdigest()!=sha:
                    raise OSError('archive checksum mismatch: '+path.name)
                break
            except (urllib.error.URLError, OSError):
                if attempt==3:raise
                print('Retrying fixed archive',path.name,'attempt',attempt+2,flush=True)
                time.sleep(attempt+1)
        tmp.replace(path)
        parts=tmp.with_name(tmp.name+'.parts')
        if parts.is_dir():shutil.rmtree(parts)

def extract(archive, parent):
    with tarfile.open(archive) as source:
        for member in source.getmembers():
            target=(parent/member.name).resolve()
            if not target.is_relative_to(parent.resolve()):raise RuntimeError('unsafe archive member')
        source.extractall(parent)

EVIDENCE = 'share/hdfs-writer'
OUTPUTS = ['lib/libhdfs_bridge.a', 'bin/hdfs-writer-contract', EVIDENCE]


def stage_evidence(source, destination, packages):
    # Read only top-level notices from the exact archives verified by download().
    # A reused vendor tree may contain other versions or incomplete extractions.
    evidence = destination / EVIDENCE
    if evidence.parent.is_symlink() or evidence.is_symlink():
        raise RuntimeError('HDFS writer evidence path uses a symlink')
    if evidence.exists():
        shutil.rmtree(evidence)
    evidence.mkdir(parents=True)
    shutil.copy2(source.parent / 'LICENSE', evidence / 'LICENSE')
    shutil.copy2(source / 'Cargo.lock', evidence / 'Cargo.lock')
    for package in packages:
        name = package['name'] + '-' + package['version']
        with tarfile.open(destination / 'crates' / (name + '.crate')) as archive:
            for member in archive:
                path = Path(member.name)
                if (member.isfile() and path.parent == Path(name)
                        and path.name.upper().startswith(('LICENSE', 'COPYING', 'NOTICE'))):
                    target = evidence / 'licenses' / name / path.name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with archive.extractfile(member) as src, target.open('wb') as out:
                        shutil.copyfileobj(src, out)
    if not (evidence / 'licenses').is_dir():
        raise RuntimeError('HDFS writer dependency licenses missing')


def verified(root, destination):
    try:
        receipt = json.loads((destination / 'receipt.json').read_text())
        evidence = destination / EVIDENCE
        return (receipt['source'] == fingerprint(root, SOURCES) and receipt['upstream'] == REF
                and receipt['platform'] == [platform.system(), platform.machine()]
                and (evidence / 'LICENSE').is_file() and (evidence / 'Cargo.lock').is_file()
                and any(p.is_file() for p in (evidence / 'licenses').glob('*/*'))
                and not evidence.parent.is_symlink() and not evidence.is_symlink()
                and not any(p.is_symlink() for p in evidence.rglob('*'))
                and (destination / 'lib/libhdfs_bridge.a').is_file()
                and (destination / 'bin/hdfs-writer-contract').is_file()
                and os.access(destination / 'bin/hdfs-writer-contract', os.X_OK)
                and receipt['outputs'] == fingerprint(destination, OUTPUTS))
    except (OSError, KeyError, TypeError, ValueError):
        return False


def vendor_registry(source, destination, jobs):
    # Cargo's TLS/index transport can stall on the supported macOS host. Use
    # the lockfile's exact official archives/checksums; no version resolution.
    packages=[]
    for block in (source/'Cargo.lock').read_text().split('[[package]]')[1:]:
        if 'source = "registry+' not in block:continue
        fields={key:re.search(r'^'+key+r' = "([^"\n]+)"',block,re.M).group(1) for key in ('name','version','checksum')}
        packages.append(fields)
    vendor=destination/'vendor';vendor.mkdir(exist_ok=True)
    archives=destination/'crates';archives.mkdir(exist_ok=True)
    def prepare(package):
        name=package['name']+'-'+package['version'];target=vendor/name
        archive=archives/(name+'.crate')
        download('https://static.crates.io/crates/'+package['name']+'/'+archive.name,archive,package['checksum'])
        if not (target/'.cargo-checksum.json').exists():
            extract(archive,vendor)
            files={str(path.relative_to(target)):hashlib.sha256(path.read_bytes()).hexdigest() for path in target.rglob('*') if path.is_file() and path.name!='.cargo-checksum.json'}
            (target/'.cargo-checksum.json').write_text(json.dumps({'files':files,'package':package['checksum']}))
    with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
        for i,_ in enumerate(pool.map(prepare,packages),1):
            if i%32==0 or i==len(packages):print('Verified registry archives',i,'/',len(packages),flush=True)
    stage_evidence(source, destination, packages)
    cargo_home=destination/'cargo-home';cargo_home.mkdir(exist_ok=True)
    (cargo_home/'config.toml').write_text('[source.crates-io]\nreplace-with = "pinned-vendor"\n[source.pinned-vendor]\ndirectory = '+json.dumps(str(vendor))+'\n')

def prevent_create_replay(destination):
    # A reconnect currently assigns a fresh call ID. Replaying CREATE can
    # leave a late server-side create after a later successful file was deleted.
    # Keep metadata/read retries, but send this non-idempotent operation once.
    matches=list((destination/'cargo-home/git/checkouts').glob('*/8f0f658*/rust/src/hdfs/proxy.rs'))
    if len(matches)!=1:raise RuntimeError('cannot locate pinned native HDFS RPC source')
    path=matches[0]
    if not path.resolve().is_relative_to(destination.resolve()):raise RuntimeError('native HDFS source escapes private Cargo cache')
    checkout=path.parents[3]
    commit=subprocess.check_output(['git','rev-parse','HEAD'],cwd=checkout,text=True).strip()
    if commit!='8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72':raise RuntimeError('native HDFS Git revision mismatch')
    original=subprocess.check_output(['git','show',commit+':rust/src/hdfs/proxy.rs'],cwd=checkout,text=True)
    replacements={
      'Err(HdfsError::IOError(ref e)) if attempt == 0 => {':
      'Err(HdfsError::IOError(ref e)) if attempt == 0 && method_name != "create" => {',
      'Err(_) if attempts >= self.proxy_connections.len() - 1 => return result,':
      'Err(_) if method_name == "create" || attempts >= self.proxy_connections.len() - 1 => return result,'}
    patched=original
    for before,after in replacements.items():
        if patched.count(before)!=1:raise RuntimeError('native HDFS retry patch context differs')
        patched=patched.replace(before,after)
    if path.read_text() not in (original,patched):raise RuntimeError('native HDFS source has unrecognized modifications')
    path.write_text(patched)
    return hashlib.sha256(patched.encode()).hexdigest()

def apply_native_drain_patch(root, destination):
    paths=list((destination/'cargo-home/git/checkouts').glob('*/8f0f658*/rust/src/file.rs'))
    if len(paths)!=1:raise RuntimeError('cannot locate native HDFS lifecycle source')
    checkout=paths[0].parents[2]
    if not checkout.resolve().is_relative_to(destination.resolve()):raise RuntimeError('native HDFS lifecycle source escapes private cache')
    patch=root/'patches/hdfs-extension/native-drain.patch'
    # Apply against an isolated reconstruction of the exact upstream files, then
    # accept only upstream or this exact patched content in the private cache.
    import tempfile
    with tempfile.TemporaryDirectory(dir=destination) as temporary:
        staging=Path(temporary)
        for name in ('rust/src/file.rs','rust/src/hdfs/block_writer.rs'):
            target=staging/name;target.parent.mkdir(parents=True,exist_ok=True)
            original=subprocess.check_output(['git','show','8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72:'+name],cwd=checkout)
            target.write_bytes(original)
        subprocess.run(['git','apply','--unsafe-paths',str(patch.resolve())],cwd=staging,check=True)
        for name in ('rust/src/file.rs','rust/src/hdfs/block_writer.rs'):
            target=checkout/name;patched=(staging/name).read_bytes()
            original=subprocess.check_output(['git','show','8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72:'+name],cwd=checkout)
            if not target.resolve().is_relative_to(destination.resolve()):raise RuntimeError('native lifecycle source escapes private cache')
            previous = (name == 'rust/src/file.rs' and hashlib.sha256(target.read_bytes()).hexdigest() ==
                        'b0b6bd7758dbb71d3a50889b9515a68f12926c905c8c4be89cd0fdf9e025c957')
            if not target.resolve().is_relative_to(destination.resolve()) or (target.read_bytes() not in (original,patched) and not previous):
                raise RuntimeError('native lifecycle source differs from pinned patch')
            target.write_bytes(patched)
    helper=checkout/'rust/src/lemo_complete_retry.rs'
    if not helper.resolve().is_relative_to(destination.resolve()):raise RuntimeError('native completion helper escapes private cache')
    helper.write_bytes((root/'patches/hdfs-extension/complete_retry.rs').read_bytes())
    return checkout

def require_native_rebuild(output):
    messages=[json.loads(line) for line in output.splitlines() if line.startswith('{')]
    if not any(m.get('reason')=='compiler-artifact' and m.get('target',{}).get('name')=='hdfs_native' and not m.get('fresh',True) for m in messages):
        raise RuntimeError('patched native HDFS package was not rebuilt')

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--destination',type=Path,required=True);parser.add_argument('--jobs',type=int,default=4);parser.add_argument('--git-bundle',type=Path);args=parser.parse_args()
    root=Path(__file__).resolve().parents[1];d=args.destination.resolve()
    if not d.is_relative_to(root):raise RuntimeError('HDFS writer preparation must stay in this checkout')
    if verified(root,d):return
    recipe=fingerprint(root,SOURCES);d.mkdir(parents=True,exist_ok=True)
    triple,pins=RUST[(platform.system(),platform.machine())];tool=d/'rust'
    if not (tool/'complete.json').exists():
        for component,sha in zip(('cargo','rustc','rust-std'),pins):
            name=f'{component}-{RUST_VERSION}-{triple}';archive=d/(name+'.tar.xz')
            download('https://static.rust-lang.org/dist/'+archive.name,archive,sha)
            extract(archive,d)
            subprocess.run(['sh',str(d/name/'install.sh'),'--prefix='+str(tool),'--disable-ldconfig'],check=True)
        (tool/'complete.json').write_text(json.dumps({'version':RUST_VERSION,'target':triple}))
    archive=d/'hdfs-extension.tar.gz';download('https://codeload.github.com/casperhart/duckdb-hdfs/tar.gz/'+REF,archive,ARCHIVE_SHA);extract(archive,d)
    source=d/('duckdb-hdfs-'+REF)/'hdfs-bridge'
    shutil.copy2(root/'patches/hdfs-extension/lemo_writer.rs',source/'src/lemo_writer.rs')
    client=source/'src/client.rs';client.write_text(client.read_text().replace('.new_multi_thread()', '.new_multi_thread()').replace('Builder::new_multi_thread()\n', 'Builder::new_multi_thread()\n        .worker_threads(2)\n')+'\ninclude!("lemo_writer.rs");\n')
    vendor_registry(source,d,args.jobs)
    env=dict(os.environ,PATH=str(tool/'bin')+os.pathsep+os.environ.get('PATH',''),CARGO_NET_GIT_FETCH_WITH_CLI='true',CARGO_HTTP_MULTIPLEXING='false',CARGO_HTTP_TIMEOUT='60',CARGO_REGISTRIES_CRATES_IO_PROTOCOL='sparse',CARGO_HOME=str(d/'cargo-home'),CARGO_TARGET_DIR=str(d/'target'))
    if downloads_manifest(root) is not None:
        env['CARGO_NET_OFFLINE'] = 'true'
        if not args.git_bundle:
            args.git_bundle = repository_archive(root, 'hdfs-native-8f0f6588.bundle')
    if args.git_bundle:
        bundle=args.git_bundle.resolve()
        cache=d/'cargo-home/git/db/hdfs-native-d7b24d967ff62632'
        if not cache.resolve().is_relative_to(d.resolve()):raise RuntimeError('native Git cache escapes private destination')
        cache.mkdir(parents=True,exist_ok=True)
        subprocess.run(['git','init','--bare',str(cache)],check=True,stdout=subprocess.DEVNULL)
        subprocess.run(['git','bundle','verify',str(bundle)],cwd=cache,check=True)
        revision='8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72'
        subprocess.run(['git','fetch',str(bundle),revision+':refs/commit/'+revision],cwd=cache,check=True)
        if subprocess.check_output(['git','rev-parse','refs/commit/'+revision],cwd=cache,text=True).strip()!=revision:
            raise RuntimeError('native Git bundle revision mismatch')
    for attempt in range(4):
        fetched=subprocess.run([str(tool/'bin/cargo'),'fetch','--locked','--manifest-path',str(source/'Cargo.toml')],env=env)
        if fetched.returncode==0:break
        if attempt==3:raise RuntimeError('fixed native Git dependency fetch failed')
        time.sleep(attempt+1)
    proxy_sha=prevent_create_replay(d)
    native=apply_native_drain_patch(root,d)
    block=(native/'rust/src/hdfs/block_writer.rs').read_text()
    first=block.index('    async fn abort_and_join(self) {')
    last=block.index('    async fn drain_queue',first)
    contract=(root/'patches/hdfs-extension/pipeline_contract.rs').read_text().replace('// LEMO_EXACT_PIPELINE_METHODS',block[first:last])
    native_file=(native/'rust/src/file.rs').read_text()
    constants='\n'.join(line for line in native_file.splitlines() if line.startswith(('const COMPLETE_RETRY_DELAY_MS:', 'const COMPLETE_RETRIES:')))
    contract=contract.replace('// LEMO_EXACT_COMPLETE_METHODS', constants+'\n'+(native/'rust/src/lemo_complete_retry.rs').read_text())
    (source/'src/lemo_pipeline_contract.rs').write_text(contract)
    manifest=source/'Cargo.toml'
    manifest.write_text(manifest.read_text().replace('"io-util", "time", "macros"', '"io-util", "time", "macros", "test-util"'))
    with (source/'src/lib.rs').open('a') as output:output.write('\n#[cfg(test)] mod lemo_pipeline_contract;\n')
    # Git dependencies are otherwise treated as immutable by Cargo. Force the
    # patched package to rebuild; retain all other verified package artifacts.
    subprocess.run([str(tool/'bin/cargo'),'clean','--release','--package','hdfs-native','--manifest-path',str(source/'Cargo.toml'),'--locked'],env=env,check=True)
    built=subprocess.run([str(tool/'bin/cargo'),'build','--release','--locked','--message-format=json','--manifest-path',str(source/'Cargo.toml'),'--jobs',str(args.jobs)],env=env,text=True,stdout=subprocess.PIPE)
    (d/'cargo-build.jsonl').write_text(built.stdout)
    if built.returncode:
        print(built.stdout[-12000:],flush=True)
        raise RuntimeError('native HDFS bridge build failed; inspect cargo-build.jsonl')
    require_native_rebuild(built.stdout)
    if fingerprint(root,SOURCES)!=recipe:raise RuntimeError('HDFS writer recipe changed during build')
    test_build=subprocess.run([str(tool/'bin/cargo'),'test','--release','--locked','--no-run','--message-format=json','--manifest-path',str(source/'Cargo.toml'),'--jobs',str(args.jobs)],env=env,text=True,stdout=subprocess.PIPE,check=True)
    tests=[json.loads(line) for line in test_build.stdout.splitlines() if line.startswith('{')]
    executable=next(m['executable'] for m in tests if m.get('reason')=='compiler-artifact' and m.get('profile',{}).get('test') and m.get('executable'))
    (d/'bin').mkdir(exist_ok=True);shutil.copy2(executable,d/'bin/hdfs-writer-contract')
    (d/'lib').mkdir(exist_ok=True);shutil.copy2(d/'target/release/libhdfs_bridge.a',d/'lib/libhdfs_bridge.a')
    (d/'receipt.json').write_text(json.dumps({'source':recipe,'upstream':REF,'platform':[platform.system(),platform.machine()],'outputs':fingerprint(d,OUTPUTS),'rust':RUST_VERSION,'create_replay':False,'proxy_sha256':proxy_sha,'native_drain_patch':fingerprint(root,['patches/hdfs-extension/native-drain.patch']),'hdfs_native':'8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72'},indent=2))
if __name__=='__main__':main()
