#!/usr/bin/env python3
"""Optional, checkout-owned Hadoop 3.4.2 C++ client and contract fixtures."""
import argparse,hashlib,json,os,platform,re,shutil,subprocess,tarfile,urllib.request,zipfile
from pathlib import Path
from bootstrap_provenance import fingerprint
from repository_downloads import copy_archive
ROOT=Path(__file__).resolve().parents[1]
VERSION='3.4.2'
PINS={
 'hadoop.tar.gz':('https://codeload.github.com/apache/hadoop/tar.gz/refs/tags/rel/release-3.4.2','7877b9879c9a4e279da6cb52dc9641863a72273a11174e1b82ada78c792f31d8'),
 'googletest.zip':('https://codeload.github.com/google/googletest/zip/703bd9caab50b139428cea1aaff9974ebee5742e','2db427be8b258ad401177c411c2a7c2f6bc78548a04f1a23576cc62616d9cd38'),
 'boost.tar.bz2':('https://archives.boost.io/release/1.84.0/source/boost_1_84_0.tar.bz2','cc4b893acf645c9d4b698e9a0f08ca8846aa5d6c68275c14c3e7949c24109454'),
}
SOURCES=['scripts/bootstrap_hdfspp.py','scripts/bootstrap_provenance.py','modules/storage/files/tests/hdfspp_connect_contract.cpp','patches/hdfspp']
def write_changed(path,text):
 if not path.exists() or path.read_text()!=text:path.write_text(text)
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def verified(root,destination,grpc_prefix=None,compiler=None):
 try:
  d=Path(destination);r=json.loads((d/'receipt.json').read_text())
  required={'install/lib/libhdfspp_static.a','install/include/hdfspp/hdfspp.h'}
  if compiler is None:
   required.update({'install/bin/cspark_hdfspp_'+name for name in ['rpc','reader','connect']})
   required.add('install/python/datatransfer_pb2.py')
  return required <= set(r.get('outputs',{})) and r.get('platform')==[platform.system(),platform.machine()] and (grpc_prefix is None or r.get('grpc_prefix')==str(grpc_prefix)) and (compiler is None or r.get('compiler') == [str(compiler), sha(compiler)]) and r['source_sha256']==fingerprint(root,SOURCES) and r.get('boost_sha256')==fingerprint(d,['boost/include','boost/lib']) and bool(r.get('outputs')) and all((d/n).is_file() and sha(d/n)==h for n,h in r['outputs'].items())
 except (OSError,ValueError,KeyError):return False
def run(*args,**kw):subprocess.run(list(map(str,args)),check=True,**kw)
def download(url,path,pin):
 if not path.exists():copy_archive(ROOT,path.name,pin,path)
 if path.exists() and sha(path)!=pin:raise RuntimeError('preserving mismatched archive: '+str(path))
 if not path.exists():
  temporary=path.with_suffix('.partial')
  with urllib.request.urlopen(url,timeout=120) as src,temporary.open('wb') as out:shutil.copyfileobj(src,out)
  if sha(temporary)!=pin:raise RuntimeError('download checksum mismatch: '+str(path))
  temporary.replace(path)
def extract(archive,destination):
 with tarfile.open(archive) as src:
  for member in src.getmembers():
   if Path(member.name).is_absolute() or '..' in Path(member.name).parts:raise RuntimeError('unsafe archive member')
   if member.issym() or member.islnk():
    target=(Path(member.name).parent/member.linkname) if member.issym() else Path(member.linkname)
    if Path(member.linkname).is_absolute() or not (destination/target).resolve().is_relative_to(destination.resolve()):raise RuntimeError('unsafe archive link')
  src.extractall(destination)
def main():
 p=argparse.ArgumentParser();p.add_argument('--destination',type=Path,required=True);p.add_argument('--grpc-prefix',type=Path,required=True);p.add_argument('--jobs',type=int,default=4);p.add_argument('--archive-cache',type=Path);p.add_argument('--compiler',type=Path);a=p.parse_args();d=a.destination.absolute()
 if not d.resolve().is_relative_to((ROOT/'.deps').resolve()):raise RuntimeError('SDK preparation must stay in this checkout .deps')
 recipe_sha=fingerprint(ROOT,SOURCES)
 if verified(ROOT,d,a.grpc_prefix,a.compiler):print('Verified native HDFS SDK reused');return
 d.mkdir(parents=True,exist_ok=True)
 for name,(url,pin) in PINS.items():
  target=d/name
  if a.archive_cache:
   names={'hadoop.tar.gz':'hadoop-release-3.4.2.tar.gz','boost.tar.bz2':'boost_1_84_0.tar.bz2','googletest.zip':'googletest-703bd9ca.zip'};cached=a.archive_cache/names[name]
   if not target.exists() and cached.is_file() and sha(cached)==pin:shutil.copyfile(cached,target)
  download(url,target,pin)
 source=d/'source';source.mkdir(exist_ok=True)
 if not (source/'hadoop-rel-release-3.4.2').exists():extract(d/'hadoop.tar.gz',source)
 if not (source/'boost_1_84_0').exists():extract(d/'boost.tar.bz2',source)
 boost=source/'boost_1_84_0';boost_install=d/'boost'
 if not (boost_install/'include/boost/asio.hpp').exists():
  run('./bootstrap.sh','--with-libraries=date_time','--prefix='+str(boost_install),cwd=boost)
  run('./b2','-j'+str(a.jobs),'variant=release','link=static','threading=multi','cxxflags=-fPIC','install',cwd=boost)
 hadoop=source/'hadoop-rel-release-3.4.2';native=hadoop/'hadoop-hdfs-project/hadoop-hdfs-native-client/src/main/native';sdk=native/'libhdfspp'
 patch=ROOT/'patches/hdfspp/0001-terminal-rpc-cancellation.patch';marker=sdk/'cspark-patch.json';identity={'sha256':sha(patch)}
 if marker.exists():
  if json.loads(marker.read_text())!=identity:raise RuntimeError('SDK source has another patch; preserve it and select a fresh destination')
 else:
  run('patch','-p1','--forward','-i',patch,cwd=sdk);marker.write_text(json.dumps(identity))
 for src,target in [(hadoop/'hadoop-hdfs-project/hadoop-hdfs-client/src/main/proto',sdk/'extern/proto/hdfs'),(hadoop/'hadoop-common-project/hadoop-common/src/main/proto',sdk/'extern/proto/hadoop'),(hadoop/'hadoop-common-project/hadoop-common/src/test/proto',sdk/'extern/proto/hadoop_test'),(native/'libhdfs/include',sdk/'extern/include')]:
  shutil.copytree(src,target,dirs_exist_ok=True)
 # Reuse upstream fixtures only; exclude Java mini-cluster/tools from this C++ SDK build.
 cmake=sdk/'CMakeLists.txt';text=cmake.read_text();text=text.replace('find_package(Protobuf REQUIRED)', 'set(protobuf_MODULE_COMPATIBLE ON)\nfind_package(Protobuf CONFIG REQUIRED)\nset(PROTOBUF_LIBRARY protobuf::libprotobuf)\nset(PROTOBUF_LIBRARIES protobuf::libprotobuf)\nset(PROTOBUF_PROTOC_LIBRARY protobuf::libprotoc)');text=text.replace('URL https://github.com/google/googletest/archive/703bd9caab50b139428cea1aaff9974ebee5742e.zip', 'URL '+(d/'googletest.zip').as_uri()+'\n  URL_HASH SHA256='+PINS['googletest.zip'][1]);needle='if(NOT HDFSPP_LIBRARY_ONLY)'
 if a.compiler:
  # TM's pinned Abseil package uses C++23 types in installed headers.
  text=text.replace('set(CMAKE_CXX_STANDARD 17)', 'set(CMAKE_CXX_STANDARD 23)')
 if 'add_subdirectory(cspark_contracts)' not in text:text=text.replace(needle,'add_subdirectory(cspark_contracts)\n'+needle)
 if 'cmake_push_check_state(RESET)' not in text:
  text=text.replace('check_symbol_exists(explicit_bzero "string.h" HAVE_EXPLICIT_BZERO)', 'include(CMakePushCheckState)\ncmake_push_check_state(RESET)\ncheck_symbol_exists(explicit_bzero "string.h" HAVE_EXPLICIT_BZERO)\ncmake_pop_check_state()')
 write_changed(cmake,text)
 fixtures=sdk/'cspark_contracts';fixtures.mkdir(exist_ok=True)
 (fixtures/'CMakeLists.txt').write_text('set(CSPARK_CONNECT_CONTRACT \"'+str(ROOT/'modules/storage/files/tests/hdfspp_connect_contract.cpp')+'\")\n'+'''include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../tests ${CMAKE_CURRENT_BINARY_DIR})
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  target_compile_options(gmock PRIVATE -Wno-error=deprecated-copy)
endif()
add_library(cspark_hdfspp_test_common ../tests/mock_connection.cc)
protobuf_generate_cpp(CONTRACT_PROTO_SRC CONTRACT_PROTO_HDR ${PROTO_HADOOP_TEST_DIR}/test.proto ${PROTO_HADOOP_TEST_DIR}/test_rpc_service.proto)
add_executable(cspark_hdfspp_rpc ../tests/rpc_engine_test.cc ${CONTRACT_PROTO_SRC} ${CONTRACT_PROTO_HDR})
target_link_libraries(cspark_hdfspp_rpc cspark_hdfspp_test_common rpc proto common ${PROTOBUF_LIBRARIES} ${OPENSSL_LIBRARIES} ${SASL_LIBRARIES} gmock_main ${CMAKE_THREAD_LIBS_INIT} ${Boost_LIBRARIES})
add_executable(cspark_hdfspp_connect ${CSPARK_CONNECT_CONTRACT})
target_link_libraries(cspark_hdfspp_connect cspark_hdfspp_test_common rpc proto common ${PROTOBUF_LIBRARIES} ${OPENSSL_LIBRARIES} ${SASL_LIBRARIES} gmock_main ${CMAKE_THREAD_LIBS_INIT} ${Boost_LIBRARIES})
add_executable(cspark_hdfspp_reader ../tests/remote_block_reader_test.cc)
target_link_libraries(cspark_hdfspp_reader cspark_hdfspp_test_common reader proto common connection ${PROTOBUF_LIBRARIES} ${OPENSSL_LIBRARIES} gmock_main ${CMAKE_THREAD_LIBS_INIT})
''')
 for fixture in ['rpc_engine_test.cc','remote_block_reader_test.cc']:
  file=sdk/'tests'/fixture;text=re.sub(r'\bpb::', 'hdfs_pb::', file.read_text().replace('namespace pb =', 'namespace hdfs_pb ='));write_changed(file,text)
 generator=sdk/'lib/proto/protoc_gen_hrpc.cc'
 text=generator.read_text().replace('StripProto(file->name())','StripProto(std::string(file->name()))').replace('ToCamelCase(method->name())','ToCamelCase(std::string(method->name()))');write_changed(generator,text)
 build=d/'build';install=d/'install'
 command=['cmake','-S',sdk,'-B',build,'-G','Ninja','-DCMAKE_BUILD_TYPE=Release','-DHDFSPP_LIBRARY_ONLY=ON','-DBUILD_SHARED_HDFSPP=OFF','-DNO_SASL=ON','-DINSTALL_GTEST=OFF','-DCMAKE_POLICY_VERSION_MINIMUM=3.5','-DCMAKE_POLICY_DEFAULT_CMP0067=NEW','-DCMAKE_POLICY_DEFAULT_CMP0077=NEW','-DBOOST_ROOT='+str(boost_install),'-DBoost_NO_SYSTEM_PATHS=ON','-DCMAKE_PREFIX_PATH='+str(a.grpc_prefix),'-DCMAKE_INSTALL_PREFIX='+str(install),'-DCMAKE_POSITION_INDEPENDENT_CODE=ON']
 if a.compiler:
  command += ['-DCMAKE_CXX_COMPILER='+str(a.compiler),
              '-DCMAKE_PROJECT_INCLUDE='+str(ROOT/'cmake/MetadataToolchain.cmake')]
 if platform.system()=='Darwin' and Path('/opt/homebrew/opt/openssl@3').exists():command+=['-DOPENSSL_ROOT_DIR=/opt/homebrew/opt/openssl@3']
 run(*command)
 targets=['hdfspp_static']
 if a.compiler is None:targets+=['cspark_hdfspp_rpc','cspark_hdfspp_reader','cspark_hdfspp_connect']
 run('cmake','--build',build,'--target',*targets,'-j',a.jobs)
 run('cmake','--install',build)
 if a.compiler is None:
  (install/'python').mkdir(exist_ok=True)
  protocols=[sdk/'extern/proto/hdfs',sdk/'extern/proto/hadoop',sdk/'extern/proto/hadoop_test']
  selected={}
  def add_protocol(name):
   if name in selected:return
   file=next(p/name for p in protocols if (p/name).is_file());selected[name]=file
   for dependency in re.findall(r'import \"([^\"]+)\"', file.read_text()):add_protocol(dependency)
  for name in ['ClientNamenodeProtocol.proto','RpcHeader.proto','ProtobufRpcEngine.proto','datatransfer.proto']:add_protocol(name)
  run(a.grpc_prefix/'bin/protoc', *['-I'+str(p) for p in protocols], '--python_out='+str(install/'python'), *selected.values())
  (install/'bin').mkdir(exist_ok=True)
  for name in ['rpc','reader','connect']:shutil.copy2(build/'cspark_contracts'/('cspark_hdfspp_'+name),install/'bin'/('cspark_hdfspp_'+name))
 licenses=install/'share/hdfspp';licenses.mkdir(parents=True,exist_ok=True)
 for src,name in [(hadoop/'LICENSE.txt','LICENSE.txt'),(hadoop/'NOTICE.txt','NOTICE.txt'),(boost/'LICENSE_1_0.txt','BOOST_LICENSE_1_0.txt')]:shutil.copy2(src,licenses/name)
 outputs={str(p.relative_to(d)):sha(p) for p in install.rglob('*') if p.is_file()}
 if fingerprint(ROOT,SOURCES)!=recipe_sha:raise RuntimeError('SDK recipe changed during preparation; rerun the supported runner')
 receipt={'version':1,'platform':[platform.system(),platform.machine()],'hadoop_commit':'84e8b89ee2ebe6923691205b9e171badde7a495c','source_sha256':recipe_sha,'boost_sha256':fingerprint(d,['boost/include','boost/lib']),'archives':{k:v[1] for k,v in PINS.items()},'outputs':outputs,'grpc_prefix':str(a.grpc_prefix),'compiler':[str(a.compiler),sha(a.compiler)] if a.compiler else None};(d/'receipt.json').write_text(json.dumps(receipt,indent=2));print('Native HDFS SDK prepared')
if __name__=='__main__':main()
