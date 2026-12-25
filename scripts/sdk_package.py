"""SDK recipes using the same immutable component publisher as native libraries.

Mutable builds remain checkout-owned. Only verified installations are published;
no downloaded source, object tree, Rust toolchain or Cargo cache is shared.
"""
import json
from pathlib import Path
import platform
import shutil

import build_cache
import component_package
import native_package
from bootstrap_provenance import fingerprint


class Recipe:
    def __init__(self, environment, name, grpc=None, compiler=None):
        self.environment, self.name = environment, name
        self.grpc, self.compiler = str(grpc) if grpc else None, compiler
        from test_environment import load_module
        script = {'boost': 'bootstrap_boost', 'hdfspp': 'bootstrap_hdfspp',
                  'hdfs_writer': 'bootstrap_hdfs_extension'}[name]
        self.script = script
        self.adapter = load_module(environment.root, script)

    def identity(self):
        value = {'format': 1, 'component': self.name, 'layout': 2 if self.name == 'hdfs_writer' else 1,
                 'sources': fingerprint(self.environment.root, self.adapter.SOURCES),
                 'platform': [platform.system(), platform.machine()]}
        if self.name != 'boost':
            standard = None if self.name == 'hdfs_writer' else (23 if self.compiler else 17)
            toolchain = dict(build_cache.identity(self.environment.root, 'Release',
                                                  compiler=self.compiler, standard=standard))
            toolchain.pop('sources')
            value['toolchain'] = toolchain
        if self.grpc:
            prefix = Path(self.grpc)
            receipt = prefix / 'package.json'
            if not receipt.is_file():
                receipt = prefix / 'lemo-build-receipt.json'
            value['grpc'] = {'prefix': self.grpc, 'receipt_sha256': build_cache.sha(receipt)}
        if self.compiler:
            value['compiler'] = [str(self.compiler), build_cache.sha(self.compiler)]
            value['metadata_toolchain'] = fingerprint(self.environment.root, ['cmake/MetadataToolchain.cmake'])
        return value

    def verified(self, directory):
        if self.name == 'hdfspp':
            licenses = ('LICENSE.txt', 'NOTICE.txt', 'BOOST_LICENSE_1_0.txt')
            return (all((directory / 'install/share/hdfspp' / name).is_file() for name in licenses)
                    and self.adapter.verified(self.environment.root, directory, self.grpc, self.compiler))
        if self.name == 'boost' and not (directory / 'licenses/boost/LICENSE_1_0.txt').is_file():
            return False
        return self.adapter.verified(self.environment.root, directory)

    def produce(self):
        expected = self.identity()
        if self.name == 'boost' and self.verified(self.environment.boost):
            # Headers have no compiler ABI; the existing source/output receipt
            # supplies the complete evidence needed for a read-only import.
            return self.environment.boost
        destination = self.environment.base / (self.name + '-component-' + native_package.key_for(expected))
        stamp = destination / 'component-build.json'
        if stamp.exists():
            if json.loads(stamp.read_text()) != expected or not self.verified(destination):
                raise native_package.PackageError('SDK producer changed; preserving ' + str(destination))
            return destination
        if destination.exists():
            raise native_package.PackageError('Incomplete SDK producer retained: ' + str(destination))
        arguments = ['--destination', destination]
        if self.name != 'boost':
            arguments += ['--jobs', str(self.environment.args.build_jobs)]
        if self.name == 'hdfspp':
            arguments += ['--grpc-prefix', self.grpc]
            if self.compiler:
                arguments += ['--compiler', self.compiler]
            cache = getattr(self.environment.args, 'hdfspp_archive_cache', None)
            if cache:
                arguments += ['--archive-cache', cache]
        if self.name == 'hdfs_writer':
            bundle = getattr(self.environment.args, 'hdfs_writer_git_bundle', None)
            if bundle:
                arguments += ['--git-bundle', bundle]
        self.environment.bootstrap(self.script + '.py', arguments)
        if self.identity() != expected or not self.verified(destination):
            raise native_package.PackageError('SDK inputs changed or producer verification failed')
        stamp.write_text(json.dumps(expected, sort_keys=True))
        return destination

    def stage(self, source, target):
        outputs = {'boost': ['include', 'licenses', 'bootstrap-provenance.json'],
                   'hdfspp': ['install', 'boost/include', 'boost/lib', 'receipt.json'],
                   'hdfs_writer': ['lib', 'bin', 'share/hdfs-writer', 'receipt.json']}[self.name]
        for name in outputs:
            path, destination = source / name, target / name
            files = [path, *path.rglob('*')] if path.is_dir() else [path]
            if any(not p.resolve().is_relative_to(source.resolve()) for p in files):
                raise native_package.PackageError('SDK output escapes producer: ' + str(path))
            destination.parent.mkdir(parents=True, exist_ok=True)
            if path.is_dir():
                shutil.copytree(path, destination)
            else:
                shutil.copy2(path, destination)
        if not self.verified(target):
            raise native_package.PackageError('SDK installation is not relocatable or failed verification')


def lookup(environment, name, grpc=None, compiler=None):
    """Read-only lookup for the native input check; absence is not corruption."""
    recipe = Recipe(environment, name, grpc, compiler)
    cache = component_package.cache_root(environment)
    directory = component_package.package_directory(cache, name, recipe.identity())
    if not directory.exists() and not directory.is_symlink():
        return None
    return component_package.acquire(environment, cache, name, False, recipe)


def acquire(environment, name, prepare, grpc=None, compiler=None):
    recipe = Recipe(environment, name, grpc, compiler)
    previous = getattr(environment, 'component_package_info', {}).get(name)
    result = component_package.acquire(environment, component_package.cache_root(environment), name, prepare, recipe)
    if compiler:
        environment.component_package_info['metadata_' + name] = environment.component_package_info.pop(name)
        if previous is not None:
            environment.component_package_info[name] = previous
    return result
