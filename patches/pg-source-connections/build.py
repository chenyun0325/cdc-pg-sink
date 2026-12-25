"""Build the PG connection fix on the checkpoint-patched Java 11 connector. No network."""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CACHE = ROOT / 'target/pg-source-connections'
OLD = ROOT.parent / 'pg_plugin开发'
PREV = 'flink-cdc-3.7.0-checkpoint-fix'
BASE = OLD / 'tmp' / PREV
RELEASE = OLD / 'output' / PREV
ORIGINAL = 'flink-cdc-pipeline-connector-postgres-3.7.0-1.20-checkpoint-fix.jar'
NAME = 'flink-cdc-pipeline-connector-postgres-3.7.0-1.20-checkpoint-connection-fix.jar'
BEFORE = 'ed0f10ac3d4ee37c78d69d6a36dc757f544b0d338bdb72bc735708e37475b795'
BASE_SRC = 'e3e94ad565c965c09ec321974d28d2e3ed336696901fb1bad6248aab9834a03e'
PG_SRC = '9f709d1c91ba6c6bde6fdf63c9bbe8ca5901e7519b01c6edba9978d83cd9d41a'
PATCH = HERE / 'pg-connections.patch'
DEPS = ['flink-annotations-1.20.1', 'flink-cdc-common-3.7.0-1.20',
        'flink-core-1.20.1', 'flink-core-api-1.20.1', 'flink-metrics-core-1.20.1',
        'flink-runtime-1.20.1', 'flink-table-common-1.20.1',
        'flink-shaded-guava-31.1-jre-17.0', 'commons-lang3-3.12.0', 'jsr305-1.3.9',
        'slf4j-api-1.7.36', 'slf4j-nop-1.7.36']
CHANGED = {'PostgresSourceReader', 'PostgresSourceFetchTaskContext', 'PostgresScanFetchTask',
           'JdbcConnectionPools', 'IncrementalSourceScanFetcher', 'PostgresDialect'}

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def require(ok, detail):
    if not ok:
        raise RuntimeError(detail)

def args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--base', type=Path, default=RELEASE / ORIGINAL)
    p.add_argument('--deps', type=Path, default=BASE)
    p.add_argument('--regression', type=Path, default=RELEASE / 'SplitPublicationRegression.java')
    p.add_argument('--pg-sources', type=Path, default=CACHE / 'deps/flink-connector-postgres-cdc-3.7.0-1.20-sources.jar')
    p.add_argument('--m2', type=Path, default=Path(os.getenv('MAVEN_REPO_LOCAL', 'D:/.m2/repository')))
    p.add_argument('--output', type=Path, default=ROOT / 'dist/pg-source-connections')
    p.add_argument('--test', action='store_true', help='Also run isolated PostgreSQL regressions')
    return p.parse_args()

def compile_java(cp, out, files):
    subprocess.run(['javac', '-encoding', 'UTF-8', '--release', '11', '-proc:none',
                    '-classpath', os.pathsep.join(map(str, cp)), '-d', str(out),
                    *map(str, files)], check=True)

def sources(opts, tmp):
    modules = {'flink-cdc-base': (opts.deps / 'flink-cdc-base-sources.jar', BASE_SRC),
               'flink-connector-postgres-cdc': (opts.pg_sources, PG_SRC)}
    for path, digest in modules.values():
        require(sha(path) == digest, f'Source archive mismatch: {path}')
    paths = [line[6:] for line in PATCH.read_text(encoding='utf-8').splitlines() if line.startswith('--- a/')]
    require({Path(s).stem for s in paths} == CHANGED, 'Incorrect patch targets')
    for name in paths:
        module, entry = name.split('/src/main/java/')
        dest = tmp / name
        require(dest.resolve().is_relative_to(tmp.resolve()), 'Path outside source tree')
        dest.parent.mkdir(parents=True, exist_ok=True)
        with ZipFile(modules[module][0]) as z:
            dest.write_bytes(z.read(entry).replace(b'\r\n', b'\n'))
    subprocess.run(['git', 'apply', '--no-index', '--whitespace=nowarn', str(PATCH)], cwd=tmp, check=True)
    # The production pipeline JAR already relocated these libraries.
    for name in paths:
        dest = tmp / name
        s = dest.read_text(encoding='utf-8')
        for pkg in ('org.apache.kafka.', 'com.zaxxer.hikari.'):
            s = s.replace('import ' + pkg, 'import org.apache.flink.cdc.connectors.shaded.' + pkg)
        dest.write_text(s, encoding='utf-8', newline='\n')
    return [tmp / p for p in paths]

def build(opts):
    require(sha(opts.base) == BEFORE, 'Not the deployed checkpoint-fix JAR')
    opts.output.mkdir(parents=True, exist_ok=True)
    libs = [opts.deps / (item + '.jar') for item in DEPS]
    libs.append(opts.m2 / 'org/apache/flink/flink-connector-base/1.20.1/flink-connector-base-1.20.1.jar')
    for path in libs:
        require(path.is_file(), f'Missing dependency: {path}')
    with tempfile.TemporaryDirectory(prefix='pg-connection-build-') as work:
        tmp = Path(work)
        classes = tmp / 'classes'
        compile_java([opts.base, *libs], classes, sources(opts, tmp))
        updates = {p.relative_to(classes).as_posix(): p.read_bytes() for p in classes.rglob('*.class')
                   if p.stem in CHANGED}
        require(len(updates) == len(CHANGED), 'Missing replacement class')
        for name, data in updates.items():
            require(data[:8] == bytes.fromhex('cafebabe00000037'), 'Expected Java 11: ' + name)
        jar = tmp / NAME
        with ZipFile(opts.base) as src, ZipFile(jar, 'w') as dst:
            dst.comment = src.comment
            for item in src.infolist():
                data = src.read(item)
                dst.writestr(item, updates.get(item.filename, data))
        with ZipFile(opts.base) as src, ZipFile(jar) as dst:
            require(src.namelist() == dst.namelist() and dst.testzip() is None, 'Changed archive structure')
            changed = [n for n in src.namelist() if src.read(n) != dst.read(n)]
            require(set(changed) == set(updates), 'Unexpected class delta')
            print(f'{len(changed)} changed / {len(src.namelist())} entries, all other bytes identical')
            print(*changed, sep='\n')
        # Keep the original and candidate in separate JVMs.
        test_out = tmp / 'tests'
        tests = [opts.regression]
        if opts.test:
            tests += [HERE / 'ConnectionRegression.java', HERE / 'PoolRegression.java']
        compile_java([jar, *libs], test_out, tests)
        java = ['java', '-ea', '-Xverify:all', '-cp', os.pathsep.join(map(str, [test_out, jar, *libs]))]
        subprocess.run(java + ['SplitPublicationRegression'], check=True, timeout=60)
        if opts.test:
            from local_pg import run_test
            old = [*java[:-1], os.pathsep.join(map(str, [test_out, opts.base, *libs]))]
            for command in (old + ['ConnectionRegression', 'baseline'],
                            java + ['ConnectionRegression'], java + ['PoolRegression']):
                require(run_test(command) == 0, 'Regression failed: ' + command[-1])
        digest = sha(jar)
        (opts.output / NAME).write_bytes(jar.read_bytes())
        (opts.output / (NAME + '.sha256')).write_text(f'{digest}  {NAME}\n', encoding='ascii', newline='\n')
        print(digest, NAME)

if __name__ == '__main__':
    build(args())
