"""Run one test command against an isolated, disposable PostgreSQL instance.

Usage: python local_pg.py -- psql -X -Atc "SELECT 1"
Set LOCAL_PG_BIN for a full PostgreSQL installation, or use the pinned offline
Windows test bundle from the local Maven repository (Python 3.12+).
Set TMPDIR to a writable ASCII-only path on Windows to override the temp root.
"""

import hashlib
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import zipfile


HOST = "127.0.0.1"
ARTIFACT = "embedded-postgres-binaries-windows-amd64"
VERSION = "14.10.1"
SHA256 = "c645ce9a9ae2b25a3095078e45321667c16dd04435f9d7d4af42cf8d5c34e626"


def postgres_bin(work):
    if os.getenv("LOCAL_PG_BIN"):
        return Path(os.environ["LOCAL_PG_BIN"]).resolve(strict=True)
    sibling = Path(__file__).resolve().parents[3] / "pg_plugin开发/tools/postgresql18/bin"
    if all((sibling / (name + ".exe")).is_file() for name in ("initdb", "pg_ctl", "postgres")):
        return sibling
    if os.name != "nt":
        return Path(subprocess.check_output(["pg_config", "--bindir"], text=True).strip())

    repos = [Path.home() / ".m2/repository", Path("D:/.m2/repository")]
    if os.getenv("MAVEN_REPO_LOCAL"):
        repos.insert(0, Path(os.environ["MAVEN_REPO_LOCAL"]))
    relative = Path("io/zonky/test/postgres") / ARTIFACT / VERSION / f"{ARTIFACT}-{VERSION}.jar"
    jar = next((repo / relative for repo in repos if (repo / relative).is_file()), None)
    if not jar:
        raise FileNotFoundError(f"Set LOCAL_PG_BIN or cache {relative}")
    if hashlib.sha256(jar.read_bytes()).hexdigest() != SHA256:
        raise ValueError("PostgreSQL test bundle SHA-256 mismatch")
    with zipfile.ZipFile(jar) as bundle, bundle.open("postgres-windows-x86_64.txz") as raw:
        with tarfile.open(fileobj=raw, mode="r|xz") as archive:
            for member in archive:
                if not (member.isfile() or member.isdir()):
                    raise ValueError("Unexpected entry in PostgreSQL test bundle")
                archive.extract(member, work / "server", filter="data")
    return work / "server/bin"


def run_test(command):
    # Windows initdb 14 puts its native-encoded share path into UTF-8 bootstrap SQL.
    temp_root = Path(tempfile.gettempdir())
    if os.name == "nt" and not str(temp_root.resolve()).isascii():
        temp_root = Path(os.environ["SystemRoot"]) / "Temp"
    work = Path(tempfile.mkdtemp(prefix="pg-source-test-", dir=temp_root)).resolve()
    data = work / "data"
    pid_file = data / "postmaster.pid"
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("PG")}
    try:
        binaries = postgres_bin(work)
        suffix = ".exe" if os.name == "nt" else ""
        pg_ctl = [binaries / ("pg_ctl" + suffix), "-D", "data", "-w", "-t", "30"]
        user = "pgsrc_" + secrets.token_hex(5)
        password = secrets.token_urlsafe(32)
        with (work / "bootstrap.log").open("wb") as log:
            options = dict(cwd=work, env=env, stdout=log, stderr=subprocess.STDOUT)
            try:
                # PostgreSQL 14 initdb requires an actual file for --pwfile.
                keyfile = work / "init.pw"
                keyfile.write_text(password + "\n", encoding="ascii")
                subprocess.run(
                    [binaries / ("initdb" + suffix), "-D", "data", "-U", user,
                     "--pwfile=init.pw", "--auth=scram-sha-256", "--no-locale", "-E", "UTF8", "--no-sync"],
                    check=True, **options,
                )
                keyfile.unlink()
                with socket.socket() as sock:
                    sock.bind((HOST, 0))
                    port = str(sock.getsockname()[1])
                with (data / "postgresql.conf").open("a", encoding="ascii") as config:
                    config.write(f"\nlisten_addresses = '{HOST}'\nport = {port}\nwal_level = logical\n")
                    config.write("unix_socket_directories = ''\n")
                subprocess.run(pg_ctl + ["-l", "postgresql.log", "start"], check=True, **options)
            except subprocess.CalledProcessError:
                for path in (work / "bootstrap.log", work / "postgresql.log"):
                    if path.is_file():
                        print(path.read_text(errors="replace")[-1500:].replace(password, "***"),
                              file=sys.stderr)
                raise
            child = dict(env, PGHOST=HOST, PGPORT=port, PGUSER=user, PGPASSWORD=password, PGDATABASE="postgres")
            return subprocess.run(command, env=child, timeout=180).returncode
    finally:
        if pid_file.exists():
            for mode in ("fast", "immediate"):
                result = subprocess.run(pg_ctl + ["-m", mode, "stop"], cwd=work, env=env,
                                        stdout=subprocess.DEVNULL)
                if result.returncode == 0 or not pid_file.exists():
                    break
        if pid_file.exists():
            raise RuntimeError(f"PostgreSQL did not stop, preserving {work}")
        shutil.rmtree(work)


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] != "--":
        raise SystemExit("Usage: python local_pg.py -- <test-command> [args...]")
    raise SystemExit(run_test(sys.argv[2:]))
