"""Interactive Linux Compose supervisor; the web manager never receives Docker access."""

import argparse
import fcntl
import getpass
import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from vault import Vault, valid_password, write_atomic

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / 'dags'))
from unianalytics_etl.schema import TABLES

ERRORS = (OSError, ValueError, subprocess.SubprocessError)
APP_SERVICES = ['airflow-api', 'airflow-scheduler', 'airflow-parser', 'dashboard']
ROLES = {'metadata': ('airflow-db', 'airflow', 'airflow', 'airflow'),
         'analytics-admin': ('data-db', 'analytics_admin', 'unianalytics', 'analytics_admin'),
         'loader': ('data-db', 'analytics_admin', 'unianalytics', 'analytics_loader'),
         'reader': ('data-db', 'analytics_admin', 'unianalytics', 'analytics_reader')}


class Deploy:
    def __init__(self, directory, args):
        self.state = directory
        self.project = 'unianalytics-' + hashlib.sha256(str(directory).encode()).hexdigest()[:12]
        self.runtime = Path('/dev/shm') / f'{self.project}-{os.getuid()}'
        self.control_path = self.runtime / 'control.sock'
        self.vault = Vault(directory / 'vault' / 'credentials.json')
        self.env = {**os.environ, 'UNI_PROJECT': self.project, 'UNI_RUNTIME': str(self.runtime),
                    'UNI_PRIVATE': str(directory), 'UNI_UID': str(os.getuid()), 'UNI_GID': str(os.getgid()),
                    'UNI_WEB_PORT': str(args.port), 'UNI_AIRFLOW_PORT': str(args.airflow_port),
                    'UNI_HTTPS_HOST': args.https_host or '',
                    'UNI_AIRFLOW_URL': f'http://localhost:{args.airflow_port}/'}
        self.command = ['docker', 'compose', '--ansi', 'never', '--progress', 'plain', '--env-file', '/dev/null', '-p', self.project,
                        '-f', str(ROOT / 'docker-compose.yml')]

    def compose(self, *args, stdin=None, quiet=False, timeout=240):
        stream = {'input': stdin} if stdin is not None else {'stdin': subprocess.DEVNULL}
        return subprocess.run([*self.command, *args], cwd=ROOT, env=self.env, text=True, **stream,
                              stdout=subprocess.DEVNULL if quiet else None,
                              stderr=subprocess.DEVNULL if quiet else None, check=True, timeout=timeout)

    def runtime_exists(self):
        try:
            current = self.runtime.lstat()
        except FileNotFoundError:
            return False
        if current.st_uid != os.getuid() or not stat.S_ISDIR(current.st_mode) or current.st_mode & 0o077:
            raise ValueError('Unexpected deployment runtime directory')
        return True

    def prepare_runtime(self, key):
        if self.runtime_exists():
            # A prior supervisor may have been killed rather than allowed to shut down.
            self.compose('down', '--remove-orphans')
            shutil.rmtree(self.runtime)
        self.runtime.mkdir(mode=0o700)
        for name in ('manager', 'dashboard', 'airflow', 'airflow-bootstrap', 'etl', 'postgres-data', 'postgres-airflow'):
            (self.runtime / name).mkdir(mode=0o755)
            (self.runtime / name).chmod(0o755)
        self.write('manager/vault-key', key, mode=0o400)
        self.renew_sessions()

    def renew_sessions(self):
        self.write('manager/session-key', secrets.token_bytes(32), mode=0o400)
        token = secrets.token_urlsafe(32).encode()
        self.write('manager/gateway-token', token, mode=0o400)
        self.write('dashboard/gateway-token', token)

    def write(self, relative, value, mode=0o444):
        target = self.runtime / relative
        if isinstance(value, str):
            value = value.encode()
        if not target.exists() or target.read_bytes() != value:
            write_atomic(target, value, mode)

    def sync(self, data):
        db = data['db']
        for target, password in {
            'postgres-airflow/init-password': db['metadata'], 'postgres-data/init-password': db['analytics-admin'],
            'airflow/metadata-url': f"postgresql+psycopg2://airflow:{db['metadata']}@airflow-db/airflow",
            'airflow/fernet': data['airflow_fernet'], 'airflow/jwt': data['airflow_jwt'],
            'airflow/web-secret': data['airflow_web'], 'airflow-bootstrap/service-password': data['airflow_service'],
            'etl/database-password': db['loader'], 'dashboard/database-password': db['reader'],
            'etl/sources.json': json.dumps(data['sources'], sort_keys=True),
        }.items():
            self.write(target, password)
        self.write('manager/source-revision', str(data.get('source_revision', 0)))

    def psql(self, role, *args, stdin=None, quiet=False):
        service, admin, database, _ = ROLES[role]
        self.compose('exec', '-T', '-u', 'postgres', service, 'psql', '-X', '-w', '-v', 'ON_ERROR_STOP=1',
                     '-U', admin, '-d', database, *args, stdin=stdin, quiet=quiet, timeout=30)

    def apply_db(self, data, *, initial=False):
        if initial:
            statements = ["""DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'analytics_loader') THEN CREATE ROLE analytics_loader LOGIN; END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'analytics_reader') THEN CREATE ROLE analytics_reader LOGIN; END IF;
END $$;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO analytics_loader;
GRANT USAGE ON SCHEMA public TO analytics_reader;
SET ROLE analytics_loader;"""]
            for table, columns in TABLES.items():
                fields = ', '.join(f'"{name}" {kind}' for name, kind in columns.items())
                statements.append(f'CREATE TABLE IF NOT EXISTS "{table}" ({fields});')
                statements.append(f'GRANT SELECT ON "{table}" TO analytics_reader;')
            self.psql('analytics-admin', '-q', stdin='\n'.join(statements))
        for role, (_, _, _, login) in ROLES.items():
            value = data['db'][role]
            # psql's \password computes a SCRAM verifier before sending the SQL.
            self.psql(role, '-q', '-c', r'\password ' + login, stdin=f'{value}\n{value}\n', quiet=True)

    def status(self, revision, error=False):
        self.write('manager/db-status.json', json.dumps(dict(revision=revision, error=error)))

    def wait_for_dag(self):
        probe = ("from pathlib import Path; from manager import Airflow; from vault import Vault; "
                 "vault=Vault('/state/credentials.json'); key=Path('/run/uni-manager/vault-key').read_bytes(); "
                 "client=Airflow(vault.data(key)['airflow_service']); client.recent(); client.users()")
        for _ in range(25):
            try:
                self.compose('exec', '-T', 'manager', 'python', '-c', probe, quiet=True, timeout=22)
                return
            except subprocess.SubprocessError:
                time.sleep(2)
        raise ValueError('Airflow did not register the import DAG or its manager permissions.')

    def start_services(self, key, *, build=False):
        current = self.vault.data(key)
        self.sync(current)
        self.compose('up', '-d', '--wait', 'airflow-db', 'data-db')
        self.apply_db(current, initial=True)
        self.compose('run', '--rm', '--no-deps', '-T', 'storage-init')
        if build:
            self.compose('build', 'airflow-api', 'manager', 'dashboard', timeout=900)
        self.compose('run', '--rm', '--no-deps', '-T', 'airflow-init')
        self.compose('up', '-d', '--wait', 'manager', *APP_SERVICES)
        self.wait_for_dag()
        self.status(current['db_revision'])
        return current

    def show_urls(self, args):
        origin = f'https://{args.https_host}' if args.https_host else f'http://127.0.0.1:{args.port}'
        print(f'\nCompose project: {self.project}\n'
              f'Manager:   {origin}/manager/\n'
              f'Dashboard: {origin}/dashboard/\n'
              f'Airflow:   {self.env["UNI_AIRFLOW_URL"]} (set the operator password in Manager first)', flush=True)

    @contextmanager
    def control_server(self, background):
        if not background:
            yield None
            return
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            server.bind(str(self.control_path))
            server.listen(4)
            server.settimeout(1)
            yield server

    def control(self, action):
        if not self.runtime_exists():
            return None
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(5)
            try:
                client.connect(str(self.control_path))
            except (FileNotFoundError, ConnectionRefusedError):
                return None
            client.settimeout(900 if action == 'restart' else 120)
            client.sendall(action.encode('ascii'))
            client.shutdown(socket.SHUT_WR)
            with client.makefile('r', encoding='ascii') as responses:
                return responses.readline().strip()

    def discard_installation(self):
        runtime_present = self.runtime_exists()
        self.compose('down', '--volumes', '--remove-orphans', timeout=120)
        if runtime_present:
            shutil.rmtree(self.runtime)
        shutil.rmtree(self.vault.path.parent)
        (self.state / 'background.log').unlink(missing_ok=True)
        private_directory(self.vault.path.parent)

    def run(self, key, args, *, ready=None):
        # Do not clean up a directory unless we have verified that it belongs to us.
        self.prepare_runtime(key)
        try:
            with self.control_server(ready is not None) as server:
                current = self.start_services(key, build=not args.no_build)
                self.show_urls(args)
                if ready is None:
                    print('Leave this terminal open. Ctrl+C stops and locks the deployment.\n', flush=True)
                else:
                    ready()
                self.supervise(key, current, server)
        finally:
            if ready is not None:
                self.control_path.unlink(missing_ok=True)
            try:
                self.compose('down', '--remove-orphans', timeout=90)
            finally:
                shutil.rmtree(self.runtime, ignore_errors=True)

    def supervise(self, key, applied, server):
        attempted = revision = applied['db_revision']
        while True:
            if server is None:
                time.sleep(1)
            else:
                try:
                    connection, _ = server.accept()
                except TimeoutError:
                    connection = None
                if connection is not None:
                    with connection:
                        try:
                            connection.settimeout(2)
                            with connection.makefile('rb') as commands:
                                action = commands.read(16)
                        except OSError:
                            continue
                        if action == b'stop':
                            # Acknowledge the request before shutdown. The caller waits for the start lock.
                            reply(connection, b'Stopping')
                            return
                        if action == b'restart':
                            try:
                                print('Restarting background deployment.', flush=True)
                                self.compose('down', '--remove-orphans', timeout=90)
                                self.renew_sessions()
                                applied = self.start_services(key)
                                revision = attempted = applied['db_revision']
                            except ERRORS as error:
                                print(f'Restart failed: {error}', file=sys.stderr, flush=True)
                                reply(connection, b'Restart failed; see .private/background.log')
                                return
                            reply(connection, b'Restarted')
                        else:
                            reply(connection, b'Unknown command')
            current = self.vault.data(key)
            desired = current['db_revision']
            if desired != attempted:
                attempted = desired
                print('Applying credentials; Airflow and dashboard will briefly stop.', flush=True)
                try:
                    self.compose('stop', *APP_SERVICES)
                    if current['db'] != applied['db']:
                        self.apply_db(current)
                    self.sync(current)
                    if current['airflow_service'] != applied['airflow_service']:
                        self.compose('run', '--rm', '--no-deps', '-T', 'airflow-init', 'python', '/opt/airflow/bootstrap.py')
                    self.compose('up', '-d', '--wait', *APP_SERVICES)
                    self.wait_for_dag()
                    revision = desired
                    applied = current
                    self.status(revision)
                except ERRORS:
                    self.status(revision, error=True)
                    print('Credential change incomplete. Stop and restart to reconcile the vault.', file=sys.stderr)
            elif desired == revision:
                self.sync(current)


def private_directory(path):
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError(f'{path} must be an owner-only directory (chmod 700).')


def reply(connection, message):
    try:
        connection.sendall(message + b'\n')
    except OSError:
        pass  # A local caller may have closed the connection early.


@contextmanager
def start_lock(directory, *, wait=False):
    path = directory / 'start.lock'
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'a') as lock:
        deadline = time.monotonic() + (120 if wait else 0)
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise ValueError('Deployment is busy. Stop the background instance or press Ctrl+C in its manual terminal.') from None
                time.sleep(.25)
        # Do not explicitly unlock: the background child inherits this file description.
        yield


def new_master_password():
    password = getpass.getpass('Set master password: ')
    if password != getpass.getpass('Confirm master password: '):
        raise ValueError('Passwords do not match.')
    if not valid_password(password):
        raise ValueError('The master password must not be empty or contain control characters.')
    return password


def unlock(deploy):
    if deploy.vault.path.exists():
        try:
            return deploy.vault.unlock(getpass.getpass('Master password: '))
        except (KeyError, TypeError, ValueError):
            raise ValueError('Incorrect master password or damaged vault. Restore a matching backup, or run ./start.sh reset to erase this deployment.') from None
    volumes = subprocess.check_output(['docker', 'volume', 'ls', '-q', '--filter',
                                       f'label=com.docker.compose.project={deploy.project}'], text=True)
    if volumes.strip():
        raise ValueError('The vault is missing but deployment volumes exist. Restore it from backup or run ./start.sh reset.')
    return deploy.vault.create(new_master_password())


def start_background(deploy, key, args):
    log = deploy.state / 'background.log'
    log_fd = os.open(log, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    os.fchmod(log_fd, 0o600)
    read_fd, write_fd = os.pipe()
    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if pid == 0:
        os.close(read_fd)
        result = 1
        try:
            os.setsid()
            with open(os.devnull, 'rb') as stdin:
                os.dup2(stdin.fileno(), 0)
            os.dup2(log_fd, 1)
            os.dup2(log_fd, 2)
            os.close(log_fd)

            def ready():
                os.write(write_fd, b'1')
                os.close(write_fd)

            deploy.run(key, args, ready=ready)
            result = 0
        except KeyboardInterrupt:
            result = 0
        except ERRORS as error:
            print(f'Background deployment failed: {error}', file=sys.stderr, flush=True)
        finally:
            os._exit(result)
    os.close(log_fd)
    os.close(write_fd)
    print(f'Starting in background. Log: {log}', flush=True)
    try:
        with os.fdopen(read_fd, 'rb') as pipe:
            started = pipe.read(1)
    except KeyboardInterrupt:
        # This PID is the child we just forked; signal it so it cleans up.
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        os.waitpid(pid, 0)
        raise
    if started != b'1':
        os.waitpid(pid, 0)
        raise ValueError(f'Background startup failed. See {log}.')
    deploy.show_urls(args)
    print('Running in background. Use ./start.sh restart or ./start.sh stop.', flush=True)


def choose_mode():
    choices = {'': 'manual', '1': 'manual', '2': 'background', '3': 'restart', '4': 'reset', '5': 'stop'}
    print('1. Manual (foreground)\n2. Background (hide in Docker)\n3. Restart background stack\n'
          '4. Start over (erase private data)\n5. Stop background stack')
    mode = choices.get(input('Choose [1]: ').strip())
    if mode is None:
        raise ValueError('Choose a number from 1 to 5.')
    return mode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', nargs='?', choices=['manual', 'background', 'restart', 'reset', 'stop'],
                        help='omit to show the startup menu')
    parser.add_argument('--port', type=int, default=5000)
    parser.add_argument('--airflow-port', type=int, default=8080)
    parser.add_argument('--https-host', metavar='DOMAIN', help='enable Secure cookies and allow this HTTPS reverse proxy hostname')
    parser.add_argument('--no-build', action='store_true', help='reuse previously built images')
    args = parser.parse_args()
    if not Path('/dev/shm').is_dir() or os.getuid() == 0:
        parser.error('Run as a non-root Docker user on Linux with /dev/shm.')
    if args.mode not in {'restart', 'stop'} and not sys.stdin.isatty():
        parser.error('Run startup and reset in a terminal to enter the master password securely.')
    if not all(1024 <= port <= 65535 for port in (args.port, args.airflow_port)) or args.port == args.airflow_port:
        parser.error('Choose two different ports from 1024 through 65535.')
    if args.https_host and not re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?', args.https_host):
        parser.error('Provide a hostname without the scheme, port, or path.')
    os.umask(0o077)
    directory = ROOT / '.private'
    private_directory(directory)
    private_directory(directory / 'vault')
    deploy = Deploy(directory, args)
    mode = args.mode or choose_mode()
    if mode in {'restart', 'stop'}:
        result = deploy.control(mode)
        if result is None:
            raise ValueError('No background deployment is running. Use ./start.sh background to unlock and start it.')
        if mode == 'restart' and result == 'Restarted':
            print('Background deployment restarted. Your data is unchanged; sign in again.')
        elif mode == 'stop' and result == 'Stopping':
            with start_lock(directory, wait=True):
                deploy.compose('down', '--remove-orphans', timeout=90)
            print('Background deployment stopped and locked.')
        else:
            raise ValueError(result or 'The background supervisor closed the connection. See .private/background.log.')
        return
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, signal.default_int_handler)
    if mode == 'reset':
        print(f'This will permanently erase {deploy.project}: the vault, Airflow accounts and logs,\n'
              'both databases, uploaded CSVs, exports, and sessions. External backups and originals are not deleted.')
        if input('Type ERASE to continue: ') != 'ERASE':
            print('Reset cancelled. Nothing was deleted.')
            return
        password = new_master_password()
        result = deploy.control('stop')
        if result not in (None, 'Stopping'):
            raise ValueError(result or 'Could not stop the background deployment.')
        with start_lock(directory, wait=(result == 'Stopping')):
            deploy.discard_installation()
            key = deploy.vault.create(password)
            print('Previous deployment erased. Starting a clean manual deployment.', flush=True)
            deploy.run(key, args)
        return
    with start_lock(directory):
        key = unlock(deploy)
        if mode == 'background':
            start_background(deploy, key, args)
        else:
            deploy.run(key, args)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('\nDeployment stopped.')
    except (EOFError, OSError, ValueError, subprocess.SubprocessError) as error:
        # Subprocess arguments contain no secrets; do not dump application state.
        print(f'Startup failed: {error}', file=sys.stderr)
        sys.exit(1)
