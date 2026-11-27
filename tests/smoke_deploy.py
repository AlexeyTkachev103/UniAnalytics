"""Opt-in Docker smoke test. Copies code into a fresh checkout and destroys only its volumes."""

import argparse
import hashlib
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

import pexpect
import requests

ROOT = Path(__file__).resolve().parents[1]
MASTER = 'Fictional smoke-test owner pass!'
NEW = 'Different smoke-test owner pass!'
OPERATOR = 'short'
VIEWER = 'long-Airflow-smoke-password-' * 8
RESET_PASSWORD = 'Fresh deployment smoke-test passphrase'
PORT_OPTIONS = ['--port', '15000', '--airflow-port', '18080']
WEB = 'http://127.0.0.1:15000'
AIRFLOW = 'http://127.0.0.1:18080'


def csrf(text):
    return re.search(r'name="csrf" value="([^"]+)"', text)[1]


def wait_for(condition, message):
    for _ in range(80):
        try:
            if condition():
                return
        except requests.RequestException:
            pass
        time.sleep(2)
    raise AssertionError(message)


def launch(root, password, first=False):
    args = PORT_OPTIONS.copy()
    if not first:
        args.append('--no-build')
    child = pexpect.spawn('./start.sh', args, cwd=str(root), encoding='utf-8', timeout=240)
    try:
        child.expect('Choose \\[1\\]: ')
        child.sendline('')
        child.expect('Master password: ' if not first else 'Set master password: ')
        child.sendline(password)
        if first:
            child.expect('Confirm master password: ')
            child.sendline(password)
        child.expect('Leave this terminal open')
        return child
    except (pexpect.EOF, pexpect.TIMEOUT):
        print(child.before[-9000:])
        stop(child)
        raise


def stop(child):
    if child is not None and child.isalive():
        child.sendintr()
        try:
            child.expect(pexpect.EOF, timeout=100)
        finally:
            child.close(force=True)


def run(root, dags_only=False):
    session = requests.Session()

    def get(path, **kwargs):
        return session.get(WEB + path, timeout=45, **kwargs)

    def page():
        response = get('/manager/')
        response.raise_for_status()
        return response.text

    def login(password):
        form = get('/login')
        return session.post(WEB + '/login', data={'csrf': csrf(form.text), 'master': password}, timeout=45)

    def post(action, data=None, files=None):
        response = session.post(WEB + '/manager/' + action, data={'csrf': csrf(page()), **(data or {})}, files=files, timeout=65)
        response.raise_for_status()
        return response.text

    def contains(expected, response):
        assert expected in response, re.findall(r'<p role="(?:status|alert)"[^>]*>(.*?)</p>', response)

    def has_totals():
        text = get('/dashboard/').text
        return 'Total students: 2' in text and 'Total employees: 5' in text

    child = None
    try:
        child = launch(root, MASTER, first=True)
        assert get('/dashboard/', allow_redirects=False).headers['Location'] == '/login'
        assert get('/manager/', allow_redirects=False).headers['Location'] == '/login'
        assert login('wrong').status_code == 401
        assert login(MASTER).ok
        wait_for(lambda: 'No import runs to show' in page() and '<p role="alert"' not in page(), 'Airflow did not become ready')
        contains('Reset password for operator', post('reset-user', {'username': 'operator', 'password': OPERATOR}))
        contains('Created Airflow account reader', post('create-user', {'username': 'reader', 'role': 'Viewer', 'password': OPERATOR}))
        result = requests.post(AIRFLOW + '/auth/token', json={'username': 'reader', 'password': OPERATOR}, timeout=15)
        assert result.status_code == 201, result.status_code
        html = post('reset-user', {'username': 'reader', 'password': VIEWER, 'save_password': 'yes'})
        contains('Reset password for reader', html)
        assert 'Show password for Airflow user reader' in html and VIEWER not in html
        payload = {'csrf': csrf(html), 'kind': 'airflow-user', 'name': 'reader', 'master': MASTER}
        reveal = session.post(WEB + '/manager/credentials/reveal', data=payload, timeout=15)
        assert reveal.json() == {'password': VIEWER}
        for name, password in (('operator', OPERATOR), ('reader', VIEWER)):
            result = requests.post(AIRFLOW + '/auth/token', json={'username': name, 'password': password}, timeout=15)
            assert result.status_code == 201, result.status_code
        expected_dags = {'unianalytics_import', 'load_1C_data_dag', 'load_to_database', 'cleaner_dag'}
        for name, password in (('operator', OPERATOR), ('reader', VIEWER)):
            auth = requests.post(AIRFLOW + '/auth/token', json={'username': name, 'password': password}, timeout=15)
            auth.raise_for_status()
            headers = {'Authorization': 'Bearer ' + auth.json()['access_token']}

            def sees_all_dags():
                result = requests.get(AIRFLOW + '/api/v2/dags', headers=headers, timeout=15)
                result.raise_for_status()
                return expected_dags <= {dag['dag_id'] for dag in result.json()['dags']}

            wait_for(sees_all_dags, f'{name} cannot see all UniAnalytics DAGs')
        contains('Removed Airflow account reader', post('delete-user', {'username': 'reader'}))
        assert session.post(WEB + '/manager/credentials/reveal', data=payload, timeout=15).status_code == 404
        result = requests.post(AIRFLOW + '/auth/token', json={'username': 'reader', 'password': VIEWER}, timeout=15)
        assert result.status_code in (401, 403), result.status_code
        print('Protected routes and Airflow user management passed', flush=True)

        contains('invalid UUID', post('upload', {'name': 'students_load.csv'}, {'csv': ('bad.csv', 'ФизическоеЛицо_Key\nnot-a-uuid\n')}))
        for name in ('students_load.csv', 'employes_load.csv'):
            with (root / 'examples' / 'hand_load' / (name + '.example')).open('rb') as source:
                contains('Saved ' + name, post('upload', {'name': name}, {'csv': (name, source, 'text/csv')}))
        contains('Import queued', post('import'))
        wait_for(has_totals, 'CSV import did not reach the dashboard')
        assert get('/dashboard/static/css/style.css').ok and get('/dashboard/plotly.min.js').ok
        wait_for(lambda: '>success<' in page(), 'Airflow run did not finish')
        text = get('/language/ru?page=dashboard').text
        assert '<html lang="ru">' in text and 'Всего студентов: 2' in text
        assert 'Импорт данных' in page()
        assert '<html lang="en">' in get('/language/en?page=manager').text and has_totals()
        print('CSV validation, real Airflow import and bilingual dashboard totals passed', flush=True)

        auth = requests.post(AIRFLOW + '/auth/token', json={'username': 'operator', 'password': OPERATOR}, timeout=15)
        auth.raise_for_status()
        operator = {'Authorization': 'Bearer ' + auth.json()['access_token']}

        def trigger_and_wait(dag):
            runs = f'{AIRFLOW}/api/v2/dags/{dag}/dagRuns'
            result = requests.post(runs, headers=operator, json={'logical_date': None}, timeout=15)
            result.raise_for_status()
            run_id = result.json()['dag_run_id']

            def done():
                result = requests.get(f'{runs}/{quote(run_id, safe="")}', headers=operator, timeout=15)
                result.raise_for_status()
                state = result.json()['state']
                assert state != 'failed', f'{dag} run failed: {run_id}'
                return state == 'success'

            wait_for(done, f'{dag} did not finish')
            print(f'{dag} ran successfully', flush=True)

        def in_scheduler(code):
            return subprocess.check_output(['docker', 'exec', project_name(root) + '-airflow-scheduler-1',
                                            'python', '-c', code], text=True).strip()

        in_scheduler("from pathlib import Path\n"
                     "base = Path('/opt/airflow/private-data')\n"
                     "for ext in ('json', 'xlsx'):\n"
                     "    folder = base / ext\n"
                     "    folder.mkdir(exist_ok=True)\n"
                     "    for i in range(11):\n"
                     "        (folder / f'students_smoke_{i:02}.{ext}').write_text('[]')\n"
                     "    (folder / f'unrelated.{ext}').write_text('keep')\n")
        trigger_and_wait('load_1C_data_dag')  # no real source configured: extraction tasks skip HTTP
        trigger_and_wait('load_to_database')
        assert has_totals()
        trigger_and_wait('cleaner_dag')
        assert in_scheduler("from pathlib import Path\n"
                            "base = Path('/opt/airflow/private-data')\n"
                            "for ext in ('json', 'xlsx'):\n"
                            "    folder = base / ext\n"
                            "    print(len(list(folder.glob(f'students_smoke_*.{ext}'))), (folder / f'unrelated.{ext}').exists())\n"
                            "print((base / 'hand_load' / 'students_load.csv').is_file())\n") == '10 True\n10 True\nTrue'
        print('All four DAGs passed, including JSON/Excel retention and CSV preservation', flush=True)
        if dags_only:
            return

        contains('Database credential change queued', post('rotate-db', {'role': 'metadata', 'password': 'short-db'}))
        wait_for(lambda: 'Service credentials applied.' in page() and '<p role="alert"' not in page(), 'Database rotation did not finish')
        assert has_totals()
        contains('Airflow service password change queued', post('rotate-airflow-service'))
        wait_for(lambda: 'Service credentials applied.' in page() and '<p role="alert"' not in page(), 'Airflow password rotation did not finish')
        print('Database and internal Airflow credential rotations passed', flush=True)
        contains('Enter the master password', post('master', {'current': MASTER, 'new': NEW, 'confirm': NEW}))
        assert get('/dashboard/', allow_redirects=False).status_code == 302
        stop(child)
        child = None
        assert not any(Path('/dev/shm').glob(f'{project_name(root)}-*'))
        child = launch(root, NEW)
        assert login(MASTER).status_code == 401
        assert login(NEW).ok
        assert has_totals()
        print('Database rotation, master password change and restart passed', flush=True)
        stop(child)
        child = None

        def interactive(mode, steps, expected, *, exits=False):
            process = pexpect.spawn('./start.sh', [mode, *PORT_OPTIONS, '--no-build'], cwd=str(root),
                                    encoding='utf-8', timeout=240)
            try:
                for prompt, answer in steps:
                    process.expect_exact(prompt)
                    process.sendline(answer)
                process.expect_exact(expected)
                if exits:
                    process.expect(pexpect.EOF)
                    process.close()
                return process
            except (pexpect.EOF, pexpect.TIMEOUT):
                print(process.before[-9000:])
                stop(process)
                raise

        wrong = interactive('background', [('Master password: ', MASTER)], 'Incorrect master password or damaged vault.', exits=True)
        assert wrong.exitstatus == 1
        background = interactive('background', [('Master password: ', NEW)], 'Running in background.', exits=True)
        assert background.exitstatus == 0 and login(NEW).ok and has_totals()
        restarted = subprocess.run(['./start.sh', 'restart'], cwd=root, stdin=subprocess.DEVNULL,
                                   capture_output=True, text=True, check=True, timeout=240)
        assert 'Background deployment restarted.' in restarted.stdout
        assert get('/dashboard/', allow_redirects=False).headers['Location'] == '/login'
        assert login(NEW).ok and has_totals()
        cancelled = interactive('reset', [('Type ERASE to continue: ', 'no')], 'Reset cancelled.', exits=True)
        assert cancelled.exitstatus == 0 and has_totals()
        print('Background start and restart preserve data; cancelling reset changes nothing', flush=True)

        stopped = subprocess.run(['./start.sh', 'stop'], cwd=root, stdin=subprocess.DEVNULL,
                                 capture_output=True, text=True, check=True, timeout=240)
        assert 'Background deployment stopped and locked.' in stopped.stdout
        stale_restart = subprocess.run(['./start.sh', 'restart'], cwd=root, stdin=subprocess.DEVNULL,
                                       capture_output=True, text=True, timeout=10)
        assert stale_restart.returncode == 1 and 'No background deployment is running' in stale_restart.stderr
        assert interactive('background', [('Master password: ', NEW)], 'Running in background.', exits=True).exitstatus == 0
        assert login(NEW).ok and has_totals()
        print('Background stop locks the deployment without losing data', flush=True)

        child = interactive('reset', [('Type ERASE to continue: ', 'ERASE'), ('Set master password: ', RESET_PASSWORD),
                           ('Confirm master password: ', RESET_PASSWORD)], 'Leave this terminal open.')
        assert get('/dashboard/', allow_redirects=False).headers['Location'] == '/login'
        assert login(NEW).status_code == 401 and login(RESET_PASSWORD).ok
        assert 'No import runs to show.' in page()
        dashboard = get('/dashboard/').text
        assert 'Total students: 0' in dashboard and 'Total employees: 0' in dashboard
        result = requests.post(AIRFLOW + '/auth/token', json={'username': 'operator', 'password': OPERATOR}, timeout=15)
        assert result.status_code in (401, 403)
        print('Confirmed reset erased accounts, sessions, imports and analytics and accepted a new master password', flush=True)
    finally:
        stop(child)
        subprocess.run(['./start.sh', 'stop'], cwd=root, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=240, check=False)


def project_name(root):
    return 'unianalytics-' + hashlib.sha256(str(root / '.private').encode()).hexdigest()[:12]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dags-only', action='store_true', help='stop after testing all import and cleanup DAGs')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='unianalytics-smoke-') as directory:
        root = Path(directory)
        for name in ('.dockerignore', 'Dockerfile', 'docker-compose.yml', 'app.py', 'database.py', 'manager.py', 'vault.py', 'i18n.py',
                     'deploy.py', 'start.sh', 'private_requirements.txt', 'requirements.txt', 'dags', 'docker', 'examples', 'static', 'templates'):
            source = ROOT / name
            if source.is_dir():
                shutil.copytree(source, root / name, ignore=shutil.ignore_patterns('__pycache__'))
            else:
                shutil.copy2(source, root / name)
        project = project_name(root)
        try:
            run(root, dags_only=args.dags_only)
        finally:
            # Only freshly created, test-specific containers, networks and volumes.
            label = f'label=com.docker.compose.project={project}'
            for kind in ('container', 'network', 'volume'):
                flags = ['-a'] if kind == 'container' else []
                targets = subprocess.check_output(['docker', kind, 'ls', '-q', '--filter', label, *flags], text=True).splitlines()
                if targets:
                    subprocess.run(['docker', kind, 'rm', *(['-f'] if flags else []), *targets],
                                   check=True, stdout=subprocess.DEVNULL)
