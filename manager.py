"""Owner login, administration, and the only browser entry point to the dashboard."""

import csv
import io
import json
import os
import re
import secrets
import threading
import time
from collections import deque
from datetime import timedelta
from pathlib import Path
from urllib.parse import quote, urlsplit
from uuid import UUID

import requests
from flask import Flask, Response, abort, flash, jsonify, redirect, render_template, request, send_from_directory, session, url_for

from i18n import LANGUAGES, LANGUAGE_COOKIE, LANGUAGE_HEADER, language_or_default, translate
from unianalytics_etl.load import normalize_value
from unianalytics_etl.schema import PERSON_KEY, TABLES
from vault import Vault, random_password, valid_password, write_atomic

DAG = '/api/v2/dags/unianalytics_import'
USERS = '/auth/fab/v1/users'
SERVICE_ACCOUNT = 'unianalytics_service'
DB_ROLES = {'metadata': ('airflow-db / airflow', 'airflow'), 'analytics-admin': ('data-db / unianalytics', 'analytics_admin'),
            'loader': ('data-db / unianalytics', 'analytics_loader'), 'reader': ('data-db / unianalytics', 'analytics_reader')}
FILES = {f'{entity}_{action}.csv': (entity, action) for entity in TABLES for action in ('load', 'delete')}
DASHBOARD = {'dashboard/', 'dashboard/plotly.min.js', 'dashboard/static/css/style.css', 'dashboard/static/css/manager.css'}


class UserError(ValueError):
    def __init__(self, message, **params):
        self.message, self.params = message, params
        super().__init__(message.format(**params) if params else message)


class Airflow:
    def __init__(self, password, base='http://airflow-api:8080'):
        self.base = base
        self.password = password
        self.headers = None

    def call(self, method, path, **kwargs):
        try:
            if self.headers is None:
                response = requests.post(f'{self.base}/auth/token', json={'username': SERVICE_ACCOUNT, 'password': self.password},
                                         timeout=8, allow_redirects=False)
                if not response.ok:
                    raise UserError('Airflow rejected the manager service login.')
                self.headers = {'Authorization': 'Bearer ' + response.json()['access_token']}
            result = requests.request(method, self.base + path, headers=self.headers, timeout=12,
                                      allow_redirects=False, **kwargs)
            if not 200 <= result.status_code < 300:
                raise UserError('Airflow did not accept the operation (HTTP {status}).', status=result.status_code)
            return result.json() if result.content else {}
        except (requests.RequestException, KeyError, ValueError) as exc:
            if isinstance(exc, UserError):
                raise
            raise UserError('Airflow did not respond. Check that it is running and try again.') from None

    def recent(self):
        return self.call('GET', DAG + '/dagRuns', params={'limit': 10, 'order_by': '-id'})['dag_runs']

    def busy(self):
        return any(self.call('GET', DAG + '/dagRuns', params={'limit': 1, 'state': state})['dag_runs']
                   for state in ('queued', 'running'))

    def users(self):
        users, offset = [], 0
        while True:
            page = self.call('GET', USERS, params={'limit': 100, 'offset': offset})
            users.extend(page['users'])
            offset += len(page['users'])
            if offset >= page['total_entries'] or not page['users']:
                return users


def check_csv(name, data):
    entity, action = FILES[name]
    limit = len(data)
    if not limit:
        raise UserError('Upload a nonempty UTF-8 CSV.')
    try:
        rows = csv.reader(io.StringIO(data.decode('utf-8-sig'), newline=''), strict=True)
        headers = next(rows, [])
        allowed = TABLES[entity] if action == 'load' else [PERSON_KEY]
        if PERSON_KEY not in headers or len(headers) != len(set(headers)) or any(h not in allowed for h in headers):
            raise UserError('Invalid headers. Use the {name} template and keep {key}.', name=name, key=PERSON_KEY)
        found = set()
        for row in rows:
            if len(row) != len(headers):
                raise UserError('Line {line}: wrong number of columns.', line=rows.line_num)
            fields = dict(zip(headers, row))
            try:
                key = UUID(fields[PERSON_KEY])
            except ValueError:
                raise UserError('Line {line}: invalid UUID.', line=rows.line_num) from None
            if key in found:
                raise UserError('Line {line}: duplicate UUID.', line=rows.line_num)
            found.add(key)
            for column, value in fields.items():
                if column != PERSON_KEY and value:
                    try:
                        if '\x00' in value:
                            raise ValueError()
                        normalize_value(value, TABLES[entity][column])
                    except (ValueError, ArithmeticError):
                        raise UserError('Line {line}: invalid value for {column}.', line=rows.line_num, column=column) from None
    except (csv.Error, UnicodeError):
        raise UserError('Invalid CSV. Save as comma-separated UTF-8.') from None
    return len(found)


def source_url(value):
    try:
        url = urlsplit(value)
        _ = url.port
        if url.scheme == 'https' and url.hostname and not any((url.username is not None, url.query, url.fragment)):
            return value
    except ValueError:
        pass
    raise UserError('Use an HTTPS endpoint without embedded credentials, query parameters or fragments.')


def create_app(state_dir='/state', runtime_dir='/run/uni-manager', imports_dir='/imports', airflow_factory=Airflow):
    app = Flask(__name__, static_folder=None)
    runtime = Path(runtime_dir)
    vault = Vault(Path(state_dir) / 'credentials.json')
    key = (runtime / 'vault-key').read_bytes()
    hand_load = Path(imports_dir) / 'hand_load'
    failures = deque()
    auth_lock, mutation_lock = threading.Lock(), threading.Lock()
    https_host = os.getenv('UNI_HTTPS_HOST')
    allowed_hosts = ['127.0.0.1', 'localhost'] + ([https_host.lower()] if https_host else [])
    app.config.update(SECRET_KEY=(runtime / 'session-key').read_bytes(), SESSION_COOKIE_NAME='unianalytics_session',
                      TRUSTED_HOSTS=allowed_hosts, SESSION_COOKIE_SECURE=bool(https_host), SESSION_COOKIE_HTTPONLY=True,
                      SESSION_COOKIE_SAMESITE='Strict', PERMANENT_SESSION_LIFETIME=timedelta(hours=4),
                      SESSION_REFRESH_EACH_REQUEST=False, MAX_CONTENT_LENGTH=10 * 1024 * 1024)

    def current_language():
        return language_or_default(request.cookies.get(LANGUAGE_COOKIE))

    def t(message, **params):
        return translate(current_language(), message, **params)

    @app.context_processor
    def locale():
        return {'language': current_language(), 'languages': LANGUAGES, 't': t}

    def db_status():
        try:
            return json.loads((runtime / 'db-status.json').read_text())
        except FileNotFoundError:
            return {'revision': -1, 'error': False}

    def form(name):
        return request.form.get(name, '')

    def verify_master():
        with auth_lock:
            since = time.monotonic() - 60
            while failures and failures[0] < since:
                failures.popleft()
            if len(failures) >= 5:
                return None, 'Too many attempts. Try again in one minute.', 429
            doc = vault.envelope()
            if not vault.verify(form('master'), doc):
                failures.append(time.monotonic())
                return None, 'Incorrect master password.', 401
            failures.clear()
            return doc, None, 200

    def airflow(data):
        return airflow_factory(data['airflow_service'])

    def active(client):
        if client.busy():
            raise UserError('An import is queued or running. Wait for it to finish.')

    def new_password():
        candidate = form('password')
        if not valid_password(candidate):
            raise UserError('The password must not be empty or contain control characters.')
        return candidate

    def username():
        name = form('username').strip()
        if not re.fullmatch(r'[A-Za-z0-9_.-]{1,48}', name) or name.casefold() == SERVICE_ACCOUNT or name in {'.', '..'}:
            raise UserError('Enter a valid Airflow username (letters, digits, underscore, dot or hyphen).')
        return name

    def save_airflow_password(name, password=None):
        def change_password_copy(data):
            passwords = data.setdefault('airflow_user_passwords', {})
            if password is None:
                passwords.pop(name, None)
            else:
                passwords[name] = password
        vault.update(key, change_password_copy)

    @app.before_request
    def check_auth():
        if not (runtime / 'session-key').is_file():
            abort(503)
        if request.endpoint in {'health', 'manager_styles', 'set_language'}:
            return
        if request.method == 'POST':
            token = session.get('csrf', '')
            if not token or not secrets.compare_digest(token.encode(), form('csrf').encode()):
                abort(403)
        if request.endpoint != 'login' and session.get('auth') != vault.data(key)['auth_revision']:
            if request.endpoint == 'reveal_credential':
                return jsonify(error=t('Your session expired. Sign in again.')), 401
            return redirect(url_for('login'))

    @app.after_request
    def headers(response):
        response.headers.update({'Cache-Control': 'private, no-store', 'X-Content-Type-Options': 'nosniff',
                                 'Referrer-Policy': 'no-referrer', 'X-Frame-Options': 'DENY'})
        if response.mimetype in {'text/html', 'application/json'}:
            response.headers['Content-Language'] = current_language()
        scripts = "'self' 'unsafe-inline' blob:" if request.endpoint == 'dashboard' else "'self'"
        styles = "'self' 'unsafe-inline'" if request.endpoint == 'dashboard' else "'self'"
        response.headers['Content-Security-Policy'] = (f"default-src 'none'; script-src {scripts}; "
            f"style-src {styles}; img-src 'self' data: blob:; font-src 'self' data:; "
            "connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
        return response

    @app.get('/health')
    def health():
        vault.data(key)
        return 'OK\n'

    @app.get('/language/<language>')
    def set_language(language):
        if language not in LANGUAGES:
            abort(404)
        # This only changes a display preference. Never accept an arbitrary redirect URL.
        destination = {'login': url_for('login'), 'manager': url_for('index'), 'dashboard': '/dashboard/'}
        response = redirect(destination.get(request.args.get('page'), destination['manager']))
        response.set_cookie(LANGUAGE_COOKIE, language, max_age=365 * 86400, httponly=True,
                            secure=bool(https_host), samesite='Strict')
        return response

    @app.get('/manager/manager.css')
    def manager_styles():
        return send_from_directory(Path(app.root_path) / 'static' / 'css', 'manager.css')

    @app.get('/manager/credentials.js')
    def manager_credential_script():
        return send_from_directory(Path(app.root_path) / 'static' / 'js', 'credentials.js')

    @app.route('/login', methods=['GET', 'POST'])
    def login():
        error, status = None, 200
        if request.method == 'POST':
            doc, error, status = verify_master()
            if doc:
                session.clear()
                session.update(auth=vault.data(key, doc)['auth_revision'], csrf=random_password())
                session.permanent = True
                return redirect(url_for('index'))
        session.setdefault('csrf', random_password())
        return render_template('manager_login.html', error=t(error) if error else None), status

    @app.post('/manager/credentials/reveal')
    def reveal_credential():
        kind, name = form('kind'), form('name')
        with mutation_lock:
            doc, error, status = verify_master()
            if not doc:
                return jsonify(error=t(error)), status
            data = vault.data(key, doc)
            if session.get('auth') != data['auth_revision']:
                return jsonify(error=t('Your session expired. Sign in again.')), 401
            if kind == 'source' and name in data['sources']:
                return jsonify(password=data['sources'][name]['password'])
            if kind == 'airflow-user' and name in data.get('airflow_user_passwords', {}):
                return jsonify(password=data['airflow_user_passwords'][name])
            if (kind == 'database' and name in DB_ROLES) or (kind == 'airflow-service' and name == SERVICE_ACCOUNT):
                if db_status()['revision'] != data['db_revision']:
                    return jsonify(error=t('Wait for the credential change to finish before revealing the password.')), 409
                return jsonify(password=data['db'][name] if kind == 'database' else data['airflow_service'])
            return jsonify(error=t('No saved password to reveal.')), 404

    @app.post('/logout')
    def logout():
        session.clear()
        return redirect(url_for('login'))

    @app.get('/')
    @app.get('/manager/')
    def index():
        data = vault.data(key)
        client = airflow(data)
        users, runs, errors = [], [], []
        for getter, target in ((client.recent, runs), (client.users, users)):
            try:
                target.extend(getter())
            except UserError as exc:
                errors.append(t(exc.message, **exc.params))
        public = {entity: {field: profile.get(field, '') for field in ('url', 'login')}
                  for entity, profile in data['sources'].items()}
        return render_template('manager.html', users=users, runs=runs, warnings=sorted(set(errors)), profiles=public,
                               files=FILES, roles=DB_ROLES, status=db_status(), desired=data['db_revision'],
                               service_account=SERVICE_ACCOUNT, saved_users=set(data.get('airflow_user_passwords', {})),
                               airflow_url=os.getenv('UNI_AIRFLOW_URL', ''))

    @app.get('/manager/templates/<name>')
    def template(name):
        if name not in FILES:
            abort(404)
        return send_from_directory(Path(app.root_path) / 'examples' / 'hand_load', name + '.example',
                                   as_attachment=True, download_name=name)

    @app.get('/dashboard')
    def dashboard_redirect():
        return redirect('/dashboard/')

    @app.get('/dashboard/<path:resource>')
    @app.get('/dashboard/', defaults={'resource': ''})
    def dashboard(resource):
        path = 'dashboard/' + resource
        if path not in DASHBOARD:
            abort(404)
        try:
            upstream = requests.get(f'http://dashboard:5000/{path}', timeout=15, allow_redirects=False,
                                    headers={'X-UniAnalytics-Gateway': (runtime / 'gateway-token').read_text(),
                                             LANGUAGE_HEADER: current_language()})
            if upstream.status_code == 200:
                return Response(upstream.content, content_type=upstream.headers['Content-Type'])
        except (requests.RequestException, KeyError):
            pass
        return Response(t('Dashboard unavailable. Check database status in Manager.'), status=503)

    @app.post('/manager/<action>')
    def change(action):
        try:
            with mutation_lock:
                data = vault.data(key)
                if session.get('auth') != data['auth_revision']:
                    return redirect(url_for('login'))
                client = airflow(data)
                if action in {'upload', 'import', 'source', 'rotate-db', 'rotate-airflow-service'}:
                    if db_status()['revision'] != data['db_revision']:
                        raise UserError('Wait for the credential change to finish, or restart if it failed.')
                    active(client)
                if action == 'upload':
                    name, upload = form('name'), request.files.get('csv')
                    if name not in FILES or upload is None:
                        raise UserError('Choose an input type and a CSV file.')
                    contents = upload.read()
                    count = check_csv(name, contents)
                    hand_load.mkdir(mode=0o700, exist_ok=True)
                    write_atomic(hand_load / name, contents)
                    flash(t('Saved {name}: {count} row(s). Run an import to update the dashboard.', name=name, count=count))
                elif action == 'import':
                    include = form('include_1c') == 'yes'
                    if include and not data['sources']:
                        raise UserError('Configure a 1C connection first, or run a CSV-only import.')
                    if include and (runtime / 'source-revision').read_text() != str(data.get('source_revision', 0)):
                        raise UserError('Connection settings are still being applied. Try again in a moment.')
                    client.call('PATCH', DAG, json={'is_paused': False})
                    client.call('POST', DAG + '/dagRuns', json={'logical_date': None, 'conf': {'include_1c': include}})
                    flash(t('Import queued. Refresh this page to see its status.'))
                elif action == 'source':
                    entity = form('entity')
                    if entity not in TABLES:
                        abort(400)
                    if form('operation') == 'remove':
                        profile = None
                    else:
                        url, user = source_url(form('url').strip()), form('login').strip()
                        previous = data['sources'].get(entity, {})
                        password = form('password')
                        if not password and (url, user) == (previous.get('url'), previous.get('login')):
                            password = previous.get('password', '')
                        if not user or not password:
                            raise UserError('Enter the username and password for this 1C connection.')
                        try:
                            auth = (user, password)
                            with requests.get(url, auth=auth, params={'$top': 1, '$format': 'json'}, stream=True,
                                              timeout=(5, 12), allow_redirects=False) as response:
                                if response.status_code != 200 or 'json' not in response.headers.get('Content-Type', '').lower():
                                    raise UserError('1C did not return an OData JSON response (HTTP {status}).', status=response.status_code)
                        except (requests.RequestException, UnicodeError):
                            raise UserError('Could not reach 1C using HTTPS and the supplied credentials.') from None
                        profile = {'url': url, 'login': user, 'password': password}

                    def update_source(doc):
                        if profile is None:
                            doc['sources'].pop(entity, None)
                        else:
                            doc['sources'][entity] = profile
                        doc['source_revision'] = doc.get('source_revision', 0) + 1
                    vault.update(key, update_source)
                    flash(t('1C settings saved.' if profile else 'Connection removed. Existing JSON exports are not deleted.'))
                elif action == 'rotate-db':
                    role = form('role')
                    if role not in DB_ROLES:
                        abort(400)
                    password = new_password() if form('password') else random_password()
                    if not re.fullmatch(r'[A-Za-z0-9_-]+', password):
                        raise UserError('Database passwords can use letters, digits, underscores and hyphens only.')

                    def rotate(doc):
                        doc['db'][role] = password
                        doc['db_revision'] += 1
                    vault.update(key, rotate)
                    flash(t('Database credential change queued. Airflow and the dashboard will briefly restart.'))
                elif action == 'rotate-airflow-service':
                    def rotate_internal(doc):
                        doc['airflow_service'] = random_password()
                        doc['airflow_jwt'] = random_password()
                        doc['db_revision'] += 1
                    vault.update(key, rotate_internal)
                    flash(t('Airflow service password change queued. The new password will not be displayed.'))
                elif action == 'create-user':
                    name, role = username(), form('role')
                    if role not in {'Viewer', 'User', 'Op', 'Admin'}:
                        abort(400)
                    password = new_password()
                    client.call('POST', USERS, json={'username': name, 'first_name': name, 'last_name': 'Airflow',
                                'email': f'{name}@example.invalid', 'roles': [{'name': role}], 'password': password})
                    if form('save_password') == 'yes':
                        save_airflow_password(name, password)
                    elif name in data.get('airflow_user_passwords', {}):
                        save_airflow_password(name)
                    flash(t('Created Airflow account {name}.', name=name))
                elif action == 'reset-user':
                    name, password = username(), new_password()
                    # Discard before changing Airflow so an interrupted reset can't leave a stale copy.
                    if name in data.get('airflow_user_passwords', {}):
                        save_airflow_password(name)
                    client.call('PATCH', f'{USERS}/{quote(name, safe="")}', json={'password': password})
                    if form('save_password') == 'yes':
                        save_airflow_password(name, password)
                    flash(t('Reset password for {name}.', name=name))
                elif action == 'delete-user':
                    name = username()
                    if name == 'operator':
                        raise UserError('The default operator can be reset but not removed.')
                    if name in data.get('airflow_user_passwords', {}):
                        save_airflow_password(name)
                    client.call('DELETE', f'{USERS}/{quote(name, safe="")}')
                    flash(t('Removed Airflow account {name}.', name=name))
                elif action == 'master':
                    candidate = form('new')
                    if candidate != form('confirm'):
                        raise UserError('New master passwords do not match.')
                    try:
                        vault.change_password(key, form('current'), candidate)
                    except ValueError as exc:
                        raise UserError(str(exc)) from None
                    session.clear()
                    return redirect(url_for('login'))
                else:
                    abort(404)
        except UserError as exc:
            flash(t(exc.message, **exc.params), 'error')
        return redirect(url_for('index'))

    return app
