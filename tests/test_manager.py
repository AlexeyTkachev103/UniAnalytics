import io
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

from manager import Airflow, create_app, source_url, UserError
from vault import Vault

MASTER = 'test master password only'
NEW = 'a different password only'


@pytest.fixture
def deployment(tmp_path):
    runtime, state, data = (tmp_path / part for part in ('runtime', 'state', 'data'))
    for directory in (runtime, state, data):
        directory.mkdir()
    vault = Vault(state / 'credentials.json')
    key = vault.create(MASTER)
    for file, value in {'vault-key': key, 'session-key': b'signing-key', 'gateway-token': b'gateway-token',
                        'db-status.json': b'{"revision": 0, "error": false}'}.items():
        (runtime / file).write_bytes(value)
    airflow = Mock(spec=Airflow)
    airflow.recent.return_value = []
    airflow.users.return_value = []
    airflow.busy.return_value = False
    app = create_app(state, runtime, data, lambda _: airflow)
    app.testing = True
    return SimpleNamespace(app=app, data=data, vault=vault, key=key, airflow=airflow, runtime=runtime)


def token(client):
    with client.session_transaction() as browser:
        return browser['csrf']


def sign_in(client, password=MASTER):
    client.get('/login')
    return client.post('/login', data={'csrf': token(client), 'master': password})


def test_responsive_styles_are_available_before_sign_in(deployment):
    client = deployment.app.test_client()
    login = client.get('/login')
    assert b'width=device-width' in login.data
    assert b'href="/manager/manager.css"' in login.data
    assert "style-src 'self';" in login.headers['Content-Security-Policy']
    styles = client.get('/manager/manager.css')
    assert styles.status_code == 200 and styles.mimetype == 'text/css'
    assert b'@media' in styles.data
    assert client.get('/static/css/style.css').location == '/login'
    sign_in(client)
    assert b'href="/manager/manager.css"' in client.get('/manager/').data


def test_dashboard_and_templates_require_login(deployment, monkeypatch):
    requests = Mock()
    monkeypatch.setattr('manager.requests', requests)
    client = deployment.app.test_client()
    for path in ('/manager/', '/dashboard/', '/dashboard/plotly.min.js', '/manager/templates/students_load.csv'):
        assert client.get(path).location == '/login'
    requests.get.assert_not_called()
    sign_in(client)
    requests.get.return_value = SimpleNamespace(status_code=200, content=b'private', headers={'Content-Type': 'text/html'})
    response = client.get('/dashboard/')
    assert response.data == b'private' and 'no-store' in response.headers['Cache-Control']
    assert requests.get.call_args.kwargs['headers'] == {'X-UniAnalytics-Gateway': 'gateway-token', 'X-UniAnalytics-Language': 'en'}
    assert client.get('/dashboard/other').status_code == 404
    assert client.get('/manager/templates/students_load.csv').status_code == 200


def test_language_preference_persists_across_login_and_reaches_dashboard(deployment, monkeypatch):
    gateway = Mock()
    gateway.get.return_value = SimpleNamespace(status_code=200, content=b'dashboard', headers={'Content-Type': 'text/html'})
    monkeypatch.setattr('manager.requests', gateway)
    client = deployment.app.test_client()
    assert client.get('/language/de?page=login').status_code == 404
    switched = client.get('/language/ru?page=login', follow_redirects=True)
    assert b'lang="ru"' in switched.data and 'Мастер-пароль'.encode() in switched.data
    assert 'Неверный мастер-пароль.'.encode() in sign_in(client, 'wrong').data
    sign_in(client)
    manager = client.get('/manager/').data
    assert 'Импорт данных'.encode() in manager and 'Показать пароль'.encode() in manager
    assert b'<option value="Viewer">' + 'Наблюдатель'.encode() in manager
    result = client.post('/manager/credentials/reveal', data={'csrf': token(client), 'master': 'bad'})
    assert result.json == {'error': 'Неверный мастер-пароль.'}
    assert client.get('/dashboard/').status_code == 200
    assert gateway.get.call_args.kwargs['headers']['X-UniAnalytics-Language'] == 'ru'
    result = client.get('/language/en?page=https://example.invalid')
    assert result.location == '/manager/'
    assert b'lang="en"' in client.get('/manager/').data


def test_removing_runtime_secrets_locks_existing_session(deployment):
    client = deployment.app.test_client()
    sign_in(client)
    (deployment.runtime / 'session-key').unlink()
    assert client.get('/manager/').status_code == 503
    assert client.get('/dashboard/').status_code == 503


@pytest.mark.parametrize('new_password', [NEW, 'x', '長い' * 100])
def test_master_rotation_revokes_sessions(deployment, new_password):
    first, second = deployment.app.test_client(), deployment.app.test_client()
    sign_in(first)
    sign_in(second)
    result = first.post('/manager/master', data={'csrf': token(first), 'current': MASTER,
                                                  'new': new_password, 'confirm': new_password})
    assert result.location == '/login'
    assert second.get('/manager/').location == '/login'
    assert sign_in(second, MASTER).status_code == 401
    assert sign_in(second, new_password).status_code == 302
    assert deployment.vault.unlock(new_password) == deployment.key
    with pytest.raises(ValueError):
        deployment.vault.unlock(MASTER)


def test_empty_master_password_is_rejected(tmp_path):
    vault = Vault(tmp_path / 'credentials.json')
    with pytest.raises(ValueError, match='must not be empty'):
        vault.create('')
    assert not vault.path.exists()


def test_upload_validation_csrf_and_import(deployment):
    client = deployment.app.test_client()
    sign_in(client)
    assert client.post('/manager/import', data={}).status_code == 403
    test_csv = Path('examples/hand_load/students_load.csv.example').read_bytes()
    payload = {'csrf': token(client), 'name': 'students_load.csv'}
    destination = deployment.data / 'hand_load/students_load.csv'
    def upload(body):
        return client.post('/manager/upload', data={**payload, 'csv': (io.BytesIO(body), '../../wrong.csv')},
                           follow_redirects=True)
    assert b'Saved students_load.csv' in upload(test_csv).data
    assert destination.read_bytes() == test_csv
    assert destination.stat().st_mode & 0o077 == 0
    assert b'invalid UUID' in upload('ФизическоеЛицо_Key\nwrong\n'.encode()).data
    assert destination.read_bytes() == test_csv
    deployment.airflow.busy.return_value = True
    assert b'queued or running' in upload(test_csv).data
    deployment.airflow.busy.return_value = False
    client.post('/manager/import', data={'csrf': token(client)})
    assert deployment.airflow.call.call_args.kwargs['json']['conf'] == {'include_1c': False}


@pytest.mark.parametrize('action', ['create-user', 'reset-user'])
@pytest.mark.parametrize('password', ['x', '長い' * 100])
def test_airflow_passwords_have_no_length_restriction(deployment, action, password):
    client = deployment.app.test_client()
    sign_in(client)
    html = client.get('/manager/').data
    assert b'minlength=' not in html and b'maxlength=' not in html
    result = client.post('/manager/' + action, data={'csrf': token(client), 'username': 'reader',
                         'role': 'Viewer', 'password': password}, follow_redirects=True)
    assert b'account reader' in result.data or b'password for reader' in result.data
    assert deployment.airflow.call.call_args.kwargs['json']['password'] == password


@pytest.mark.parametrize('password', ['', 'bad\npassword'])
def test_airflow_password_still_requires_nonempty_printable_value(deployment, password):
    client = deployment.app.test_client()
    sign_in(client)
    result = client.post('/manager/reset-user', data={'csrf': token(client), 'username': 'reader',
                         'password': password}, follow_redirects=True)
    assert b'must not be empty or contain control characters' in result.data
    deployment.airflow.call.assert_not_called()


@pytest.mark.parametrize('password', ['x-2', 'x' * 200])
def test_database_secrets_are_encrypted_and_not_rendered(deployment, password):
    client = deployment.app.test_client()
    sign_in(client)
    client.post('/manager/rotate-db', data={'csrf': token(client), 'role': 'reader', 'password': password})
    envelope = json.loads(deployment.vault.path.read_text())
    assert envelope['verifier'].startswith('$argon2id$')
    assert MASTER not in str(envelope) and password not in str(envelope)
    assert deployment.vault.data(deployment.key)['db']['reader'] == password
    assert password.encode() not in client.get('/manager/').data


def test_reveal_requires_session_csrf_and_master_each_time(deployment):
    client = deployment.app.test_client()
    path = '/manager/credentials/reveal'
    password = deployment.vault.data(deployment.key)['db']['reader']
    draft = {'kind': 'database', 'name': 'reader', 'master': MASTER}
    client.get('/login')
    assert client.post(path, data={**draft, 'csrf': token(client)}).status_code == 401
    sign_in(client)
    assert client.get(path).status_code != 200
    assert client.post(path, data=draft).status_code == 403
    payload = {**draft, 'csrf': token(client)}
    wrong = client.post(path, data={**payload, 'master': 'wrong'})
    assert wrong.status_code == 401 and password.encode() not in wrong.data
    result = client.post(path, data=payload)
    assert result.json == {'password': password}
    assert 'no-store' in result.headers['Cache-Control'] and 'Set-Cookie' not in result.headers
    assert client.post(path, data={**payload, 'master': ''}).status_code == 401
    assert client.post(path, data={**payload, 'kind': 'airflow-service', 'name': 'operator'}).status_code == 404
    service = client.post(path, data={**payload, 'kind': 'airflow-service', 'name': 'unianalytics_service'})
    assert service.json == {'password': deployment.vault.data(deployment.key)['airflow_service']}
    assert deployment.vault.data(deployment.key)['airflow_service'].encode() not in client.get('/manager/').data
    (deployment.runtime / 'db-status.json').write_text('{"revision": -1, "error": false}')
    assert client.post(path, data=payload).status_code == 409
    for _ in range(5):
        assert client.post(path, data={**payload, 'master': 'wrong'}).status_code == 401
    assert client.post(path, data=payload).status_code == 429


def test_airflow_password_copy_is_opt_in_and_revealed_after_master_check(deployment):
    client = deployment.app.test_client()
    sign_in(client)
    deployment.airflow.users.return_value = [{'username': 'reader', 'roles': [], 'active': True}]
    csrf = token(client)
    user_form = {'csrf': csrf, 'username': 'reader', 'role': 'Viewer'}
    reveal = {'csrf': csrf, 'kind': 'airflow-user', 'name': 'reader', 'master': MASTER}
    path = '/manager/credentials/reveal'
    assert b'Not saved' in client.get('/manager/').data
    assert client.post(path, data=reveal).status_code == 404
    client.post('/manager/create-user', data={**user_form, 'password': 'unretained test passphrase'})
    assert client.post(path, data=reveal).status_code == 404

    saved = 'saved Airflow credential only'
    result = client.post('/manager/reset-user', data={**user_form, 'password': saved, 'save_password': 'yes'},
                         follow_redirects=True)
    assert b'aria-label="Show password for Airflow user reader"' in result.data
    assert saved.encode() not in result.data and saved not in deployment.vault.path.read_text()
    assert client.post(path, data={**reveal, 'master': 'wrong'}).status_code == 401
    response = client.post(path, data=reveal)
    assert response.json == {'password': saved} and 'no-store' in response.headers['Cache-Control']

    client.post('/manager/reset-user', data={**user_form, 'password': 'new password without a copy'})
    assert client.post(path, data=reveal).status_code == 404
    client.post('/manager/reset-user', data={**user_form, 'password': saved, 'save_password': 'yes'})
    deployment.airflow.call.side_effect = UserError('Airflow rejected the reset')
    client.post('/manager/reset-user', data={**user_form, 'password': 'another password'})
    assert client.post(path, data=reveal).status_code == 404
    deployment.airflow.call.side_effect = None

    client.post('/manager/create-user', data={**user_form, 'password': saved, 'save_password': 'yes'})
    assert client.post(path, data=reveal).json == {'password': saved}
    client.post('/manager/delete-user', data=user_form)
    assert client.post(path, data=reveal).status_code == 404


def test_1c_password_reveal(deployment, monkeypatch):
    client = deployment.app.test_client()
    sign_in(client)
    get = MagicMock()
    response = get.return_value.__enter__.return_value
    response.status_code = 200
    response.headers = {'Content-Type': 'application/json'}
    monkeypatch.setattr('manager.requests.get', get)
    password = 'test 1c opaque credential'
    url = 'https://example.invalid/odata/Students'
    content = client.post('/manager/source', data={'csrf': token(client), 'entity': 'students', 'url': url,
                          'login': 'student-read', 'password': password}, follow_redirects=True).data
    assert b'1C settings saved' in content and password.encode() not in content
    assert get.call_args.kwargs['allow_redirects'] is False
    assert deployment.vault.data(deployment.key)['sources']['students']['password'] == password
    assert password not in deployment.vault.path.read_text()
    assert b'student-read' in content
    result = client.post('/manager/credentials/reveal', data={'csrf': token(client), 'kind': 'source', 'name': 'students', 'master': MASTER})
    assert result.status_code == 200 and result.json == {'password': password}
    with pytest.raises(UserError):
        source_url('https://user:pass@example.invalid/')
