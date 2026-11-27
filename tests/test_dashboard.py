from unittest.mock import Mock

import pandas as pd
import psycopg2
import pytest

import app as dashboard
from database import EMPLOYEE_COLUMNS, STUDENT_COLUMNS

AUTH = {'X-UniAnalytics-Gateway': 'test-token'}


@pytest.fixture
def client(tmp_path, monkeypatch):
    token = tmp_path / 'token'
    token.write_text('test-token')
    monkeypatch.setenv('DASHBOARD_TOKEN_FILE', str(token))
    return dashboard.app.test_client()


def empty_data():
    return pd.DataFrame(columns=STUDENT_COLUMNS), pd.DataFrame(columns=EMPLOYEE_COLUMNS)


def test_direct_backend_access_is_denied(client):
    for path in ('/', '/dashboard/', '/dashboard/static/css/style.css', '/dashboard/plotly.min.js'):
        assert client.get(path).status_code == 403
        assert client.get(path, headers={'X-UniAnalytics-Gateway': 'bad'}).status_code == 403


def test_empty_dashboard_and_assets(client, monkeypatch):
    monkeypatch.setattr(dashboard, 'load_dashboard_data', empty_data)
    response = client.get('/', headers=AUTH, follow_redirects=True)
    assert response.status_code == 200
    assert response.request.path == '/dashboard/'
    assert response.headers['Cache-Control'] == 'private, no-store'
    assert b'/dashboard/static/css/manager.css' in response.data
    assert client.get('/dashboard/static/css/manager.css', headers=AUTH).status_code == 200
    assert client.get('/dashboard/static/css/style.css', headers=AUTH).status_code == 200
    script = client.get('/dashboard/plotly.min.js', headers=AUTH)
    assert script.status_code == 200
    assert script.mimetype == 'text/javascript'


@pytest.mark.parametrize(('lang', 'summary', 'chart'), [
    ('en', 'Total students', 'Students by year of study'),
    ('ru', 'Всего студентов', 'Распределение студентов по курсам'),
])
def test_dashboard_localizes_summary_and_chart_titles(client, monkeypatch, lang, summary, chart):
    monkeypatch.setattr(dashboard, 'load_dashboard_data', empty_data)
    response = client.get('/dashboard/', headers={**AUTH, 'X-UniAnalytics-Language': lang})
    html = response.get_data(as_text=True)
    assert f'lang="{lang}"' in html and summary + ': 0' in html
    assert chart.encode('unicode_escape').decode('ascii') in html
    assert '/language/' + ('en' if lang == 'ru' else 'ru') + '?page=dashboard' in html


def test_database_error_does_not_leak_details(client, monkeypatch, caplog):
    monkeypatch.setattr(dashboard, 'load_dashboard_data', Mock(side_effect=psycopg2.OperationalError('private details')))
    response = client.get('/dashboard/', headers=AUTH)
    assert response.status_code == 503
    assert 'private details' not in response.get_data(as_text=True)
    assert 'private details' not in caplog.text


def test_small_payroll_group_is_not_serialized():
    employees = pd.DataFrame([['1985-01-01', 'Department', 'Lecturer', 7, 6, 1, '']] * 3, columns=EMPLOYEE_COLUMNS)
    result = dashboard.create_employee_stats(employees)
    assert result['avg_salary'] is None
    assert result['median_salary'] is None
    assert result['avg_bonus_percent'] is None
    assert result['top_paid_positions'] == {}
    assert not any(trace.get('y') for trace in result['salary_chart']['data'])
    assert not any(trace.get('values') for trace in result['salary_structure_chart']['data'])


def test_chart_labels_are_encoded_for_inline_json(client, monkeypatch):
    students = pd.DataFrame([['Женский', '1', 'РОССИЯ', 'Очная', '</script><sample>', 4]], columns=STUDENT_COLUMNS)
    monkeypatch.setattr(dashboard, 'load_dashboard_data', lambda: (students, empty_data()[1]))
    response = client.get('/dashboard/', headers=AUTH).get_data(as_text=True)
    assert '</script><sample>' not in response
    assert r'\u003c/script\u003e\u003csample\u003e' in response
