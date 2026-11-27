"""Initialize FAB accounts without putting passwords in CLI arguments or output."""

from pathlib import Path
from secrets import token_urlsafe

from werkzeug.security import check_password_hash

from airflow.providers.fab.www.app import create_app
from airflow.providers.fab.www.security import permissions


def main():
    app = create_app(enable_plugins=False)
    with app.app_context():
        sm = app.appbuilder.sm
        role = sm.add_role('UniAnalyticsManager')
        for action, resource in (
            ('can_read', permissions.RESOURCE_USER), ('can_create', permissions.RESOURCE_USER),
            ('can_edit', permissions.RESOURCE_USER), ('can_delete', permissions.RESOURCE_USER),
            ('can_read', 'DAG:unianalytics_import'), ('can_edit', 'DAG:unianalytics_import'),
            ('can_read', permissions.RESOURCE_DAG_RUN), ('can_create', permissions.RESOURCE_DAG_RUN),
        ):
            sm.add_permission_to_role(role, sm.create_permission(action, resource))
        password = Path('/run/uni-bootstrap/service-password').read_text()
        account = sm.find_user(username='unianalytics_service')
        if account is None:
            if not sm.add_user('unianalytics_service', 'UniAnalytics', 'Service', 'service@example.invalid', role, password):
                raise RuntimeError('Could not create the manager service account')
        elif not check_password_hash(account.password, password):
            if not sm.reset_password(account.id, password):
                raise RuntimeError('Could not rotate the manager service password')
        if not sm.find_user(username='operator'):
            if not sm.add_user('operator', 'Airflow', 'Operator', 'operator@example.invalid', sm.find_role('Op'), token_urlsafe(36)):
                raise RuntimeError('Could not create the initial operator')


if __name__ == '__main__':
    main()
