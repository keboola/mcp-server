import asyncio
import copy
import json
import logging
import re
import sys
import time
from dataclasses import dataclass
from types import ModuleType
from typing import Any, Literal, cast
from unittest.mock import MagicMock
from urllib.parse import quote

import httpx
import pytest
from fastmcp import Context
from fastmcp.exceptions import ToolError

from keboola_mcp_server.clients.base import NEVER_SENT_ERRORS, JsonDict
from keboola_mcp_server.clients.client import DATA_APP_COMPONENT_ID, KeboolaClient
from keboola_mcp_server.clients.data_science import (
    AppProductionResponse,
    AppRunResponse,
    CustomDomainCallbacks,
    DataAppConfig,
    DataAppResponse,
    DeploymentResponse,
    DraftResponse,
    GitRepositoryChangeResponse,
    RuntimeResponse,
)
from keboola_mcp_server.clients.storage import ConfigurationAPIResponse
from keboola_mcp_server.errors import is_caller_error
from keboola_mcp_server.links import Link
from keboola_mcp_server.mcp import toon_serializer_compact
from keboola_mcp_server.tools.data_app_injected_code import (
    DEPRECATED_QUERY_ENDPOINT_NOTICE,
    MIGRATED_QUERY_ENDPOINT_NOTICE,
    UNTERMINATED_LEGACY_BLOCK_NOTICE,
    deprecated_query_endpoint_notice,
)
from keboola_mcp_server.tools.data_apps import (
    _APP_RUN_LOG_LINES,
    _APP_RUN_MESSAGE_LIMIT,
    _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
    MAX_DNS_LABEL_LENGTH,
    AppRunInfo,
    ChangedGitRepositoryOutput,
    DataApp,
    DataAppSlugTooLongError,
    DataAppSummary,
    ModifiedDataAppOutput,
    OidcAuthConfig,
    RuntimeImage,
    _build_authorization,
    _build_data_app_config,
    _fetch_data_app,
    _fetch_latest_run,
    _get_data_app_slug,
    _get_query_function_code,
    _get_secrets,
    _inject_query_to_source_code,
    _legacy_draft_convert_message,
    _oidc_callbacks,
    _oidc_setup_required,
    _prune_empty_storage_objects,
    _resolve_app_image,
    _update_existing_data_app_config,
    _uses_basic_authentication,
    change_data_app_git_repository,
    check_data_app_git_repository,
    create_python_js_data_app_draft,
    deploy_data_app,
    get_data_apps,
    modify_streamlit_data_app,
)
from tests.conftest import CANARY, formatted_logs

# Inline fixture of the legacy (pre-Query-Service) injected `query_data` snippet: a terminated
# INJECTED_CODE block calling the deprecated Storage API workspace query endpoint.
_LEGACY_QUERY_DATA_SNIPPET = r'''# ### INJECTED_CODE ####
# ### QUERY DATA FUNCTION ####
import os

import httpx
import pandas as pd


def query_data(query: str) -> pd.DataFrame:
    branch_id = os.environ.get('BRANCH_ID')
    workspace_id = os.environ.get('WORKSPACE_ID')
    kbc_url = os.environ.get('KBC_URL')
    token = os.environ.get('KBC_TOKEN')

    if not branch_id or not workspace_id or not kbc_url or not token:
        raise RuntimeError('Missing required environment variables: BRANCH_ID, WORKSPACE_ID, KBC_URL, KBC_TOKEN.')

    timeout = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=None)
    limits = httpx.Limits(max_keepalive_connections=5, max_connections=10)

    # Support both bearer tokens and storage tokens
    if token.startswith('Bearer '):
        headers = {
            'Authorization': token,
            'Accept': 'application/json',
        }
    else:
        headers = {
            'X-StorageAPI-Token': token,
            'Accept': 'application/json',
        }

    with httpx.Client(timeout=timeout, limits=limits) as client:
        response = client.post(
            f'{kbc_url}/v2/storage/branch/{branch_id}/workspaces/{workspace_id}/query',
            json={'query': query},
            headers=headers,
        )
        response.raise_for_status()
        response_json = response.json()
        if response_json.get('status') == 'error':
            raise ValueError(f'Error when executing query \"{query}\": {response_json.get(\"message\")}.')
        return pd.DataFrame(response_json['data']['rows'])


# ### END_OF_INJECTED_CODE ####
'''


@pytest.fixture
def data_app() -> DataApp:
    return DataApp(
        name='test',
        component_id='test',
        configuration_id='test',
        data_app_id='test',
        project_id='test',
        branch_id='test',
        config_version='test',
        type='test',
        auto_suspend_after_seconds=3600,
        configuration={},
        state='test',
    )


def _make_data_app_response(
    component_id: str = DATA_APP_COMPONENT_ID,
    data_app_id: str = 'app-123',
    config_id: str = 'cfg-123',
) -> DataAppResponse:
    """Helper to create a DataAppResponse with sensible defaults."""
    return DataAppResponse(
        id=data_app_id,
        project_id='proj-1',
        component_id=component_id,
        branch_id='branch-1',
        config_id=config_id,
        type='streamlit',
        state='running',
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('current_state', 'action', 'error_match'),
    [
        ('starting', 'stop', 'Data app is currently "starting", could not be stopped at the moment.'),
    ],
)
async def test_deploy_data_app_when_current_state_contradicts_with_action(
    mocker,
    data_app: DataApp,
    current_state: str,
    action: Literal['deploy', 'stop'],
    error_match: str,
    mcp_context_client: Context,
) -> None:
    """call deploy_data_app with mocked data_app and given state expecting ValueError with proper error message."""
    data_app.state = current_state
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', return_value=data_app)
    with pytest.raises(ValueError, match=error_match):
        await deploy_data_app(
            ctx=mcp_context_client, action=cast(Literal['deploy', 'stop'], action), configuration_id='cfg-123'
        )


def test_get_data_app_slug():
    assert _get_data_app_slug('My Cool App') == 'my-cool-app'
    assert _get_data_app_slug('App 123') == 'app-123'
    assert _get_data_app_slug('Weird!@# Name$$$') == 'weird-name'


@pytest.mark.parametrize(
    ('name', 'expected_slug', 'expected_error'),
    [
        pytest.param('a' * MAX_DNS_LABEL_LENGTH, 'a' * MAX_DNS_LABEL_LENGTH, None, id='at_max_length'),
        pytest.param('a' * (MAX_DNS_LABEL_LENGTH + 1), None, DataAppSlugTooLongError, id='exceeds_max_length'),
        pytest.param('a' * 70 + '!!!', None, DataAppSlugTooLongError, id='long_name_with_special_chars'),
        pytest.param('a' * 30 + '!' * 50 + 'b' * 30, 'a' * 30 + 'b' * 30, None, id='shortened_by_special_chars'),
    ],
)
def test_get_data_app_slug_length_validation(name, expected_slug, expected_error):
    """Test DNS label length validation in slug generation."""
    if expected_error:
        with pytest.raises(expected_error):
            _get_data_app_slug(name)
    else:
        slug = _get_data_app_slug(name)
        assert slug == expected_slug


_SIMPLE_AUTH = {
    'app_proxy': {
        'auth_providers': [{'id': 'simpleAuth', 'type': 'password'}],
        'auth_rules': [{'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['simpleAuth']}],
    }
}
_STORED_OIDC = {
    'id': 'oidc',
    'type': 'oidc',
    'client_id': 'old',
    'issuer_url': 'https://old',
    '#client_secret': 'KBC::ProjectSecure::x',
    'logout_url': '',
    'extra': 1,
}
_STORED_OIDC_ROLES = {
    **_STORED_OIDC,
    'logout_url': 'https://l',
    'allowed_roles': ['a'],
}


def _stored(provider: dict) -> dict:
    return {'app_proxy': {'auth_providers': [provider], 'auth_rules': []}}


_OIDC_WITH_SECRET = {**_STORED_OIDC, 'id': 'oidc-1'}
_OIDC_NO_SECRET = {key: value for key, value in _OIDC_WITH_SECRET.items() if key != '#client_secret'}


@pytest.mark.parametrize(
    ('authentication_type', 'oidc', 'existing', 'expected_providers'),
    [
        ('basic-auth', None, None, [{'id': 'simpleAuth', 'type': 'password'}]),
        ('no-auth', None, None, []),
        (
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://i'),
            None,
            [{'id': 'oidc-1', 'type': 'oidc', 'client_id': 'c', 'issuer_url': 'https://i'}],
        ),
        (
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://i'),
            _stored(_STORED_OIDC),
            [{**_STORED_OIDC, 'id': 'oidc-1', 'client_id': 'c', 'issuer_url': 'https://i'}],
        ),
        (
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://i', logout_url=None, allowed_roles=None),
            _stored(_STORED_OIDC_ROLES),
            [{**_STORED_OIDC_ROLES, 'id': 'oidc-1', 'client_id': 'c', 'issuer_url': 'https://i'}],
        ),
        (
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://i', logout_url='', allowed_roles=[]),
            _stored(_STORED_OIDC_ROLES),
            [
                {
                    'id': 'oidc-1',
                    'type': 'oidc',
                    'client_id': 'c',
                    'issuer_url': 'https://i',
                    '#client_secret': 'KBC::ProjectSecure::x',
                    'extra': 1,
                }
            ],
        ),
        (
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://i', logout_url='https://n', allowed_roles=['b']),
            _stored(_STORED_OIDC_ROLES),
            [
                {
                    **_STORED_OIDC_ROLES,
                    'id': 'oidc-1',
                    'client_id': 'c',
                    'issuer_url': 'https://i',
                    'logout_url': 'https://n',
                    'allowed_roles': ['b'],
                }
            ],
        ),
        (
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://i'),
            _SIMPLE_AUTH,
            [{'id': 'oidc-1', 'type': 'oidc', 'client_id': 'c', 'issuer_url': 'https://i'}],
        ),
        (
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://accounts.google.com', allowed_roles=[]),
            _stored(_STORED_OIDC_ROLES),
            [
                {
                    **{k: v for k, v in _STORED_OIDC_ROLES.items() if k != 'allowed_roles'},
                    'id': 'oidc-1',
                    'client_id': 'c',
                    'issuer_url': 'https://accounts.google.com',
                }
            ],
        ),
        (
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://accounts.google.com'),
            None,
            [{'id': 'oidc-1', 'type': 'oidc', 'client_id': 'c', 'issuer_url': 'https://accounts.google.com'}],
        ),
    ],
    ids=[
        'basic-auth',
        'no-auth',
        'oidc-new',
        'oidc-keeps-secret-and-unknown-keys',
        'oidc-null-keeps-optional',
        'oidc-empty-removes-optional',
        'oidc-replaces-optional',
        'oidc-drops-simple-auth',
        'oidc-google-empty-removes-roles',
        'oidc-google-without-roles',
    ],
)
def test_build_authorization(authentication_type, oidc, existing, expected_providers):
    snapshot = copy.deepcopy(existing)

    authorization = _build_authorization(authentication_type, oidc, existing)

    proxy = authorization['app_proxy']
    assert proxy['auth_providers'] == expected_providers
    (rule,) = proxy['auth_rules']
    assert rule['auth_required'] is ('auth' in rule)
    assert set(rule.get('auth', [])) <= {p['id'] for p in proxy['auth_providers']}
    assert existing == snapshot


@pytest.mark.parametrize(
    ('oidc', 'existing'),
    [
        (OidcAuthConfig(client_id='c', issuer_url='https://accounts.google.com', allowed_roles=['b']), None),
        (OidcAuthConfig(client_id='c', issuer_url='https://accounts.google.com'), _stored(_STORED_OIDC_ROLES)),
        (
            OidcAuthConfig(client_id='c', issuer_url='https://sso.example.com/google.com/oidc', allowed_roles=['b']),
            None,
        ),
    ],
    ids=['new-roles', 'stored-roles', 'google-com-anywhere-in-url'],
)
def test_build_authorization_rejects_roles_on_google(oidc, existing):
    with pytest.raises(ValueError, match=r'allowed_roles=\[\]'):
        _build_authorization('oidc', oidc, existing)


@pytest.mark.parametrize(
    ('provider', 'expected'),
    [
        (None, False),
        ({'id': 'simpleAuth', 'type': 'password'}, False),
        ({'type': 'oidc'}, True),
        ({'type': 'oidc', '#client_secret': ''}, True),
        ({'type': 'oidc', '#client_secret': '   '}, True),
        ({'type': 'oidc', '#client_secret': 'KBC::ProjectSecure::x'}, False),
    ],
    ids=['no-provider', 'other-provider', 'secret-missing', 'secret-empty', 'secret-blank', 'secret-set'],
)
def test_oidc_setup_required(provider, expected):
    assert _oidc_setup_required(_stored(provider) if provider else {}) is expected


def test_is_authorized_behavior():
    assert _uses_basic_authentication(_build_authorization('basic-auth')) is True
    assert _uses_basic_authentication(_build_authorization('no-auth')) is False


@pytest.mark.parametrize(
    ('query_code', 'backend', 'source_template', 'expected_template'),
    [
        (_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE, 'bigquery', 'prelude{code}postlude', 'prelude{code}postlude'),
        # a placeholder sent on top of the already injected code must not be saved as a literal
        (
            _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
            'snowflake',
            'prelude\n{code}\n{{QUERY_DATA_FUNCTION}}\npostlude',
            'prelude\n\n{code}\npostlude',
        ),
        # the injected code moves to the placeholder so query_data is defined before its first use
        (
            _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
            'bigquery',
            '{{QUERY_DATA_FUNCTION}}\ndf = query_data("SELECT 1")\n{code}',
            '{code}\ndf = query_data("SELECT 1")\n',
        ),
    ],
    ids=['no-placeholder', 'placeholder-after-code', 'placeholder-before-code'],
)
def test_inject_query_to_source_code_when_already_included(
    query_code: str, backend: str, source_template: str, expected_template: str
):
    source_code = source_template.format(code=query_code)
    result = _inject_query_to_source_code(source_code, backend)
    assert result == expected_template.format(code=query_code)


def test_inject_query_to_source_code_with_markers():
    src = (
        'import pandas as pd\n\n'
        '# ### INJECTED_CODE ####\n'
        '# will be replaced\n'
        '# ### END_OF_INJECTED_CODE ####\n\n'
        "print('hello')\n"
    )
    backend = 'bigquery'
    query_code = _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE
    result = _inject_query_to_source_code(src, backend)

    assert result.startswith('import pandas as pd')
    assert query_code in result
    assert result.endswith("print('hello')\n")
    # the old block must be gone: only one INJECTED_CODE block and one query_data definition remain
    assert '# will be replaced' not in result
    assert result.count('# ### INJECTED_CODE ####') == 1
    assert result.count('def query_data') == 1


def test_inject_query_to_source_code_with_placeholder():
    src = 'header\n{QUERY_DATA_FUNCTION}\nfooter\n'
    query_code = _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE
    backend = 'snowflake'
    result = _inject_query_to_source_code(src, backend)

    # Injected once via format(), original source (with placeholder) appended afterwards
    assert query_code in result
    assert '{QUERY_DATA_FUNCTION}' not in result
    assert result.startswith('header')
    assert result.strip().endswith('footer')


def test_inject_query_to_source_code_default_path():
    src = "print('x')\n"
    query_code = _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE
    backend = 'snowflake'
    result = _inject_query_to_source_code(src, backend)
    assert result.startswith(query_code)
    assert result.endswith(src)


def _load_query_data_function(code: str, result_pages: list[JsonDict], mocker):
    """Load injected query_data code with mocked httpx/pandas modules for isolated testing."""
    calls: JsonDict = {'get': [], 'post': []}
    result_pages = [page.copy() for page in result_pages]

    class FakeResponse:
        def __init__(self, payload: JsonDict) -> None:
            self._payload = payload

        def raise_for_status(self) -> None:
            return None

        def json(self) -> JsonDict:
            return self._payload

    class FakeClient:
        def __init__(self, *, timeout, limits) -> None:
            self.timeout = timeout
            self.limits = limits

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

        def post(self, url: str, json: JsonDict, headers: JsonDict) -> FakeResponse:
            calls['post'].append({'url': url, 'json': json, 'headers': headers})
            return FakeResponse({'queryJobId': 'job-1'})

        def get(self, url: str, headers: JsonDict, params: JsonDict | None = None) -> FakeResponse:
            calls['get'].append({'url': url, 'headers': headers, 'params': params})
            if url.endswith('/queries/job-1'):
                return FakeResponse({'status': 'completed', 'statements': [{'id': 'stmt-1'}]})
            if url.endswith('/results'):
                return FakeResponse(result_pages.pop(0))
            raise AssertionError(f'Unexpected GET URL: {url}')

    httpx_module = ModuleType('httpx')
    httpx_module.Timeout = lambda **kwargs: kwargs
    httpx_module.Limits = lambda **kwargs: kwargs
    httpx_module.Client = FakeClient

    pandas_module = ModuleType('pandas')
    pandas_module.DataFrame = lambda rows: rows

    mocker.patch.dict(sys.modules, {'httpx': httpx_module, 'pandas': pandas_module})

    namespace: dict[str, object] = {}
    exec(code, namespace)
    return namespace['query_data'], calls


def test_query_service_query_data_paginates_results(mocker, monkeypatch) -> None:
    query_data, calls = _load_query_data_function(
        _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
        [
            {
                'status': 'completed',
                'columns': [{'name': 'id'}],
                'numberOfRows': 3,
                'data': [['1'], ['2']],
            },
            {
                'status': 'completed',
                'columns': [{'name': 'id'}],
                'numberOfRows': 3,
                'data': [['3']],
            },
        ],
        mocker,
    )
    monkeypatch.setenv('BRANCH_ID', '123')
    monkeypatch.setenv('WORKSPACE_ID', '456')
    monkeypatch.setenv('KBC_TOKEN', 'test-token')
    monkeypatch.setenv('KBC_URL', 'https://connection.keboola.com')

    result = query_data('SELECT * FROM test')

    assert result == [{'id': '1'}, {'id': '2'}, {'id': '3'}]
    result_calls = [call for call in calls['get'] if call['url'].endswith('/results')]
    assert len(result_calls) == 2
    assert result_calls[0]['params']['offset'] == 0
    assert result_calls[1]['params']['offset'] == 2
    assert 'pageSize' in result_calls[0]['params']


def test_query_service_query_data_stops_on_short_page_without_total_count(mocker, monkeypatch) -> None:
    query_data, calls = _load_query_data_function(
        _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
        [
            {
                'status': 'completed',
                'columns': [{'name': 'id'}],
                'data': [['1'], ['2']],
            }
        ],
        mocker,
    )
    monkeypatch.setenv('BRANCH_ID', '123')
    monkeypatch.setenv('WORKSPACE_ID', '456')
    monkeypatch.setenv('KBC_TOKEN', 'test-token')
    monkeypatch.setenv('KBC_URL', 'https://connection.keboola.com')

    result = query_data('SELECT * FROM test')

    assert result == [{'id': '1'}, {'id': '2'}]
    result_calls = [call for call in calls['get'] if call['url'].endswith('/results')]
    assert len(result_calls) == 1


def test_query_service_query_data_normalizes_bigquery_timestamps(mocker, monkeypatch) -> None:
    """BigQuery TIMESTAMP values arrive via the Query Service as Go-formatted strings
    ("2024-01-02 03:04:05 +0000 UTC"), which pd.to_datetime turns into NaT. The snippet rewrites them
    to ISO 8601 with always exactly six fraction digits -- Go trims trailing zeros, so one column can mix
    "03:04:05", "03:04:05.5", "03:04:05.123456" and 9-digit nanoseconds "03:04:05.123456789", and
    pd.to_datetime infers the format from the first value, turning the differently shaped ones into
    NaT. The nanosecond value locks in that the fraction is truncated to six digits. Other values
    (including NULL -> None) pass through unchanged."""
    query_data, _calls = _load_query_data_function(
        _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
        [
            {
                'status': 'completed',
                'columns': [{'name': 'ts'}, {'name': 'note'}],
                'numberOfRows': 5,
                'data': [
                    ['2024-01-02 03:04:05 +0000 UTC', 'x'],
                    ['2024-01-02 03:04:05.5 +0000 UTC', None],
                    ['2024-01-02 03:04:05.123456 -0500 EST', 'y'],
                    ['2024-01-02 03:04:05.123456789 +0000 UTC', 'z'],
                    ['not a timestamp', '2024-01-02'],
                ],
            }
        ],
        mocker,
    )
    monkeypatch.setenv('BRANCH_ID', '123')
    monkeypatch.setenv('WORKSPACE_ID', '456')
    monkeypatch.setenv('KBC_TOKEN', 'test-token')
    monkeypatch.setenv('KBC_URL', 'https://connection.keboola.com')

    result = query_data('SELECT * FROM test')

    assert result == [
        {'ts': '2024-01-02T03:04:05.000000+00:00', 'note': 'x'},
        {'ts': '2024-01-02T03:04:05.500000+00:00', 'note': None},
        {'ts': '2024-01-02T03:04:05.123456-05:00', 'note': 'y'},
        {'ts': '2024-01-02T03:04:05.123456+00:00', 'note': 'z'},
        {'ts': 'not a timestamp', 'note': '2024-01-02'},
    ]


def test_query_service_query_data_normalizes_bigquery_datetimes(mocker, monkeypatch) -> None:
    """BigQuery DATETIME values arrive via the Query Service as civil.DateTime.String() output
    ("2024-01-02T03:04:05" for whole seconds, "2024-01-02T03:04:05.123456789" otherwise), which also loses
    values as NaT under pd.to_datetime when a column mixes the shapes. The snippet rewrites them to a
    fixed six fraction digits. Other values pass through unchanged."""
    query_data, _calls = _load_query_data_function(
        _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
        [
            {
                'status': 'completed',
                'columns': [{'name': 'dt'}, {'name': 'note'}],
                'numberOfRows': 4,
                'data': [
                    ['2024-01-02T03:04:05', 'x'],
                    ['2024-01-02T03:04:05.5', None],
                    ['2024-01-02T03:04:05.123456789', 'y'],
                    ['not a datetime', 'plain'],
                ],
            }
        ],
        mocker,
    )
    monkeypatch.setenv('BRANCH_ID', '123')
    monkeypatch.setenv('WORKSPACE_ID', '456')
    monkeypatch.setenv('KBC_TOKEN', 'test-token')
    monkeypatch.setenv('KBC_URL', 'https://connection.keboola.com')

    result = query_data('SELECT * FROM test')

    assert result == [
        {'dt': '2024-01-02T03:04:05.000000', 'note': 'x'},
        {'dt': '2024-01-02T03:04:05.500000', 'note': None},
        {'dt': '2024-01-02T03:04:05.123456', 'note': 'y'},
        {'dt': 'not a datetime', 'note': 'plain'},
    ]


def test_build_data_app_config_merges_defaults_and_secrets():
    name = 'My App'
    src = "print('hello')"
    pkgs = ['pandas']
    secrets = {'FOO': 'bar'}
    backend = 'snowflake'

    config = _build_data_app_config(name, src, pkgs, 'basic-auth', secrets, backend)

    params = config['parameters']
    assert params['dataApp']['slug'] == 'my-app'
    assert params['script'] == [_inject_query_to_source_code(src, backend)]
    # Default packages are included and deduplicated
    assert 'pandas' in params['packages']
    assert 'httpx' in params['packages']
    # Secrets carried over
    assert params['dataApp']['secrets'] == secrets
    # Authentication reflects flag
    assert config['authorization'] == _build_authorization('basic-auth')


@pytest.mark.parametrize(
    ('block', 'expected'),
    [
        # An empty storage block collapses to empty so the caller omits the `storage` key.
        ({}, {}),
        # Empty `input`/`output` objects are dropped — PHP would serialize them as `[]` and the
        # mapping editor (Writable Tables) then silently fails to add entries (AI-3135).
        ({'input': {}, 'output': {}}, {}),
        # The canonical empty state uses empty *arrays*, which must be preserved verbatim.
        ({'output': {'tables': []}}, {'output': {'tables': []}}),
        # Mixed: drop the empty `input`, keep the populated `output`.
        (
            {
                'input': {},
                'output': {'tables': [{'destination': 'in.c-main.t', 'unload_strategy': 'direct-grant'}]},
            },
            {'output': {'tables': [{'destination': 'in.c-main.t', 'unload_strategy': 'direct-grant'}]}},
        ),
        # Nested empty objects inside a table entry are pruned; scalars and arrays survive.
        (
            {'output': {'tables': [{'destination': 'in.c-main.t', 'table_metadata': {}}]}},
            {'output': {'tables': [{'destination': 'in.c-main.t'}]}},
        ),
    ],
)
def test_prune_empty_storage_objects(block, expected) -> None:
    """Empty objects are stripped (they collapse to `[]` server-side); empty arrays are kept."""
    assert _prune_empty_storage_objects(block) == expected


def test_build_data_app_config_create_omits_empty_storage() -> None:
    """Streamlit create must not persist an empty `storage` object (it becomes `[]` server-side, AI-3135)."""
    config = _build_data_app_config('My App', "print('hi')", [], 'no-auth', {}, 'snowflake')
    serialized = DataAppConfig.model_validate(config).model_dump(by_alias=True, exclude_none=True)
    assert 'storage' not in serialized


def test_update_existing_data_app_config():
    existing = {
        'parameters': {
            'dataApp': {
                'slug': 'old-slug',
                'secrets': {'FOO': 'old', 'KEEP': 'x'},
            },
            'script': ['old'],
            'packages': ['numpy'],
        },
        'authorization': {},
    }

    new = _update_existing_data_app_config(
        existing_config=existing,
        name='New Name',
        source_code='new-code',
        packages=['pandas'],
        authentication_type='basic-auth',
        platform_secrets={'FOO': 'new', 'NEW': 'y'},
        sql_dialect='snowflake',
    )

    assert new['parameters']['dataApp']['slug'] == 'new-name'
    assert new['parameters']['script'] == [_inject_query_to_source_code('new-code', 'snowflake')]
    # Removed previous packages
    assert 'numpy' not in new['parameters']['packages']
    # Packages combined with defaults
    assert sorted(new['parameters']['packages']) == sorted(['pandas', 'httpx'])
    # Secrets merged
    assert new['parameters']['dataApp']['secrets'] == {'FOO': 'old', 'KEEP': 'x', 'NEW': 'y'}
    # Authentication updated
    assert new['authorization'] == _build_authorization('basic-auth')


def test_update_existing_data_app_config_preserves_existing_secrets():
    existing = {
        'parameters': {
            'dataApp': {
                'slug': 'old-slug',
                'secrets': {
                    'WORKSPACE_ID': 'wid-old',
                    'BRANCH_ID': '111',
                    'KEEP': 'x',
                },
            },
            'script': ['old'],
            'packages': ['numpy'],
        },
        'authorization': {},
    }

    new = _update_existing_data_app_config(
        existing_config=existing,
        name='New Name',
        source_code='new-code',
        packages=['pandas'],
        authentication_type='basic-auth',
        platform_secrets={'WORKSPACE_ID': 'wid-new', 'BRANCH_ID': '222', 'NEW': 'y'},
        sql_dialect='snowflake',
    )

    assert new['parameters']['dataApp']['secrets'] == {
        'WORKSPACE_ID': 'wid-old',
        'BRANCH_ID': '111',
        'KEEP': 'x',
        'NEW': 'y',
    }


@pytest.mark.parametrize(
    ('stored_branch_id', 'expected_branch_id'),
    [
        # a numeric stored BRANCH_ID is a real branch id and is preserved
        ('111', '111'),
        # releases that stored BRANCH_ID='default' produce apps that fail every Query Service query
        # (strconv.ParseInt), so a non-numeric stored value is overwritten with the current branch id
        ('default', '222'),
    ],
    ids=['numeric-kept', 'default-overwritten'],
)
def test_update_existing_data_app_config_overwrites_non_numeric_branch_id(
    stored_branch_id: str, expected_branch_id: str
):
    existing = {
        'parameters': {
            'dataApp': {
                'slug': 'old-slug',
                'secrets': {'WORKSPACE_ID': 'wid-old', 'BRANCH_ID': stored_branch_id},
            },
            'script': ['old'],
            'packages': ['numpy'],
        },
        'authorization': {},
    }

    new = _update_existing_data_app_config(
        existing_config=existing,
        name='New Name',
        source_code='new-code',
        packages=['pandas'],
        authentication_type='basic-auth',
        platform_secrets={'WORKSPACE_ID': 'wid-new', 'BRANCH_ID': '222'},
        sql_dialect='snowflake',
    )

    secrets = new['parameters']['dataApp']['secrets']
    assert secrets['BRANCH_ID'] == expected_branch_id
    assert secrets['WORKSPACE_ID'] == 'wid-old'


def test_get_secrets():
    secrets = _get_secrets(
        workspace_id='wid-1234',
        branch_id='123',
    )
    assert secrets == {
        'WORKSPACE_ID': 'wid-1234',
        'BRANCH_ID': '123',
    }


def test_update_existing_data_app_config_keeps_previous_properties_when_undefined():
    existing_authorization = {
        'app_proxy': {
            'auth_providers': [{'id': 'oidc', 'type': 'oidc', 'issuer_url': 'https://issuer'}],
            'auth_rules': [{'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['oidc']}],
        }
    }
    existing = {
        'parameters': {
            'dataApp': {
                'slug': 'old-slug',
                'secrets': {'KEEP': 'secret'},
            },
            'script': ['old'],
            'packages': ['numpy'],
        },
        'authorization': existing_authorization,
    }

    new = _update_existing_data_app_config(
        existing_config=existing,
        name='',
        source_code='',
        packages=[],
        authentication_type='default',
        platform_secrets={},
        sql_dialect='snowflake',
    )

    # Deepcopy makes it equal-but-not-identical.
    assert new['authorization'] == existing_authorization
    assert new['parameters']['script'] == ['old']
    # verify the rest of the config is still updated
    assert new['parameters']['dataApp']['slug'] == 'old-slug'
    assert 'numpy' in new['parameters']['packages']
    assert 'httpx' in new['parameters']['packages']
    assert new['parameters']['dataApp']['secrets']['KEEP'] == 'secret'


@pytest.mark.parametrize(
    ('existing_storage', 'storage_key_present', 'expected_storage'),
    [
        # Leftover empty object (serialized as `[]` server-side) is removed on re-save (AI-3135).
        ({}, False, None),
        # Leftover array-shaped storage is removed.
        ([], False, None),
        # Empty `input`/`output` containers are pruned away to nothing -> key removed.
        ({'input': {}, 'output': {}}, False, None),
        # A valid storage block is preserved untouched.
        (
            {'output': {'tables': [{'destination': 'in.c-main.t', 'unload_strategy': 'direct-grant'}]}},
            True,
            {'output': {'tables': [{'destination': 'in.c-main.t', 'unload_strategy': 'direct-grant'}]}},
        ),
    ],
)
def test_update_existing_data_app_config_normalizes_storage(
    existing_storage, storage_key_present, expected_storage
) -> None:
    """Streamlit re-save repairs a broken/empty leftover `storage` shape instead of preserving it."""
    existing = {
        'parameters': {'dataApp': {'slug': 'x', 'secrets': {}}, 'script': ['old'], 'packages': []},
        'storage': existing_storage,
    }
    new = _update_existing_data_app_config(
        existing_config=existing,
        name='',
        source_code='',
        packages=[],
        authentication_type='default',
        platform_secrets={},
        sql_dialect='snowflake',
    )
    assert ('storage' in new) is storage_key_present
    if storage_key_present:
        assert new['storage'] == expected_storage


def test_update_existing_data_app_config_no_authorization_key():
    """Existing configs that lack an `authorization` key must not crash when authentication_type='default'."""
    existing = {
        'parameters': {
            'dataApp': {'slug': 'x', 'secrets': {}},
            'script': ['old'],
            'packages': [],
        },
    }
    new = _update_existing_data_app_config(
        existing_config=existing,
        name='',
        source_code='',
        packages=[],
        authentication_type='default',
        platform_secrets={},
        sql_dialect='snowflake',
    )
    assert 'authorization' not in new


@pytest.mark.parametrize(
    ('authentication_type', 'oidc', 'expected_provider_ids', 'expected_auth', 'expected_secret', 'expected_slug'),
    [
        ('basic-auth', None, ['simpleAuth'], ['simpleAuth'], None, 'renamed-app'),
        (
            'oidc',
            OidcAuthConfig(client_id='new-client', issuer_url='https://issuer'),
            ['oidc-1'],
            ['oidc-1'],
            'KBC::ProjectSecure::abc',
            'x',
        ),
        ('default', None, ['oidc-1'], ['oidc-1'], 'KBC::ProjectSecure::abc', 'x'),
    ],
    ids=['basic-auth-overwrites-oidc', 'oidc-keeps-secret', 'default-keeps-block'],
)
def test_update_existing_data_app_config_authentication(
    authentication_type, oidc, expected_provider_ids, expected_auth, expected_secret, expected_slug
):
    existing = {
        'parameters': {
            'dataApp': {'slug': 'x', 'secrets': {}},
            'script': ['old'],
            'packages': [],
        },
        'authorization': {
            'app_proxy': {
                'auth_providers': [
                    {
                        'id': 'oidc-1',
                        'type': 'oidc',
                        'client_id': 'old-client',
                        'issuer_url': 'https://old',
                        '#client_secret': 'KBC::ProjectSecure::abc',
                    }
                ],
                'auth_rules': [{'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['oidc-1']}],
            }
        },
    }
    new = _update_existing_data_app_config(
        existing_config=existing,
        name='Renamed App',
        source_code='',
        packages=[],
        authentication_type=authentication_type,
        platform_secrets={},
        sql_dialect='snowflake',
        oidc=oidc,
    )
    # The callback URL contains the slug, so an OIDC app keeps it on a rename.
    assert new['parameters']['dataApp']['slug'] == expected_slug
    proxy = new['authorization']['app_proxy']
    assert [p['id'] for p in proxy['auth_providers']] == expected_provider_ids
    assert proxy['auth_rules'][0]['auth'] == expected_auth
    assert proxy['auth_providers'][0].get('#client_secret') == expected_secret
    if authentication_type == 'oidc':
        assert proxy['auth_providers'][0]['client_id'] == 'new-client'
    if authentication_type == 'default':
        assert new['authorization'] == existing['authorization']


def test_inject_query_to_source_code_replaces_legacy_storage_snippet():
    source_code = f'import pandas as pd\n\n{_LEGACY_QUERY_DATA_SNIPPET}\ndf = query_data("SELECT 1")\n'
    result = _inject_query_to_source_code(source_code, 'bigquery')

    assert _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE in result
    assert _LEGACY_QUERY_DATA_SNIPPET not in result
    assert result.endswith('df = query_data("SELECT 1")\n')


def _edited_legacy_snippet() -> str:
    # the customer changed the URL building, the marker block and the path remain
    return _LEGACY_QUERY_DATA_SNIPPET.replace(
        "f'{kbc_url}/v2/storage/branch/{branch_id}/workspaces/{workspace_id}/query'",
        "f'{base}/v2/storage/branch/{b}/workspaces/{w}/query'",
    )


@pytest.mark.parametrize(
    ('source_template', 'dialect', 'preserved'),
    [
        # Query Service snippet already present plus a leftover legacy block: the early return must
        # still remove the legacy block, otherwise it shadows the new query_data and the notice loops.
        ('{qs}\n{legacy}\ndf = query_data("SELECT 1")\n', 'bigquery', 'df = query_data("SELECT 1")'),
        # two edited legacy blocks: both must go, not just the first complete marker block,
        # and the user code after them must survive
        ('{edited}\n{edited}\nprint(1)\n', 'snowflake', 'print(1)'),
    ],
    ids=['qs-plus-legacy', 'two-edited-legacy'],
)
def test_inject_query_to_source_code_removes_every_detected_legacy_block(
    source_template: str, dialect: str, preserved: str
):
    source_code = source_template.format(
        qs=_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
        legacy=_LEGACY_QUERY_DATA_SNIPPET,
        edited=_edited_legacy_snippet(),
    )

    result = _inject_query_to_source_code(source_code, dialect)

    assert _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE in result
    assert result.count('def query_data') == 1
    assert result.count('# ### INJECTED_CODE ####') == 1
    assert preserved in result
    assert deprecated_query_endpoint_notice({'parameters': {'script': [result]}}) is None


@pytest.mark.parametrize(
    ('source_template', 'dialect', 'preserved'),
    [
        # a legacy block whose END marker was lost: it must NOT be stripped (its content runs to the
        # end of the script, so stripping it would delete the user's code); the notice asks for a
        # manual fix instead
        ('{no_end}\nprint(1)\n', 'bigquery', 'print(1)'),
        # a stray start marker before a current Query Service block: the stray block ends at the next
        # start marker, so it must not pair with the Query Service block's END marker and swallow it
        ('{stray}\n{qs}\nprint(2)\n', 'snowflake', 'print(2)'),
    ],
    ids=['legacy-without-end-marker', 'stray-start-marker-before-qs-block'],
)
def test_inject_query_to_source_code_keeps_unterminated_legacy_block(
    source_template: str, dialect: str, preserved: str
):
    source_code = source_template.format(
        qs=_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE,
        no_end=_LEGACY_QUERY_DATA_SNIPPET.replace('# ### END_OF_INJECTED_CODE ####', ''),
        stray=(
            '# ### INJECTED_CODE ####\n'
            'def query_data(q):\n'
            "    url = f'{kbc_url}/v2/storage/branch/{b}/workspaces/{w}/query'\n"
        ),
    )

    result = _inject_query_to_source_code(source_code, dialect)

    # the unterminated legacy block is kept, so the user code around it survives
    assert preserved in result
    assert result.count(_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE) == 1
    # the legacy block is still detected, with the manual-fix notice
    configuration = {'parameters': {'script': [result]}}
    assert deprecated_query_endpoint_notice(configuration) == UNTERMINATED_LEGACY_BLOCK_NOTICE


def test_inject_query_to_source_code_inserts_snippet_where_first_removed_block_was():
    """An edited legacy block is stripped before the snippet is reinjected; the snippet must land where
    the removed block was, so a `from __future__ import` above the block stays at the top of the file
    (otherwise it would end up behind the snippet and become a SyntaxError)."""
    source_code = 'from __future__ import annotations\n\n' + _edited_legacy_snippet() + '\nprint("app")\n'

    result = _inject_query_to_source_code(source_code, 'snowflake')

    assert result.startswith('from __future__ import annotations\n')
    assert result.index('from __future__ import annotations') < result.index(_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE)
    assert _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE in result
    assert 'print("app")' in result
    assert result.count('def query_data') == 1
    compile(result, '<data-app>', 'exec')  # the future import must stay ahead of the snippet


_UNTERMINATED_LEGACY_SCRIPT = (
    '# ### INJECTED_CODE ####\n'
    'import os\n'
    '\n'
    '\n'
    'def query_data(query: str):\n'
    "    url = f\"{os.environ['KBC_URL']}/v2/storage/branch/{b}/workspaces/{w}/query\"\n"
    '    return url\n'
)


@pytest.mark.parametrize(
    ('source_template',),
    [
        # a plain script with a leading `from __future__ import`
        pytest.param('from __future__ import annotations\n\nprint("app")\n', id='plain-script'),
        # an unterminated legacy script passed back as source_code, with a leading `from __future__ import`
        pytest.param(
            'from __future__ import annotations\n\n{no_end}\nprint("app")\n',
            id='unterminated-legacy-script',
        ),
        # module docstring, comments and a future import all stay ahead of the prepended snippet
        pytest.param(
            '"""My app."""\n# a comment\nfrom __future__ import annotations\n\nimport streamlit\n',
            id='docstring-comments-future-import',
        ),
    ],
)
def test_inject_query_to_source_code_prepend_keeps_future_import_first(source_template: str):
    """When no terminated block was removed and no placeholder exists, the snippet is prepended -- but
    after any leading module docstring / comments / `from __future__ import ...` statements, so the
    future import stays the first statement of the file and the saved script does not raise a
    SyntaxError."""
    source_code = source_template.format(no_end=_UNTERMINATED_LEGACY_SCRIPT)

    result = _inject_query_to_source_code(source_code, 'snowflake')

    if 'from __future__' in result:
        # the future import stays ahead of the snippet's imports, i.e. at the top of the file
        assert result.index('from __future__ import annotations') < result.index(
            _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE
        )
    compile(result, '<data-app>', 'exec')  # no SyntaxError: the future import stays at the top


def test_inject_query_to_source_code_strips_legacy_snippet_next_to_placeholder():
    """`{QUERY_DATA_FUNCTION}` plus the legacy snippet: stripping the legacy snippet is what keeps a
    single query_data definition here (the marker-block replacement alone would not cover this input)."""
    source_code = f'header\n{{QUERY_DATA_FUNCTION}}\n{_LEGACY_QUERY_DATA_SNIPPET}\nfooter\n'

    result = _inject_query_to_source_code(source_code, 'snowflake')

    assert _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE in result
    assert _LEGACY_QUERY_DATA_SNIPPET not in result
    assert '{QUERY_DATA_FUNCTION}' not in result
    assert result.count('def query_data') == 1
    assert deprecated_query_endpoint_notice({'parameters': {'script': [result]}}) is None


@pytest.mark.parametrize(
    ('configuration', 'expected'),
    [
        (
            {'parameters': {'script': [_LEGACY_QUERY_DATA_SNIPPET, 'import streamlit']}},
            DEPRECATED_QUERY_ENDPOINT_NOTICE,
        ),
        (
            # the customer added retries and changed the URL building, the marker block and the path remain
            {
                'parameters': {
                    'script': [
                        (
                            '# ### INJECTED_CODE ####\n'
                            'def query_data(q):\n'
                            '    for _ in range(5):\n'
                            "        url = f'{base}/v2/storage/branch/{b}/workspaces/{w}/query'\n"
                            '# ### END_OF_INJECTED_CODE ####\n'
                        )
                    ]
                }
            },
            DEPRECATED_QUERY_ENDPOINT_NOTICE,
        ),
        # a legacy block whose END marker was lost is still detected (its content runs to the end of the script)
        (
            {
                'parameters': {
                    'script': [
                        (
                            '# ### INJECTED_CODE ####\n'
                            'def query_data(q):\n'
                            "        url = f'{kbc_url}/v2/storage/branch/{b}/workspaces/{w}/query'\n"
                        )
                    ]
                }
            },
            UNTERMINATED_LEGACY_BLOCK_NOTICE,
        ),
        # the workspace id segment excludes `/`, so a nested path does not match
        (
            {
                'parameters': {
                    'script': [
                        (
                            '# ### INJECTED_CODE ####\n'
                            "        url = f'{kbc_url}/v2/storage/branch/{b}/workspaces/{w}/sub/query'\n"
                            '# ### END_OF_INJECTED_CODE ####\n'
                        )
                    ]
                }
            },
            None,
        ),
        ({'parameters': {'script': [_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE]}}, None),
        # the path outside of the marker block is the app's own code
        (
            {
                'parameters': {
                    'script': [
                        f'{_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE}\nrequests.post(f"{{u}}/workspaces/{{w}}/query")'
                    ]
                }
            },
            None,
        ),
        ({'parameters': {'script': []}}, None),
        ({'parameters': {}}, None),
        ({}, None),
    ],
    ids=[
        'legacy',
        'legacy-edited',
        'legacy-unterminated',
        'legacy-slash-in-id',
        'query-service',
        'path-outside-block',
        'empty-script',
        'no-script',
        'no-parameters',
    ],
)
def test_deprecated_query_endpoint_notice(configuration: dict, expected: str | None):
    assert deprecated_query_endpoint_notice(configuration) == expected


def test_deprecated_query_endpoint_notice_scans_many_unterminated_markers_block_by_block():
    """A crafted script with many unterminated start markers must be scanned block by block (linear),
    not by one pattern backtracking over the whole text. The time bound is generous on purpose: on this
    ~540 KB input the old quadratic pattern clearly exceeds it (54 KB used to take ~4 s), while a linear
    scan stays far below it."""
    markers = '# ### INJECTED_CODE ####\n' * 20000
    start = time.monotonic()
    assert deprecated_query_endpoint_notice({'parameters': {'script': [markers]}}) is None
    assert (
        deprecated_query_endpoint_notice({'parameters': {'script': [markers + '/workspaces/123/query']}})
        == UNTERMINATED_LEGACY_BLOCK_NOTICE
    )
    assert time.monotonic() - start < 5


def test_get_query_function_code_selects_snippets():
    assert _get_query_function_code('snowflake') == _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE
    assert _get_query_function_code('bigquery') == _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE
    with pytest.raises(ValueError, match='Unsupported SQL dialect'):
        _get_query_function_code('UNKNOWN')


@pytest.mark.parametrize(
    'values',
    [
        {
            'type': 'streamlit',
            'state': 'created',
        },
        {
            'type': 'streamlit',
            'state': 'running',
        },
        {
            'type': 'streamlit',
            'state': 'stopped',
        },
        {
            'type': 'something else',
            'state': 'something else',
        },
    ],
)
def test_data_app_summary_from_dict_minimal(values: JsonDict) -> None:
    """Test creating DataAppSummary from dict with required fields."""
    data_app = {
        'component_id': 'comp-1',
        'configuration_id': 'cfg-1',
        'data_app_id': 'app-1',
        'project_id': 'proj-1',
        'branch_id': 'branch-1',
        'config_version': 'v1',
        'deployment_url': 'https://example.com/app',
        'auto_suspend_after_seconds': 3600,
    }
    data_app.update(values)
    model = DataAppSummary.model_validate(data_app)
    assert model.component_id == 'comp-1'
    assert model.configuration_id == 'cfg-1'
    assert model.state == values['state']
    assert model.type == values['type']
    assert model.deployment_url == 'https://example.com/app'
    assert model.auto_suspend_after_seconds == 3600


class TestGetDataAppsFiltering:
    """Tests for get_data_apps filtering behavior by component_id."""

    @pytest.mark.asyncio
    async def test_get_data_apps_filters_by_component_id(self, mocker, mcp_context_client: Context) -> None:
        """When listing data apps, only apps with DATA_APP_COMPONENT_ID are returned."""
        keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)

        # Mock list_data_apps to return apps with different component_ids
        keboola_client.data_science_client.list_data_apps = mocker.AsyncMock(
            return_value=[
                _make_data_app_response(component_id=DATA_APP_COMPONENT_ID, data_app_id='app-1'),
                _make_data_app_response(component_id='keboola.sandboxes', data_app_id='app-2'),
                _make_data_app_response(component_id=DATA_APP_COMPONENT_ID, data_app_id='app-3'),
                _make_data_app_response(component_id='other.component', data_app_id='app-4'),
            ]
        )
        keboola_client.storage_client.configuration_list = mocker.AsyncMock(
            return_value=[{'id': 'cfg-123', 'version': 7}]
        )

        # Mock ProjectLinksManager
        mock_link = Link(type='ui-dashboard', title='Data Apps', url='https://example.com/data-apps')
        mocker.patch(
            'keboola_mcp_server.tools.data_apps.ProjectLinksManager.from_client',
            return_value=mocker.AsyncMock(get_data_app_dashboard_link=mocker.MagicMock(return_value=mock_link)),
        )

        result = await get_data_apps(ctx=mcp_context_client)

        # Only apps with DATA_APP_COMPONENT_ID should be returned
        assert len(result.data_apps) == 2
        data_app_ids = [app.data_app_id for app in result.data_apps]
        assert 'app-1' in data_app_ids
        assert 'app-3' in data_app_ids
        assert 'app-2' not in data_app_ids
        assert 'app-4' not in data_app_ids
        # The /v2 record has no config version; the Storage listing supplies it.
        assert [app.config_version for app in result.data_apps] == ['7', '7']

    @pytest.mark.asyncio
    async def test_get_data_apps_returns_empty_when_no_matching_apps(self, mocker, mcp_context_client: Context) -> None:
        """When no apps match DATA_APP_COMPONENT_ID, an empty list is returned."""
        keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)

        # Mock list_data_apps to return apps with different component_ids
        keboola_client.data_science_client.list_data_apps = mocker.AsyncMock(
            return_value=[
                _make_data_app_response(component_id='keboola.sandboxes', data_app_id='app-1'),
                _make_data_app_response(component_id='other.component', data_app_id='app-2'),
            ]
        )

        mock_link = Link(type='ui-dashboard', title='Data Apps', url='https://example.com/data-apps')
        mocker.patch(
            'keboola_mcp_server.tools.data_apps.ProjectLinksManager.from_client',
            return_value=mocker.AsyncMock(get_data_app_dashboard_link=mocker.MagicMock(return_value=mock_link)),
        )

        result = await get_data_apps(ctx=mcp_context_client)

        assert len(result.data_apps) == 0


class TestFetchDataApp:
    """Tests for _fetch_data_app."""

    @pytest.mark.asyncio
    async def test_fetch_data_app_by_configuration_id_validates_component_id(
        self, mocker, keboola_client: KeboolaClient
    ) -> None:
        """When fetching by configuration_id, raises ValueError if component_id doesn't match."""
        wrong_component_id = 'keboola.sandboxes'
        configuration_id = 'cfg-123'
        data_app_id = 'app-123'

        # Mock configuration_detail to return valid config
        keboola_client.storage_client.configuration_detail = mocker.AsyncMock(
            return_value={
                'id': configuration_id,
                'name': 'test-app',
                'description': 'test',
                'configuration': {'parameters': {'id': data_app_id}},
                'version': 1,
            }
        )

        # Mock get_data_app to return app with wrong component_id
        keboola_client.data_science_client.get_data_app = mocker.AsyncMock(
            return_value=_make_data_app_response(
                component_id=wrong_component_id, data_app_id=data_app_id, config_id=configuration_id
            )
        )

        with pytest.raises(ValueError, match=f'Data app tools only support {DATA_APP_COMPONENT_ID} component'):
            await _fetch_data_app(keboola_client, configuration_id=configuration_id)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('app_type', 'with_repo', 'expected_repo_url'),
        [
            pytest.param('streamlit', False, None, id='streamlit'),
            # A Streamlit config embeds its code: no repo read even when asked.
            pytest.param('streamlit', True, None, id='streamlit_with_repo'),
            pytest.param('python-js', False, None, id='python_js_without_repo'),
            pytest.param('python-js', True, 'https://managed.repo/org/app.git', id='python_js_with_repo'),
        ],
    )
    async def test_fetch_data_app_succeeds_with_correct_component(
        self,
        mocker,
        keboola_client: KeboolaClient,
        app_type: str,
        with_repo: bool,
        expected_repo_url: str | None,
    ) -> None:
        """When component_id matches DATA_APP_COMPONENT_ID, fetch succeeds; the git repo is read only when asked."""
        data_app_id = 'app-123'
        config_id = 'cfg-123'

        data_app_response = _make_data_app_response(
            component_id=DATA_APP_COMPONENT_ID, data_app_id=data_app_id, config_id=config_id
        ).model_copy(
            update={
                'type': app_type,
                'production': AppProductionResponse(
                    desired_deployment_id='dep-2', actual_deployment_id='dep-1', desired_config_version='3'
                ),
            }
        )

        keboola_client.data_science_client.get_data_app = mocker.AsyncMock(return_value=data_app_response)
        keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
            return_value=AppGitRepoResponse(https_url='https://managed.repo/org/app.git', is_managed_git_repo=True)
        )
        keboola_client.storage_client.configuration_detail = mocker.AsyncMock(
            return_value={
                'id': config_id,
                'name': 'test-app',
                'description': 'test',
                'configuration': {
                    'parameters': {
                        'id': data_app_id,
                        'dataApp': {'streamlit': {'config.toml': ''}} if app_type == 'streamlit' else {'slug': 'a'},
                    },
                    'authorization': {},
                    'storage': {},
                },
                'version': 2,
            }
        )

        result = await _fetch_data_app(keboola_client, configuration_id=config_id, with_repo=with_repo)

        assert keboola_client.data_science_client.get_app_git_repo.await_count == int(expected_repo_url is not None)
        assert result.repo_url == expected_repo_url
        assert result.data_app_id == data_app_id
        assert result.component_id == DATA_APP_COMPONENT_ID
        assert result.config_version == '2'
        assert result.desired_deployment_id == 'dep-2'
        assert result.state == 'starting'
        assert result.published_config_version == '3'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('service_url', 'slug', 'is_draft', 'expected_url'),
        [
            pytest.param(
                'https://served-app-123.hub.test.keboola.com',
                'my-app',
                True,
                'https://served-app-123.hub.test.keboola.com',
                id='service_url_wins',
            ),
            # Before its first run the service reports no URL; a draft's slug never changes.
            pytest.param(None, 'my-app', True, 'https://my-app-app-123.hub.test.keboola.com', id='never_run_draft'),
            # A prod app's slug can still move until its first deploy.
            pytest.param(None, 'my-app', False, None, id='never_run_prod'),
            pytest.param(None, None, True, None, id='never_run_without_slug'),
        ],
    )
    async def test_fetch_data_app_reports_the_app_url_before_its_first_run(
        self,
        mocker,
        keboola_client: KeboolaClient,
        service_url: str | None,
        slug: str | None,
        is_draft: bool,
        expected_url: str | None,
    ) -> None:
        data_app_response = _make_data_app_response().model_copy(update={'url': service_url})
        keboola_client.data_science_client.get_data_app = mocker.AsyncMock(return_value=data_app_response)
        data_app_block = ({'slug': slug} if slug else {}) | ({'isDraft': True} if is_draft else {})
        keboola_client.storage_client.configuration_detail = mocker.AsyncMock(
            return_value={
                'id': 'cfg-123',
                'name': 'test-app',
                'description': 'test',
                'configuration': {'parameters': {'id': 'app-123', 'dataApp': data_app_block}},
                'version': 1,
            }
        )

        result = await _fetch_data_app(keboola_client, configuration_id='cfg-123')

        assert result.deployment_url == expected_url


# =============================================================================
# FOLDER METADATA TESTS
# =============================================================================


@pytest.mark.parametrize(
    (
        'configuration_id',
        'folder',
        'app_count',
        'app_folders',
        'expect_folder_set',
        'expect_folder_clear',
        'expect_hint',
    ),
    [
        # Create path (no configuration_id)
        ('', 'Analytics', 0, [], True, False, False),
        ('', '  Analytics  ', 0, [], True, False, False),  # whitespace stripped
        ('', None, 5, [], False, False, False),
        ('', None, 25, ['Analytics'], False, False, True),
        # Update path (with configuration_id)
        ('cfg-1', 'Analytics', 0, [], True, False, False),
        ('cfg-1', None, 5, [], False, False, False),
        # An update without `folder` gives no hint: it would list every data app for nothing.
        ('cfg-1', None, 25, ['Analytics'], False, False, False),
        ('cfg-1', '', 5, [], False, True, False),  # empty string → delete
    ],
    ids=[
        'create_folder_provided',
        'create_folder_whitespace_stripped',
        'create_no_folder_few',
        'create_no_folder_many_with_hint',
        'update_folder_provided',
        'update_no_folder_few',
        'update_no_folder_many_without_hint',
        'update_folder_empty_deletes',
    ],
)
@pytest.mark.asyncio
async def test_modify_streamlit_data_app_folder(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    configuration_id: str,
    folder,
    app_count: int,
    app_folders: list[str],
    expect_folder_set: bool,
    expect_folder_clear: bool,
    expect_hint: bool,
) -> None:
    """Test folder metadata and change_summary hint for modify_streamlit_data_app (create and update paths)."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.storage_client.configuration_folder_update = mocker.AsyncMock(
        side_effect=lambda **kwargs: {'folder': kwargs['folder'] or None}
    )

    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=1)
    workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='default')

    keboola_client.storage_client.project_id = mocker.AsyncMock(return_value='proj-1')

    # Dummy encrypted config
    encrypted_config = {
        'parameters': {'script': ['SELECT 1']},
        'storage': {},
        'authorization': {'app_proxy': {'auth_providers': [], 'auth_rules': []}},
    }
    keboola_client.encryption_client = mocker.AsyncMock()
    keboola_client.encryption_client.encrypt = mocker.AsyncMock(return_value=encrypted_config)

    data_app_response = _make_data_app_response(config_id=configuration_id or 'new-cfg-1')

    if configuration_id:
        # Update path
        existing_data_app = DataApp(
            name='My App',
            component_id=DATA_APP_COMPONENT_ID,
            configuration_id=configuration_id,
            data_app_id='app-1',
            project_id='proj-1',
            branch_id='default',
            config_version='2',
            type='streamlit',
            auto_suspend_after_seconds=900,
            configuration=encrypted_config,
            state='stopped',
        )
        mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', return_value=existing_data_app)
        mocker.patch(
            'keboola_mcp_server.tools.data_apps.modify_streamlit_data_app_internal',
            mocker.AsyncMock(return_value=(existing_data_app, encrypted_config, None)),
        )
        keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    else:
        # Create path
        mocker.patch(
            'keboola_mcp_server.tools.data_apps.DataAppConfig.model_validate',
            return_value=mocker.MagicMock(authorization={'app_proxy': {'auth_providers': [], 'auth_rules': []}}),
        )
        keboola_client.data_science_client = mocker.AsyncMock()
        keboola_client.data_science_client.create_data_app = mocker.AsyncMock(return_value=data_app_response)

    mocker.patch(
        'keboola_mcp_server.tools.components.utils.get_config_folders',
        mocker.AsyncMock(return_value=(app_count, app_folders)),
    )

    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        source_code='import streamlit as st\n{QUERY_DATA_FUNCTION}\nst.write("hello")',
        packages=[],
        authentication_type='no-auth',
        configuration_id=configuration_id,
        change_description='test',
        folder=folder,
    )

    assert isinstance(result, ModifiedDataAppOutput)
    folder_calls = keboola_client.storage_client.configuration_folder_update.call_args_list
    if expect_folder_set or expect_folder_clear:
        assert len(folder_calls) == 1
        assert folder_calls[0].kwargs['folder'] == folder.strip()
    else:
        assert len(folder_calls) == 0
    if expect_hint:
        assert result.change_summary is not None
        assert str(app_count) in result.change_summary
    else:
        assert result.change_summary is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('source_code', 'expect_hint'),
    [
        # an update without `source_code` keeps the legacy block: the hint must be present
        pytest.param(None, True, id='update_without_source_keeps_legacy'),
        # an update with `source_code` migrates the app: the hint must be absent
        pytest.param(
            'import streamlit as st\n{QUERY_DATA_FUNCTION}\nst.write("hello")',
            False,
            id='update_with_source_migrates',
        ),
    ],
)
async def test_modify_streamlit_data_app_update_change_summary_deprecation_hint(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    source_code: str | None,
    expect_hint: bool,
) -> None:
    """The user-visible half of the deprecation feature: the change_summary hint is present when an
    update keeps the legacy injected query_data, and once an update with source_code migrated it the
    summary reports the migration (and the NULL/boolean/BYTES value changes) instead of saying nothing.
    Drives the real `modify_streamlit_data_app_internal` (encryption is a passthrough), so the given
    `source_code` actually decides the outcome instead of a mocked-away return value."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=1)
    workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='123')
    keboola_client.storage_client.project_id = mocker.AsyncMock(return_value='proj-1')

    # encryption is a passthrough, so the config the tool inspects is the real updated one
    keboola_client.encryption_client = mocker.AsyncMock()
    keboola_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=lambda config, **kwargs: config)

    existing_data_app = DataApp(
        name='My App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='123',
        config_version='2',
        type='streamlit',
        auto_suspend_after_seconds=900,
        configuration={
            'parameters': {
                'script': [_LEGACY_QUERY_DATA_SNIPPET],
                'dataApp': {'slug': 'my-app', 'secrets': {'WORKSPACE_ID': '1', 'BRANCH_ID': '123'}},
            },
        },
        state='stopped',
        deprecation_notice=DEPRECATED_QUERY_ENDPOINT_NOTICE,
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', return_value=existing_data_app)
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})

    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        source_code=source_code,
        packages=[],
        authentication_type='no-auth',
        configuration_id='cfg-1',
        change_description='test',
    )

    assert isinstance(result, ModifiedDataAppOutput)
    if expect_hint:
        assert result.change_summary is not None
        assert DEPRECATED_QUERY_ENDPOINT_NOTICE in result.change_summary
        assert MIGRATED_QUERY_ENDPOINT_NOTICE not in result.change_summary
    else:
        # the update migrated the app: the summary reports the migration and the value changes
        assert result.change_summary is not None
        assert DEPRECATED_QUERY_ENDPOINT_NOTICE not in result.change_summary
        assert MIGRATED_QUERY_ENDPOINT_NOTICE in result.change_summary


@pytest.mark.asyncio
async def test_modify_streamlit_data_app_change_summary_reports_migration_below_unterminated_legacy_block(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
) -> None:
    """An app whose legacy injected block lost its END marker cannot be migrated by stripping, so the
    unterminated warning stays. But when the update injects the Query Service `query_data` through a
    `{QUERY_DATA_FUNCTION}` placeholder below that unterminated legacy block, the later Query Service
    definition is the one that runs -- `change_summary` must then report the migration notice (NULL,
    boolean and BYTES value changes + redeploy hint) alongside the unterminated warning."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=1)
    workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='123')
    keboola_client.storage_client.project_id = mocker.AsyncMock(return_value='proj-1')

    # encryption is a passthrough, so the config the tool inspects is the real updated one
    keboola_client.encryption_client = mocker.AsyncMock()
    keboola_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=lambda config, **kwargs: config)

    unterminated_legacy = _LEGACY_QUERY_DATA_SNIPPET.replace('# ### END_OF_INJECTED_CODE ####', '')
    existing_data_app = DataApp(
        name='My App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='123',
        config_version='2',
        type='streamlit',
        auto_suspend_after_seconds=900,
        configuration={
            'parameters': {
                'script': [unterminated_legacy],
                'dataApp': {'slug': 'my-app', 'secrets': {'WORKSPACE_ID': '1', 'BRANCH_ID': '123'}},
            },
        },
        state='stopped',
        deprecation_notice=UNTERMINATED_LEGACY_BLOCK_NOTICE,
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', return_value=existing_data_app)
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})

    # the placeholder sits below the unterminated legacy `def query_data`, so the injected Query
    # Service function is defined later and overrides the legacy one at runtime
    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        source_code=f'{unterminated_legacy}\n{{QUERY_DATA_FUNCTION}}\n',
        packages=[],
        authentication_type='no-auth',
        configuration_id='cfg-1',
        change_description='test',
    )

    assert isinstance(result, ModifiedDataAppOutput)
    assert result.change_summary is not None
    assert UNTERMINATED_LEGACY_BLOCK_NOTICE in result.change_summary
    assert MIGRATED_QUERY_ENDPOINT_NOTICE in result.change_summary


@pytest.mark.asyncio
async def test_modify_streamlit_data_app_change_summary_no_migration_above_unterminated_legacy_block(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
) -> None:
    """Negative counterpart of the test above: with no `{QUERY_DATA_FUNCTION}` placeholder below the
    unterminated legacy block, the update prepends the Query Service snippet ABOVE it, so the later
    legacy `query_data` definition is the one that runs. `change_summary` must keep the unterminated
    warning but must NOT report a migration -- the `query_service_function_overrides_legacy_block`
    check is what keeps the migration notice out here (dropping that conjunct would add it)."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=1)
    workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='123')
    keboola_client.storage_client.project_id = mocker.AsyncMock(return_value='proj-1')

    # encryption is a passthrough, so the config the tool inspects is the real updated one
    keboola_client.encryption_client = mocker.AsyncMock()
    keboola_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=lambda config, **kwargs: config)

    unterminated_legacy = _LEGACY_QUERY_DATA_SNIPPET.replace('# ### END_OF_INJECTED_CODE ####', '')
    existing_data_app = DataApp(
        name='My App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='123',
        config_version='2',
        type='streamlit',
        auto_suspend_after_seconds=900,
        configuration={
            'parameters': {
                'script': [unterminated_legacy],
                'dataApp': {'slug': 'my-app', 'secrets': {'WORKSPACE_ID': '1', 'BRANCH_ID': '123'}},
            },
        },
        state='stopped',
        deprecation_notice=UNTERMINATED_LEGACY_BLOCK_NOTICE,
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', return_value=existing_data_app)
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})

    # no `{QUERY_DATA_FUNCTION}` placeholder: the snippet is prepended above the unterminated
    # legacy block, so the later legacy `def query_data` still overrides the Query Service one
    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        source_code=f'{unterminated_legacy}\n',
        packages=[],
        authentication_type='no-auth',
        configuration_id='cfg-1',
        change_description='test',
    )

    assert isinstance(result, ModifiedDataAppOutput)
    assert result.change_summary is not None
    assert UNTERMINATED_LEGACY_BLOCK_NOTICE in result.change_summary
    assert MIGRATED_QUERY_ENDPOINT_NOTICE not in result.change_summary


@pytest.mark.parametrize(
    ('configuration_id', 'fail_at', 'state', 'expected_response'),
    [
        # Update: failure at the re-fetch step, running app keeps the "redeploy required" hint.
        ('cfg-1', '_fetch_data_app', 'running', 'updated (redeploy required to apply changes in the running app)'),
        # Update: failure at the FIRST post-write step (metadata) on a never-deployed app -> still partial, no hint.
        ('cfg-1', 'set_cfg_update_metadata', 'notDeployed', 'updated'),
        # Create: failure at a post-write step.
        ('', 'set_cfg_creation_metadata', None, 'created'),
    ],
    ids=['update_refetch_running', 'update_metadata_stopped', 'create_metadata'],
)
@pytest.mark.asyncio
async def test_modify_streamlit_data_app_partial_success_when_response_building_fails(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    configuration_id: str,
    fail_at: str,
    state: str | None,
    expected_response: str,
) -> None:
    """Regression for AJDA-2852: when the API write commits but a post-write response-building step raises,
    the tool must return a truthful partial success (not a ToolError) so the agent does not retry and
    double-apply the change. Parametrized over which post-write step fails to prove the partial path is reached
    regardless of failure point, and that the response wording still reflects the app state."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)

    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=1)
    workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='default')
    keboola_client.storage_client.project_id = mocker.AsyncMock(return_value='proj-1')

    encrypted_config = {
        'parameters': {'script': ['SELECT 1']},
        'storage': {},
        'authorization': {'app_proxy': {'auth_providers': [], 'auth_rules': []}},
    }
    keboola_client.encryption_client = mocker.AsyncMock()
    keboola_client.encryption_client.encrypt = mocker.AsyncMock(return_value=encrypted_config)

    boom = RuntimeError('boom while building response')

    if configuration_id:
        existing_data_app = DataApp(
            name='My App',
            component_id=DATA_APP_COMPONENT_ID,
            configuration_id=configuration_id,
            data_app_id='app-1',
            project_id='proj-1',
            branch_id='default',
            config_version='27',
            type='streamlit',
            auto_suspend_after_seconds=900,
            configuration=encrypted_config,
            state=state,
            desired_deployment_id=None if state == 'notDeployed' else 'dep-1',
        )
        mocker.patch(
            'keboola_mcp_server.tools.data_apps.modify_streamlit_data_app_internal',
            mocker.AsyncMock(return_value=(existing_data_app, encrypted_config, None)),
        )
        # The write commits and returns the new version...
        keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={'version': 28})
        # ...but a post-write enrichment step blows up.
        mocker.patch(f'keboola_mcp_server.tools.data_apps.{fail_at}', side_effect=boom)
        committing_mock = keboola_client.storage_client.configuration_update
    else:
        mocker.patch(
            'keboola_mcp_server.tools.data_apps.DataAppConfig.model_validate',
            return_value=mocker.MagicMock(authorization={'app_proxy': {'auth_providers': [], 'auth_rules': []}}),
        )
        keboola_client.data_science_client = mocker.AsyncMock()
        keboola_client.data_science_client.create_data_app = mocker.AsyncMock(
            return_value=_make_data_app_response(config_id='new-cfg-1')
        )
        # The app is created, but a post-write enrichment step blows up.
        mocker.patch(f'keboola_mcp_server.tools.data_apps.{fail_at}', side_effect=boom)
        committing_mock = keboola_client.data_science_client.create_data_app

    # Must NOT raise (no ToolError) even though a post-write step failed.
    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        source_code='import streamlit as st\n{QUERY_DATA_FUNCTION}\nst.write("hello")',
        packages=['pandas'],
        authentication_type='no-auth',
        configuration_id=configuration_id,
        change_description='test',
    )

    assert isinstance(result, ModifiedDataAppOutput)
    # The committing write happened exactly once and is never retried within the call.
    committing_mock.assert_awaited_once()
    assert result.change_summary is not None
    # The response truthfully reports the change landed and warns against retrying.
    assert 'do not retry' in result.change_summary.lower()
    # Response wording mirrors the success path (redeploy hint only for running/starting apps).
    assert result.response == expected_response
    if configuration_id:
        assert 'WAS updated' in result.change_summary
        # New version surfaced from the write response despite the failed re-fetch.
        assert '28' in result.change_summary
        assert result.data_app.config_version == '28'
    else:
        assert 'WAS created' in result.change_summary


@pytest.mark.asyncio
async def test_partial_output_helpers_never_raise_when_summary_construction_fails(mocker) -> None:
    """The partial-output helpers promise 'MUST NOT raise' even if the primary DataAppSummary construction
    fails -- they must fall back to a summary built from primitives instead of letting a committed write
    surface as a ToolError (AJDA-2852)."""
    from keboola_mcp_server.tools.data_apps import _partial_create_output, _partial_update_output

    links_manager = mocker.MagicMock()
    links_manager.get_data_app_links.return_value = []

    # --- update helper: force the primary model_validate to raise ---
    data_app_pre = DataApp(
        name='My App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='default',
        config_version='27',
        type='streamlit',
        configuration={'authorization': {}},
        state='running',
        desired_deployment_id='dep-1',
    )
    mocker.patch.object(DataAppSummary, 'model_validate', side_effect=RuntimeError('validate boom'))
    update_out = _partial_update_output(
        data_app_pre=data_app_pre,
        links_manager=links_manager,
        configuration_id='cfg-1',
        name='My App',
        new_version='28',
    )
    assert isinstance(update_out, ModifiedDataAppOutput)
    assert update_out.data_app.configuration_id == 'cfg-1'
    assert update_out.data_app.data_app_id == 'app-1'
    assert update_out.data_app.config_version == '28'  # falls back to the new version from the write response
    assert update_out.response == 'updated (redeploy required to apply changes in the running app)'

    # --- create helper: force the primary from_api_response to raise ---
    data_app_resp = _make_data_app_response(config_id='new-cfg-1', data_app_id='app-2')
    mocker.patch.object(DataAppSummary, 'from_api_response', side_effect=RuntimeError('from_api boom'))
    create_out = _partial_create_output(
        data_app_resp=data_app_resp,
        links_manager=links_manager,
        validated_config=mocker.MagicMock(authorization={}),
        name='My App',
    )
    assert isinstance(create_out, ModifiedDataAppOutput)
    assert create_out.data_app.configuration_id == 'new-cfg-1'
    assert create_out.data_app.data_app_id == 'app-2'
    assert 'WAS created' in (create_out.change_summary or '')


@pytest.mark.asyncio
async def test_modify_streamlit_data_app_update_skips_metadata_when_version_missing(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
) -> None:
    """When the update response carries no numeric version, set_cfg_update_metadata must be SKIPPED rather than
    stamped with the (now-stale) pre-update version, which would record a misleading UPDATED_BY_MCP version
    (review hardening on AJDA-2852). The tool still returns a normal success."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)

    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=1)
    workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='default')
    keboola_client.storage_client.project_id = mocker.AsyncMock(return_value='proj-1')

    encrypted_config = {
        'parameters': {'script': ['SELECT 1']},
        'storage': {},
        'authorization': {'app_proxy': {'auth_providers': [], 'auth_rules': []}},
    }
    keboola_client.encryption_client = mocker.AsyncMock()
    keboola_client.encryption_client.encrypt = mocker.AsyncMock(return_value=encrypted_config)

    existing_data_app = DataApp(
        name='My App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='default',
        config_version='27',
        type='streamlit',
        auto_suspend_after_seconds=900,
        configuration=encrypted_config,
        state='stopped',
    )
    mocker.patch(
        'keboola_mcp_server.tools.data_apps.modify_streamlit_data_app_internal',
        mocker.AsyncMock(return_value=(existing_data_app, encrypted_config, None)),
    )
    # Committing write succeeds but the response carries no version.
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    # Let the rest of the (best-effort) response building succeed.
    set_meta = mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=existing_data_app))

    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        source_code='import streamlit as st\n{QUERY_DATA_FUNCTION}\nst.write("hello")',
        packages=['pandas'],
        authentication_type='no-auth',
        configuration_id='cfg-1',
        change_description='test',
    )

    assert isinstance(result, ModifiedDataAppOutput)
    assert result.response == 'updated'
    # The misleading pre-update-version stamp must NOT happen when the new version is unknown.
    set_meta.assert_not_awaited()


# ===== Tests for modify_python_js_data_app =====


from keboola_mcp_server.clients.data_science import (  # noqa: E402
    AppGitAccessTokenResponse,
    AppGitRepoResponse,
    CreatedGitCredentialResponse,
)
from keboola_mcp_server.tools.data_apps import (  # noqa: E402
    CreatedGitCredentialOutput,
    ModifiedPythonJsDataAppOutput,
    _is_draft_config,
    _organization_git_error_hint,
    _update_existing_code_data_app_config,
    _validate_branch_update,
    create_python_js_data_app_git_credential,
    modify_python_js_data_app,
)

_NODE_20 = '1.7.2_python-3.11_node-20'
_NODE_24 = '1.7.2_python-3.13_node-24'
_RUNTIMES = [
    # The live catalog lists the default tag twice; the default entry is the one reported.
    RuntimeResponse(
        type='python-js', description='Python 3.11 + Node.js 20 (pinned)', is_type_default=False, image_tag=_NODE_20
    ),
    RuntimeResponse(type='python-js', description='Python 3.11 + Node.js 20', is_type_default=True, image_tag=_NODE_20),
    RuntimeResponse(
        type='python-js', description='Python 3.13 + Node.js 24', is_type_default=False, image_tag=_NODE_24
    ),
    RuntimeResponse(type='streamlit', description='Streamlit', is_type_default=True, image_tag='streamlit-1.0'),
]
_PYTHON_JS_IMAGES = [
    RuntimeImage(version=_NODE_20, description='Python 3.11 + Node.js 20', is_default=True),
    RuntimeImage(version=_NODE_24, description='Python 3.13 + Node.js 24'),
]


def _make_python_js_data_app_response(
    data_app_id: str = 'app-pyjs-1',
    config_id: str = 'cfg-pyjs-1',
) -> DataAppResponse:
    return DataAppResponse(
        id=data_app_id,
        project_id='proj-1',
        component_id=DATA_APP_COMPONENT_ID,
        branch_id='branch-1',
        config_id=config_id,
        type='python-js',
        state='notDeployed',
        url='https://demo.canary-orion.keboola.dev',
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('name', 'slug_kwargs', 'expected_slug', 'expected_error'),
    [
        # Explicit slug is honored verbatim (unchanged behavior).
        ('My App', {'slug': 'custom-slug'}, 'custom-slug', None),
        # Omitted slug is auto-derived from `name` (AI-3634) — clean base on the prod path.
        ('My App', {}, 'my-app', None),
        # Empty-string slug is treated as omitted and derived.
        ('My App', {'slug': ''}, 'my-app', None),
        # Special characters collapse to single hyphens and leading/trailing hyphens are stripped.
        ('  Sales & Revenue!! ', {}, 'sales-revenue', None),
        # A name that slugifies to nothing falls back to a sensible default slug.
        ('!!!', {}, 'data-app', None),
        # A long (~60-char) name is capped at MAX_DATA_APP_SLUG_LENGTH (50) so the derived slug
        # stays within the data-app URL-prefix limit enforced by the UI (AI-3634).
        ('a' * 60, {}, 'a' * 50, None),
        # An explicit slug at the DNS-label max (63 chars) is accepted and written verbatim (AI-3634).
        ('My App', {'slug': 'a' * 63}, 'a' * 63, None),
        # An explicit slug over 63 chars is rejected with a clear length error (AI-3634); the message
        # also flags the tighter 50-char UI URL-prefix limit.
        ('My App', {'slug': 'a' * 64}, None, 'slug must be at most 63 characters'),
    ],
)
async def test_modify_python_js_data_app_create_prod_derives_or_honors_slug(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    name: str,
    slug_kwargs: dict,
    expected_slug: str,
    expected_error: str | None,
) -> None:
    """Prod create path (no `parent_configuration_id`): an explicit slug is written verbatim (when it
    is at most 63 chars, else rejected), and an omitted/empty slug is auto-derived from `name` as a
    clean DNS-label-safe slug (AI-3634)."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(
        return_value=_make_python_js_data_app_response()
    )
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    if expected_error is not None:
        with pytest.raises(ValueError, match=expected_error):
            await modify_python_js_data_app(ctx=mcp_context_client, name=name, description='desc', **slug_kwargs)
        keboola_client.data_science_client.create_data_app.assert_not_awaited()
        return

    await modify_python_js_data_app(ctx=mcp_context_client, name=name, description='desc', **slug_kwargs)

    create_kwargs = keboola_client.data_science_client.create_data_app.await_args.kwargs
    serialized = create_kwargs['configuration'].model_dump(by_alias=True, exclude_none=True)
    assert serialized['parameters']['dataApp']['slug'] == expected_slug


@pytest.mark.asyncio
@pytest.mark.parametrize(
    (
        'stored_name',
        'stored_slug',
        'is_draft',
        'state',
        'desired_deployment_id',
        'stored_oidc',
        'kwargs',
        'expected_slug',
    ),
    [
        # Never deployed, generic slug from the UI → the slug follows the new name.
        ('New App', 'new-app', False, 'notDeployed', None, None, {'name': 'Sales Dashboard'}, 'sales-dashboard'),
        # Never deployed and already renamed once → it keeps following.
        ('Sales Dashboard', 'sales-dashboard', False, 'notDeployed', None, None, {'name': 'Revenue'}, 'revenue'),
        # A UI-derived slug that kept repeated hyphens still counts as following the name.
        ('Sales & Ops', 'sales---ops', False, 'notDeployed', None, None, {'name': 'Ops Board'}, 'ops-board'),
        # First deploy in progress → the URL is being served, the slug stays.
        ('New App', 'new-app', False, 'starting', 'dep-1', None, {'name': 'Sales'}, 'new-app'),
        # Deployed before → a rename keeps the slug.
        ('New App', 'new-app', False, 'suspended', 'dep-1', None, {'name': 'Sales'}, 'new-app'),
        # A custom slug that never followed the name → a rename keeps it.
        ('Sales Dashboard', 'sales', False, 'notDeployed', None, None, {'name': 'Revenue'}, 'sales'),
        # Drafts never change their slug on rename.
        (
            'New App',
            'new-app-draft-a1b2c3',
            True,
            'notDeployed',
            None,
            None,
            {'name': 'Sales'},
            'new-app-draft-a1b2c3',
        ),
        # Same name → nothing to follow.
        ('New App', 'new-app', False, 'notDeployed', None, None, {'name': 'New App'}, 'new-app'),
        # An explicit slug on a deployed prod app is written.
        ('Sales', 'sales', False, 'running', 'dep-1', None, {'name': 'Sales', 'slug': 'kpis'}, 'kpis'),
        # The callback URL contains the slug, so a rename keeps it on an OIDC app...
        ('New App', 'new-app', False, 'notDeployed', None, _OIDC_WITH_SECRET, {'name': 'Sales'}, 'new-app'),
        # ...and on an app that is switched to OIDC by this update...
        (
            'New App',
            'new-app',
            False,
            'notDeployed',
            None,
            None,
            {
                'name': 'Sales',
                'authentication_type': 'oidc',
                'oidc': OidcAuthConfig(client_id='c', issuer_url='https://i'),
            },
            'new-app',
        ),
        # ...but not on an app that is switched away from OIDC.
        (
            'New App',
            'new-app',
            False,
            'notDeployed',
            None,
            _OIDC_WITH_SECRET,
            {'name': 'Sales', 'authentication_type': 'basic-auth'},
            'sales',
        ),
        # An explicit slug still moves an OIDC app.
        ('Sales', 'sales', False, 'running', 'dep-1', _OIDC_WITH_SECRET, {'name': 'Sales', 'slug': 'kpis'}, 'kpis'),
        # A retry after the secret page: the first round already wrote the explicit slug, yet the
        # IdP warning must still reach the agent.
        ('Sales', 'kpis', False, 'running', 'dep-1', _OIDC_NO_SECRET, {'name': 'Sales', 'slug': 'kpis'}, 'kpis'),
    ],
)
async def test_modify_python_js_data_app_update_slug(
    mocker,
    mcp_context_client: Context,
    stored_name: str,
    stored_slug: str,
    is_draft: bool,
    state: str,
    desired_deployment_id: str | None,
    stored_oidc: dict | None,
    kwargs: dict,
    expected_slug: str,
) -> None:
    """Update path: a rename moves a name-following slug until first deploy; then only an explicit slug.

    An OIDC app keeps its slug on a rename, because the callback URL registered at the IdP contains it.
    """
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    data_app_block: dict = {'slug': stored_slug}
    if is_draft:
        data_app_block |= {'isDraft': True, 'parentConfigurationId': 'cfg-prod'}
    configuration: dict = {'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': data_app_block}}
    if stored_oidc:
        configuration['authorization'] = _stored(stored_oidc)
    existing = DataApp(
        name=stored_name,
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='2',
        type='python-js',
        configuration=configuration,
        state=state,
        desired_deployment_id=desired_deployment_id,
    )
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(side_effect=[existing, existing.model_copy(update={'config_version': '3'})]),
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    result = await modify_python_js_data_app(ctx=mcp_context_client, description='', configuration_id='cfg-1', **kwargs)

    new_cfg = keboola_client.storage_client.configuration_update.await_args.kwargs['configuration']
    assert new_cfg['parameters']['dataApp']['slug'] == expected_slug
    register_at_idp = stored_oidc is not None and 'slug' in kwargs
    if expected_slug == stored_slug and not register_at_idp:
        assert 'slug' not in (result.change_summary or '')
    elif expected_slug != stored_slug:
        assert f"'{expected_slug}'" in result.change_summary
        # The explicit-slug rows are deployed apps; every other change is a rename of a never-deployed one.
        expected_phrase = 'old URL stops working' if 'slug' in kwargs else 'Nothing to do or undo'
        assert expected_phrase in result.change_summary
    callback_url = f'https://{expected_slug}-app-1.hub.test.keboola.com/_proxy/callback'
    assert result.oidc_callback_url == (None if is_draft else callback_url)
    assert (callback_url in (result.change_summary or '')) is register_at_idp
    if register_at_idp:
        assert 'at the identity provider before you redeploy' in result.change_summary


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('slug', 'is_draft', 'error_match'),
    [
        ('kpis', True, 'slug cannot be changed on a draft'),
        ('Not A Label', False, 'only lowercase letters, digits and hyphens'),
        ('-kpis', False, 'must not start or end with a hyphen'),
        ('a' * 64, False, 'at most 63 characters'),
    ],
)
async def test_modify_python_js_data_app_update_rejects_invalid_slug(
    mocker,
    mcp_context_client: Context,
    slug: str,
    is_draft: bool,
    error_match: str,
) -> None:
    """Update path rejects an explicit slug on a draft and any slug that is not a DNS label."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    existing = (
        _make_python_js_draft_data_app(configuration_id='cfg-1', data_app_id='app-1', parent_configuration_id='p')
        if is_draft
        else _make_python_js_prod_data_app(configuration_id='cfg-1')
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=existing))

    with pytest.raises(ValueError, match=error_match):
        await modify_python_js_data_app(
            ctx=mcp_context_client, name=existing.name, description='', configuration_id='cfg-1', slug=slug
        )
    keboola_client.storage_client.configuration_update.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(('auto_suspend_after_seconds', 'expected_auto_suspend'), [(300, 300), (None, 900)])
async def test_modify_python_js_data_app_create_calls_full_provisioning_chain(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    auto_suspend_after_seconds: int | None,
    expected_auto_suspend: int,
) -> None:
    """Create path: POST /apps with type=python-js + useManagedGitRepo, fetch repo URL. Git
    credential creation is now a separate tool — not exercised here."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    app_response = _make_python_js_data_app_response()
    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(return_value=app_response)
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )

    # avoid hitting Storage API for metadata helpers
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        slug='my-app',
        auto_suspend_after_seconds=auto_suspend_after_seconds,
    )

    assert isinstance(result, ModifiedPythonJsDataAppOutput)
    assert result.response == 'created'
    assert result.repo_url == 'https://managed.repo/org/app.git'
    assert result.data_app.repo_url == 'https://managed.repo/org/app.git'
    assert result.data_app.type == 'python-js'
    keboola_client.data_science_client.get_custom_domain_callbacks.assert_not_awaited()
    assert result.oidc_callback_urls == [result.oidc_callback_url]

    # Verify the create payload was python-js + managed repo
    create_kwargs = keboola_client.data_science_client.create_data_app.await_args.kwargs
    assert create_kwargs['app_type'] == 'python-js'
    assert create_kwargs['use_managed_git_repo'] is True
    # Verify auto_suspend_after_seconds flows through and we don't pin runtime.image (the
    # platform now picks a default for python-js apps).
    serialized = create_kwargs['configuration'].model_dump(by_alias=True, exclude_none=True)
    assert serialized['parameters']['autoSuspendAfterSeconds'] == expected_auto_suspend
    assert serialized['parameters']['dataApp']['slug'] == 'my-app'
    assert 'image' not in serialized.get('runtime', {})
    # Created with the auto-workspace flag so the platform provisions a per-app workspace
    # and sets WORKSPACE_ID itself.
    assert serialized['runtime']['workspace'] == {'enabled': True}
    # KBC_TOKEN / KBC_URL / BRANCH_ID are injected by the platform at runtime — the MCP must
    # not bake them into the stored config.
    assert 'secrets' not in serialized['parameters']['dataApp']
    # Prod apps must NOT be marked as draft (UT-4000).
    assert 'isDraft' not in serialized['parameters']['dataApp']
    # Default `authentication_type='default'` produces basic-auth on create (safe-by-default).
    assert serialized['authorization']['app_proxy']['auth_providers'] == [{'id': 'simpleAuth', 'type': 'password'}]
    assert serialized['authorization']['app_proxy']['auth_rules'] == [
        {'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['simpleAuth']}
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('authentication_type', 'expect_basic_auth'),
    [
        ('default', True),
        ('basic-auth', True),
        ('no-auth', False),
        ('oidc', True),
    ],
)
async def test_modify_python_js_data_app_create_authentication_type(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    authentication_type: str,
    expect_basic_auth: bool,
) -> None:
    """Create path translates authentication_type to the right authorization block:
    'default' and 'basic-auth' → password-protected; 'no-auth' → public.

    Any other type fails closed to password-protected. 'oidc' is rejected on create by validation,
    which is skipped here to check that the create path never makes the app public by mistake."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    app_response = _make_python_js_data_app_response()
    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(return_value=app_response)
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))
    if authentication_type == 'oidc':
        mocker.patch('keboola_mcp_server.tools.data_apps._validate_oidc_args')

    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        slug='my-app',
        authentication_type=cast(Literal['no-auth', 'basic-auth', 'default', 'oidc'], authentication_type),
    )

    assert result.oidc_callback_url == 'https://my-app-app-pyjs-1.hub.test.keboola.com/_proxy/callback'
    assert result.oidc_setup_required is False

    serialized = keboola_client.data_science_client.create_data_app.await_args.kwargs['configuration'].model_dump(
        by_alias=True, exclude_none=True
    )
    auth_rule = serialized['authorization']['app_proxy']['auth_rules'][0]
    if expect_basic_auth:
        assert auth_rule['auth_required'] is True
        assert auth_rule['auth'] == ['simpleAuth']
    else:
        assert auth_rule['auth_required'] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('configuration_id', 'target_is_draft', 'expect_rejected'),
    [
        # The target config is a legacy draft → rejected after _fetch_data_app, before configuration_update.
        ('cfg-draft-1', True, True),
        # A prod app: 'no-auth' stays allowed — public prod apps are legitimate.
        ('cfg-prod-1', False, False),
    ],
    ids=['update_draft_rejected', 'update_prod_allowed'],
)
async def test_modify_python_js_data_app_no_auth_rejected_only_on_drafts(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    configuration_id: str,
    target_is_draft: bool,
    expect_rejected: bool,
) -> None:
    """'no-auth' is only forbidden on drafts: a draft inherits the prod app's data access, so a
    public draft would expose Storage-reading/writing endpoints. Prod apps may still be public."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=CustomDomainCallbacks()
    )
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    data_app_block: dict = {'slug': 'old-slug'}
    if target_is_draft:
        data_app_block['isDraft'] = True
        data_app_block['parentConfigurationId'] = 'cfg-prod-1'
    existing_data_app = DataApp(
        name='Old',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id=configuration_id or 'cfg-draft-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='2',
        type='python-js',
        configuration={'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': data_app_block}},
        state='stopped',
    )
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=existing_data_app),
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    if expect_rejected:
        with pytest.raises(ValueError, match='not allowed on draft data apps'):
            await modify_python_js_data_app(
                ctx=mcp_context_client,
                name='My App',
                description='desc',
                configuration_id=configuration_id,
                authentication_type='no-auth',
            )
        keboola_client.data_science_client.create_data_app.assert_not_called()
        keboola_client.storage_client.configuration_update.assert_not_called()
    else:
        result = await modify_python_js_data_app(
            ctx=mcp_context_client,
            name='My App',
            description='desc',
            configuration_id=configuration_id,
            authentication_type='no-auth',
        )
        assert result.response == 'updated'
        keboola_client.storage_client.configuration_update.assert_awaited_once()
        new_cfg = keboola_client.storage_client.configuration_update.await_args.kwargs['configuration']
        assert new_cfg['authorization']['app_proxy']['auth_rules'] == [
            {'type': 'pathPrefix', 'value': '/', 'auth_required': False}
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('configuration_id', 'target_is_draft', 'authentication_type', 'oidc', 'match'),
    [
        ('cfg-prod-1', False, 'oidc', None, 'oidc.*settings|`oidc`'),
        (
            'cfg-prod-1',
            False,
            'basic-auth',
            OidcAuthConfig(client_id='c', issuer_url='https://i'),
            "authentication_type='oidc'",
        ),
        ('', False, 'oidc', OidcAuthConfig(client_id='c', issuer_url='https://i'), "'basic-auth' first"),
        ('cfg-draft-1', True, 'oidc', OidcAuthConfig(client_id='c', issuer_url='https://i'), 'draft'),
        (
            'cfg-prod-1',
            False,
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://accounts.google.com', allowed_roles=['b']),
            '`groups` claim.*Leave `allowed_roles` out',
        ),
    ],
    ids=[
        'oidc_without_settings',
        'settings_without_oidc',
        'oidc_on_create',
        'oidc_on_draft_update',
        'google_with_roles',
    ],
)
async def test_modify_python_js_data_app_oidc_rejected(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    configuration_id: str,
    target_is_draft: bool,
    authentication_type: str,
    oidc: OidcAuthConfig | None,
    match: str,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')
    data_app_block: dict = {'slug': 'old-slug'}
    if target_is_draft:
        data_app_block.update(isDraft=True, parentConfigurationId='cfg-prod-1')
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(
            return_value=DataApp(
                name='Old',
                component_id=DATA_APP_COMPONENT_ID,
                configuration_id=configuration_id or 'cfg-draft-1',
                data_app_id='app-1',
                project_id='proj-1',
                branch_id='branch-1',
                config_version='2',
                type='python-js',
                configuration={'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': data_app_block}},
                state='stopped',
            )
        ),
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})

    with pytest.raises(ValueError, match=match):
        await modify_python_js_data_app(
            ctx=mcp_context_client,
            name='My App',
            description='desc',
            configuration_id=configuration_id,
            authentication_type=cast(Literal['no-auth', 'basic-auth', 'oidc', 'default'], authentication_type),
            oidc=oidc,
        )
    keboola_client.data_science_client.create_data_app.assert_not_called()
    keboola_client.storage_client.configuration_update.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('configuration_id', 'authentication_type', 'oidc', 'match'),
    [
        ('cfg-1', 'oidc', None, 'oidc.*settings|`oidc`'),
        ('cfg-1', 'basic-auth', OidcAuthConfig(client_id='c', issuer_url='https://i'), "authentication_type='oidc'"),
        ('', 'oidc', OidcAuthConfig(client_id='c', issuer_url='https://i'), "'basic-auth' first"),
        (
            'cfg-1',
            'oidc',
            OidcAuthConfig(client_id='c', issuer_url='https://accounts.google.com', allowed_roles=['b']),
            '`groups` claim.*Leave `allowed_roles` out',
        ),
    ],
    ids=['oidc_without_settings', 'settings_without_oidc', 'oidc_on_create', 'google_with_roles'],
)
async def test_modify_streamlit_data_app_oidc_rejected(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    configuration_id: str,
    authentication_type: str,
    oidc: OidcAuthConfig | None,
    match: str,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    existing = DataApp(
        name='My App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='default',
        config_version='2',
        type='streamlit',
        auto_suspend_after_seconds=900,
        configuration={'parameters': {'dataApp': {'slug': 'my-app', 'secrets': {}}, 'script': ['print(1)']}},
        state='notDeployed',
    )
    fetch = mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=existing))

    with pytest.raises(ValueError, match=match):
        await modify_streamlit_data_app(
            ctx=mcp_context_client,
            name='My App',
            description='desc',
            source_code='print(1)',
            packages=[],
            authentication_type=cast(Literal['no-auth', 'basic-auth', 'oidc', 'default'], authentication_type),
            configuration_id=configuration_id,
            oidc=oidc,
        )
    if oidc is None or not oidc.allowed_roles:
        fetch.assert_not_called()
    keboola_client.data_science_client.create_data_app.assert_not_called()
    keboola_client.storage_client.configuration_update.assert_not_called()


_OIDC_OUTPUT_CASES = pytest.mark.parametrize(
    ('stored_secret', 'allowed_roles', 'expect_setup_required', 'expected_phrases', 'unexpected_phrases'),
    [
        (None, None, True, ['data-apps/cfg-1', 'Authentication', 'client secret'], ['roles']),
        (None, ['admin'], True, ['data-apps/cfg-1', 'client secret'], ['roles', 'again']),
        ('KBC::ProjectSecure::x', ['admin'], False, [], ['client secret', 'allowed_roles']),
        ('KBC::ProjectSecure::x', None, False, [], ['client secret', 'allowed_roles']),
    ],
    ids=['setup_required', 'setup_required_with_roles', 'roles_after_setup', 'setup_done'],
)


def _assert_oidc_output(
    result: ModifiedDataAppOutput | ModifiedPythonJsDataAppOutput,
    written: dict,
    callback_url: str,
    offer_url: MagicMock,
    expect_setup_required: bool,
    expected_phrases: list[str],
    unexpected_phrases: list[str],
    allowed_roles: list[str] | None,
) -> None:
    providers = written['authorization']['app_proxy']['auth_providers']
    assert [(p['id'], p['type'], p['client_id']) for p in providers] == [('oidc-1', 'oidc', 'c')]
    assert providers[0].get('allowed_roles') == allowed_roles
    assert result.oidc_setup_required is expect_setup_required
    assert result.oidc_callback_url == callback_url
    assert result.oidc_callback_urls == [callback_url]
    if not expect_setup_required:
        assert result.change_summary is None
    summary = result.change_summary or ''
    for phrase in expected_phrases:
        assert phrase in summary
    for phrase in unexpected_phrases:
        assert phrase not in summary
    if expect_setup_required:
        offer_url.assert_called_once()
        message, url = offer_url.call_args.args
        assert 'client secret' in message
        assert url.endswith('/data-apps/cfg-1')
        assert url in summary
    else:
        offer_url.assert_not_called()


def _stored_oidc_authorization(stored_secret: str | None) -> dict:
    provider = {'id': 'oidc-1', 'type': 'oidc', 'client_id': 'old', 'issuer_url': 'https://old'}
    if stored_secret:
        provider['#client_secret'] = stored_secret
    return _stored(provider)


@pytest.mark.asyncio
@_OIDC_OUTPUT_CASES
async def test_modify_python_js_data_app_update_oidc_output(
    mocker,
    mcp_context_client: Context,
    stored_secret: str | None,
    allowed_roles: list[str] | None,
    expect_setup_required: bool,
    expected_phrases: list[str],
    unexpected_phrases: list[str],
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    existing = _make_python_js_prod_data_app(configuration_id='cfg-1', data_app_id='app-1')
    existing.configuration['authorization'] = _stored_oidc_authorization(stored_secret)
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(side_effect=[existing, existing.model_copy(update={'config_version': '3'})]),
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))
    offer_url = mocker.patch('keboola_mcp_server.tools.data_apps.offer_url')

    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name=existing.name,
        description='',
        configuration_id='cfg-1',
        authentication_type='oidc',
        oidc=OidcAuthConfig(client_id='c', issuer_url='https://i', allowed_roles=allowed_roles),
    )

    written = keboola_client.storage_client.configuration_update.await_args.kwargs['configuration']
    _assert_oidc_output(
        result,
        written,
        'https://prod-app-1.hub.test.keboola.com/_proxy/callback',
        offer_url,
        expect_setup_required,
        expected_phrases,
        unexpected_phrases,
        allowed_roles,
    )


@pytest.fixture
def streamlit_client(mocker, mcp_context_client: Context, workspace_manager) -> KeboolaClient:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=1)
    workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='default')
    keboola_client.storage_client.project_id = mocker.AsyncMock(return_value='proj-1')
    keboola_client.encryption_client = mocker.AsyncMock()
    keboola_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=lambda config, **_: config)
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))
    return keboola_client


@pytest.mark.asyncio
async def test_modify_streamlit_data_app_create_returns_callback_url(
    mocker, mcp_context_client: Context, streamlit_client: KeboolaClient
) -> None:
    streamlit_client.data_science_client = mocker.AsyncMock()
    streamlit_client.data_science_client.create_data_app = mocker.AsyncMock(
        return_value=_make_data_app_response(data_app_id='app-1', config_id='cfg-1')
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._config_version_or_blank', mocker.AsyncMock(return_value='1'))

    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        source_code='print(1)',
        packages=[],
        authentication_type='basic-auth',
    )

    assert result.oidc_callback_url == 'https://my-app-app-1.hub.test.keboola.com/_proxy/callback'
    assert result.oidc_setup_required is False


@pytest.mark.asyncio
@_OIDC_OUTPUT_CASES
async def test_modify_streamlit_data_app_update_oidc_output(
    mocker,
    mcp_context_client: Context,
    streamlit_client: KeboolaClient,
    stored_secret: str | None,
    allowed_roles: list[str] | None,
    expect_setup_required: bool,
    expected_phrases: list[str],
    unexpected_phrases: list[str],
) -> None:
    existing = DataApp(
        name='My App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='default',
        config_version='2',
        type='streamlit',
        auto_suspend_after_seconds=900,
        configuration={
            'parameters': {'dataApp': {'slug': 'my-app', 'secrets': {}}, 'script': ['print(1)'], 'packages': []},
            'authorization': _stored_oidc_authorization(stored_secret),
        },
        state='notDeployed',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=existing))
    streamlit_client.storage_client.configuration_update = mocker.AsyncMock(return_value={'version': 3})
    offer_url = mocker.patch('keboola_mcp_server.tools.data_apps.offer_url')

    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='Renamed App',
        description='desc',
        source_code='print(2)',
        packages=[],
        authentication_type='oidc',
        configuration_id='cfg-1',
        oidc=OidcAuthConfig(client_id='c', issuer_url='https://i', allowed_roles=allowed_roles),
    )

    written = streamlit_client.storage_client.configuration_update.await_args.kwargs['configuration']
    # The rename keeps the slug: the callback URL registered at the IdP contains it.
    assert written['parameters']['dataApp']['slug'] == 'my-app'
    _assert_oidc_output(
        result,
        written,
        'https://my-app-app-1.hub.test.keboola.com/_proxy/callback',
        offer_url,
        expect_setup_required,
        expected_phrases,
        unexpected_phrases,
        allowed_roles,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('auto_suspend_after_seconds', 'expected_auto_suspend', 'post_write_fails'),
    [(600, 600, False), (None, 3600, False), (None, 3600, True)],
)
async def test_modify_python_js_data_app_update_patches_storage_config(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    auto_suspend_after_seconds: int | None,
    expected_auto_suspend: int,
    post_write_fails: bool,
) -> None:
    """Update path: fetch storage config → merge updates → PATCH via configuration_update.

    An omitted `auto_suspend_after_seconds` keeps the app's value, so a rename leaves it alone. The metadata
    takes the new version from the PUT response; a failed re-read or metadata write after the committed PUT
    still reports success.
    """
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)

    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    existing_data_app = DataApp(
        name='Old',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='2',
        type='python-js',
        configuration={
            'parameters': {'autoSuspendAfterSeconds': 3600, 'dataApp': {'slug': 'old-slug'}},
            'runtime': {'image': {'version': 'old-version'}},
        },
        state='stopped',
    )
    updated_data_app = existing_data_app.model_copy(update={'config_version': '3', 'name': 'New'})

    error = httpx.ConnectError('boom')
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(side_effect=[existing_data_app, error if post_write_fails else updated_data_app]),
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={'version': 3})
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=CustomDomainCallbacks()
    )
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    set_metadata = mocker.patch(
        'keboola_mcp_server.tools.data_apps.set_cfg_update_metadata',
        mocker.AsyncMock(side_effect=error if post_write_fails else None),
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='New',
        description='new desc',
        configuration_id='cfg-1',
        auto_suspend_after_seconds=auto_suspend_after_seconds,
    )

    assert isinstance(result, ModifiedPythonJsDataAppOutput)
    assert set_metadata.await_args.kwargs['configuration_version'] == 3
    if post_write_fails:
        assert result.data_app.config_version == '3'
        assert 'WAS updated' in (result.change_summary or '')
    else:
        assert result.response == 'updated'
    # The PATCH should carry merged config
    patch_kwargs = keboola_client.storage_client.configuration_update.await_args.kwargs
    new_cfg = patch_kwargs['configuration']
    assert new_cfg['parameters']['autoSuspendAfterSeconds'] == expected_auto_suspend
    # The platform now picks a default image for python-js apps; the MCP must NOT overwrite a
    # legacy image pin already in the config, but must NOT force it to any new value either.
    assert new_cfg['runtime']['image']['version'] == 'old-version'
    # slug must remain untouched (immutable)
    assert new_cfg['parameters']['dataApp']['slug'] == 'old-slug'
    # An update that does not pass `storage_access` leaves `runtime.workspace` alone — see
    # `test_modify_python_js_data_app_update_storage_access` for the full matrix.
    assert 'workspace' not in new_cfg['runtime']
    # KBC_TOKEN / KBC_URL / BRANCH_ID are injected by the platform at runtime — the MCP must
    # not write them back into the stored config on update either.
    assert 'secrets' not in new_cfg['parameters']['dataApp']


def _git_update_setup(mocker, mcp_context_client: Context, workspace_manager, existing: DataApp, results: list):
    """Mocks of an update through git-repo/change: `_fetch_data_app` answers `results` in turn."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(side_effect=results))
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=CustomDomainCallbacks()
    )
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(ssh_url=None, https_url=None, is_managed_git_repo=False)
    )
    keboola_client.encryption_client = mocker.AsyncMock()
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))
    return keboola_client


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('is_managed', 'expected_call'),
    [
        pytest.param(
            False,
            {'target': 'external', 'repository': 'r', 'branch': 'feature-x', 'entrypoint': None, 'auth': None},
            id='external_sends_the_stored_repository',
        ),
        pytest.param(
            True,
            {'target': 'managed', 'repository': None, 'branch': 'feature-x', 'entrypoint': None, 'auth': None},
            id='managed',
        ),
    ],
)
async def test_modify_python_js_data_app_update_branch_goes_through_git_repo_change(
    mocker, mcp_context_client: Context, workspace_manager, is_managed: bool, expected_call: dict
) -> None:
    existing = _make_external_git_data_app(is_managed_git_repo=is_managed)
    changed_configuration = copy.deepcopy(existing.configuration)
    changed_configuration['parameters']['dataApp']['git']['branch'] = 'feature-x'
    refreshed = existing.model_copy(update={'config_version': '2', 'configuration': changed_configuration})
    keboola_client = _git_update_setup(
        mocker, mcp_context_client, workspace_manager, existing, [existing, refreshed, refreshed]
    )
    keboola_client.data_science_client.change_app_git_repository.return_value = GitRepositoryChangeResponse(
        is_managed_git_repo=is_managed, branch='feature-x', auth_type='password', config_version='2'
    )

    result = await modify_python_js_data_app(
        ctx=mcp_context_client, name='', description='', configuration_id='cfg-1', branch='feature-x'
    )

    keboola_client.data_science_client.change_app_git_repository.assert_awaited_once_with('app-1', **expected_call)
    written = keboola_client.storage_client.configuration_update.await_args.kwargs['configuration']
    assert written['parameters']['dataApp']['git'] == changed_configuration['parameters']['dataApp']['git']
    keboola_client.encryption_client.encrypt.assert_not_called()
    assert result.response == 'updated'
    assert result.change_summary is not None
    assert 'feature-x' in result.change_summary
    assert 'deploy_data_app' in result.change_summary


@pytest.mark.asyncio
async def test_modify_python_js_data_app_update_reports_a_git_change_that_changed_nothing(
    mocker, mcp_context_client: Context, workspace_manager
) -> None:
    existing = _make_external_git_data_app(is_managed_git_repo=False)
    keboola_client = _git_update_setup(mocker, mcp_context_client, workspace_manager, existing, [existing] * 3)
    keboola_client.data_science_client.change_app_git_repository.return_value = None

    result = await modify_python_js_data_app(
        ctx=mcp_context_client, name='', description='', configuration_id='cfg-1', branch='main'
    )

    assert result.change_summary is not None
    assert 'already' in result.change_summary


@pytest.mark.asyncio
async def test_modify_python_js_data_app_update_git_conflict_stops_before_any_config_write(
    mocker, mcp_context_client: Context, workspace_manager
) -> None:
    existing = _make_external_git_data_app(is_managed_git_repo=False)
    keboola_client = _git_update_setup(mocker, mcp_context_client, workspace_manager, existing, [existing])
    keboola_client.data_science_client.change_app_git_repository.side_effect = _git_change_error(
        409, {'context': {'reason': 'openDrafts'}}
    )
    keboola_client.data_science_client.list_drafts.return_value = []

    with pytest.raises(ValueError, match='open drafts'):
        await modify_python_js_data_app(
            ctx=mcp_context_client, name='', description='', configuration_id='cfg-1', branch='feature-x'
        )

    keboola_client.storage_client.configuration_update.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', ['oidc', 'slug'])
async def test_modify_python_js_data_app_update_local_checks_run_before_the_git_change(
    mocker, mcp_context_client: Context, workspace_manager, failing: str
) -> None:
    existing = _make_external_git_data_app(is_managed_git_repo=False)
    keboola_client = _git_update_setup(mocker, mcp_context_client, workspace_manager, existing, [existing] * 3)
    kwargs: dict = {}
    if failing == 'oidc':
        kwargs = {
            'authentication_type': 'oidc',
            'oidc': OidcAuthConfig(client_id='c', issuer_url='https://accounts.google.com', allowed_roles=['admins']),
        }
        match = 'allowed_roles'
    else:
        mocker.patch('keboola_mcp_server.tools.data_apps._resolve_slug_update', side_effect=ValueError('bad slug'))
        match = 'bad slug'

    with pytest.raises(ValueError, match=match):
        await modify_python_js_data_app(
            ctx=mcp_context_client, name='', description='', configuration_id='cfg-1', branch='feature-x', **kwargs
        )

    keboola_client.data_science_client.change_app_git_repository.assert_not_called()
    keboola_client.storage_client.configuration_update.assert_not_called()


def _storage_error(status: int) -> httpx.HTTPStatusError:
    request = httpx.Request('PUT', 'https://connection.keboola.com/v2/storage/x')
    return httpx.HTTPStatusError(f'{status} refused', request=request, response=httpx.Response(status, request=request))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('failing_step', 'error', 'caller_fault'),
    [
        pytest.param('reread', RuntimeError('read failed'), False, id='reread'),
        pytest.param('write', _storage_error(403), True, id='write_refused'),
        pytest.param('write', _storage_error(500), False, id='write_broken'),
    ],
)
async def test_modify_python_js_data_app_update_says_the_git_change_is_done_when_the_rest_fails(
    mocker, mcp_context_client: Context, workspace_manager, failing_step: str, error: Exception, caller_fault: bool
) -> None:
    existing = _make_external_git_data_app(is_managed_git_repo=False)
    results = [existing, error] if failing_step == 'reread' else [existing, existing]
    keboola_client = _git_update_setup(mocker, mcp_context_client, workspace_manager, existing, results)
    if failing_step == 'write':
        keboola_client.storage_client.configuration_update.side_effect = error
    keboola_client.data_science_client.change_app_git_repository.return_value = GitRepositoryChangeResponse(
        branch='feature-x', config_version='2'
    )

    with pytest.raises(Exception) as excinfo:
        await modify_python_js_data_app(
            ctx=mcp_context_client, name='', description='', configuration_id='cfg-1', branch='feature-x'
        )

    message = str(excinfo.value)
    assert 'The Git change of data app "cfg-1" is done' in message
    assert 'other fields were not saved' in message
    assert 'without branch, git_repository and git_auth' in message
    assert str(error) in message
    assert excinfo.value.__cause__ is error
    assert is_caller_error(excinfo.value) is caller_fault


@pytest.mark.asyncio
async def test_modify_python_js_data_app_update_keeps_the_write_error_when_git_changed_nothing(
    mocker, mcp_context_client: Context, workspace_manager
) -> None:
    existing = _make_external_git_data_app(is_managed_git_repo=False)
    keboola_client = _git_update_setup(mocker, mcp_context_client, workspace_manager, existing, [existing] * 3)
    error = _storage_error(500)
    keboola_client.storage_client.configuration_update.side_effect = error
    keboola_client.data_science_client.change_app_git_repository.return_value = None

    with pytest.raises(httpx.HTTPStatusError) as excinfo:
        await modify_python_js_data_app(
            ctx=mcp_context_client, name='', description='', configuration_id='cfg-1', branch='main'
        )

    assert excinfo.value is error


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('storage_access', 'expected_workspace'),
    [
        (None, {'enabled': True}),
        (True, {'enabled': True}),
        (False, None),
    ],
    ids=['omitted_defaults_on', 'explicit_on', 'opted_out'],
)
async def test_modify_python_js_data_app_create_storage_access(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    storage_access: bool | None,
    expected_workspace: JsonDict | None,
) -> None:
    """`storage_access` drives Storage access on create through `runtime.workspace.enabled`.
    Omitting it keeps the historical create default (Storage access on). The MCP never writes a
    `WORKSPACE_ID` secret, so it never resolves its own workspace for the app."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value='wid-mcp')

    app_response = _make_python_js_data_app_response()
    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(return_value=app_response)
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        slug='my-app',
        storage_access=storage_access,
    )

    serialized = keboola_client.data_science_client.create_data_app.await_args.kwargs['configuration'].model_dump(
        by_alias=True, exclude_none=True
    )
    # `exclude_none=True` prunes the whole `runtime` block when the MCP sets no fields in it
    # (image is platform-default, workspace off), hence the `.get` chain rather than indexing.
    assert serialized.get('runtime', {}).get('workspace') == expected_workspace
    assert serialized['parameters']['dataApp'].get('secrets') is None
    # The agent must be able to verify Storage access rather than assume it.
    assert result.data_app.storage_access_enabled is (storage_access is not False)
    workspace_manager.get_data_app_workspace_id.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('storage_access', 'existing_workspace', 'existing_secrets', 'expected_workspace', 'expected_secrets'),
    [
        # Omitting `storage_access` never changes Storage access -- an unrelated edit (rename,
        # auto-suspend) must not grant or revoke it.
        (None, None, {'KEEP': 'x'}, None, {'KEEP': 'x'}),
        (None, {'enabled': True}, {'KEEP': 'x'}, {'enabled': True}, {'KEEP': 'x'}),
        (None, None, {'KEEP': 'x', 'WORKSPACE_ID': 'wid-old'}, None, {'KEEP': 'x', 'WORKSPACE_ID': 'wid-old'}),
        # Explicit enable -- an existing flagless app becomes Storage-enabled through MCP alone.
        (True, None, {'KEEP': 'x'}, {'enabled': True}, {'KEEP': 'x'}),
        # An older app that already carries a WORKSPACE_ID secret keeps it on enable: it may be a
        # workspace the user wired up outside the MCP.
        (
            True,
            None,
            {'KEEP': 'x', 'WORKSPACE_ID': 'wid-user'},
            {'enabled': True},
            {'KEEP': 'x', 'WORKSPACE_ID': 'wid-user'},
        ),
        # Explicit disable.
        (False, {'enabled': True}, {'KEEP': 'x'}, {'enabled': False}, {'KEEP': 'x'}),
        # Disabling must strip a legacy secret: secrets reach the app as env vars regardless of
        # `runtime.workspace`, so leaving it behind would keep WORKSPACE_ID flowing into an app we
        # just reported as having no Storage access.
        (False, {'enabled': True}, {'KEEP': 'x', 'WORKSPACE_ID': 'wid-stale'}, {'enabled': False}, {'KEEP': 'x'}),
    ],
    ids=[
        'omitted_stays_off',
        'omitted_stays_on',
        'omitted_keeps_legacy_secret',
        'explicit_enable',
        'explicit_enable_keeps_legacy_secret',
        'explicit_disable',
        'explicit_disable_strips_legacy_secret',
    ],
)
async def test_modify_python_js_data_app_update_storage_access(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    storage_access: bool | None,
    existing_workspace: JsonDict | None,
    existing_secrets: JsonDict,
    expected_workspace: JsonDict | None,
    expected_secrets: JsonDict,
) -> None:
    """On update, `storage_access` is the only thing that moves Storage access. Omitting it leaves
    the stored config alone -- no silent backfill."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)

    # A workspace-pinned session has no MCP-managed workspace; the update must not need one.
    workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(
        side_effect=ValueError('No MCP-managed workspace exists for this project/branch')
    )

    existing_runtime: JsonDict = {'image': {'version': 'old-version'}}
    if existing_workspace is not None:
        existing_runtime['workspace'] = existing_workspace
    existing_data_app = DataApp(
        name='Old',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='2',
        type='python-js',
        configuration={
            'parameters': {
                'autoSuspendAfterSeconds': 900,
                'dataApp': {'slug': 'old-slug', 'secrets': dict(existing_secrets)},
            },
            'runtime': existing_runtime,
        },
        state='stopped',
    )
    updated_data_app = existing_data_app.model_copy(update={'config_version': '3'})

    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(side_effect=[existing_data_app, updated_data_app]),
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=CustomDomainCallbacks()
    )
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='Old',
        description='desc',
        configuration_id='cfg-1',
        auto_suspend_after_seconds=600,
        storage_access=storage_access,
    )

    new_cfg = keboola_client.storage_client.configuration_update.await_args.kwargs['configuration']
    assert new_cfg['runtime'].get('workspace') == expected_workspace
    assert new_cfg['parameters']['dataApp']['secrets'] == expected_secrets
    # A legacy `runtime.image.version` pin stays untouched whatever happens to the workspace flag.
    assert new_cfg['runtime']['image']['version'] == 'old-version'
    expected_enabled = expected_workspace == {'enabled': True} or 'WORKSPACE_ID' in expected_secrets
    assert result.data_app.storage_access_enabled is expected_enabled
    workspace_manager.get_data_app_workspace_id.assert_not_awaited()


@pytest.mark.asyncio
async def test_modify_python_js_data_app_create_passes_storage_through(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
) -> None:
    """Create path forwards a caller-supplied `storage` block (with direct-grant) into the DSAPI payload."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    app_response = _make_python_js_data_app_response()
    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(return_value=app_response)
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    storage = {
        'output': {
            'tables': [
                {'destination': 'in.c-ex-generic-v2.earthquake_events', 'unload_strategy': 'direct-grant'},
            ],
        },
    }

    _ = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        slug='my-app',
        storage=storage,
    )

    serialized = keboola_client.data_science_client.create_data_app.await_args.kwargs['configuration'].model_dump(
        by_alias=True, exclude_none=True
    )
    assert serialized['storage'] == storage


@pytest.mark.parametrize('passed_storage', [{}, {'input': {}, 'output': {}}], ids=['empty', 'all_empty_objects'])
@pytest.mark.asyncio
async def test_modify_python_js_data_app_create_omits_empty_storage(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    passed_storage,
) -> None:
    """Create path never persists an empty `storage` block (it collapses to `[]` server-side, AI-3135)."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    app_response = _make_python_js_data_app_response()
    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(return_value=app_response)
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    _ = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        slug='my-app',
        storage=passed_storage,
    )

    serialized = keboola_client.data_science_client.create_data_app.await_args.kwargs['configuration'].model_dump(
        by_alias=True, exclude_none=True
    )
    assert 'storage' not in serialized


@pytest.mark.asyncio
async def test_modify_python_js_data_app_update_replaces_storage(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
) -> None:
    """Update path: a non-empty `storage` argument replaces the entire stored storage block."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)

    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    existing_data_app = DataApp(
        name='Old',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='2',
        type='python-js',
        configuration={
            'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'old-slug'}},
            'runtime': {'image': {'version': 'old-version'}},
            'storage': {'input': {'tables': [{'source': 'in.c-main.stale', 'destination': 'stale.csv'}]}},
        },
        state='stopped',
    )
    updated_data_app = existing_data_app.model_copy(update={'config_version': '3', 'name': 'New'})

    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(side_effect=[existing_data_app, updated_data_app]),
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=CustomDomainCallbacks()
    )
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    new_storage = {
        'output': {
            'tables': [
                {'destination': 'in.c-ex-generic-v2.earthquake_events', 'unload_strategy': 'direct-grant'},
            ],
        },
    }

    await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='New',
        description='new desc',
        configuration_id='cfg-1',
        auto_suspend_after_seconds=600,
        storage=new_storage,
    )

    patch_kwargs = keboola_client.storage_client.configuration_update.await_args.kwargs
    assert patch_kwargs['configuration']['storage'] == new_storage


@pytest.mark.asyncio
async def test_modify_python_js_data_app_storage_validation_rejects_missing_source(
    mcp_context_client: Context,
) -> None:
    """An output table with neither `source` nor `unload_strategy='direct-grant'` must be rejected.

    The `@tool_errors()` decorator wraps the underlying RecoverableValidationError into a
    fastmcp ToolError before it surfaces to the caller.
    """
    from fastmcp.exceptions import ToolError

    with pytest.raises(ToolError, match="'source' is a required property"):
        await modify_python_js_data_app(
            ctx=mcp_context_client,
            name='My App',
            description='desc',
            slug='my-app',
            storage={'output': {'tables': [{'destination': 'in.c-ex.foo'}]}},
        )


@pytest.mark.parametrize(
    ('existing_runtime', 'image_version', 'expected_runtime'),
    [
        pytest.param({'image': {'version': 'old'}}, None, {'image': {'version': 'old'}}, id='unset_keeps_pin'),
        pytest.param(
            {'workspace': {'enabled': True}},
            _NODE_24,
            {'workspace': {'enabled': True}, 'image': {'version': _NODE_24}},
            id='sets_pin',
        ),
        pytest.param({'image': {'version': 'old'}}, '', None, id='empty_drops_pin_and_empty_runtime'),
        pytest.param(
            {'image': {'version': 'old'}, 'workspace': {'enabled': True}},
            '',
            {'workspace': {'enabled': True}},
            id='empty_drops_pin_keeps_workspace',
        ),
    ],
)
def test_update_existing_code_data_app_config_image_version(
    existing_runtime: JsonDict, image_version: str | None, expected_runtime: JsonDict | None
) -> None:
    existing = {
        'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'x'}, 'imageVersion': 'legacy'},
        'runtime': existing_runtime,
    }
    new = _update_existing_code_data_app_config(existing, auto_suspend_after_seconds=600, image_version=image_version)
    assert new.get('runtime') == expected_runtime
    # Setting or dropping a pin also drops the legacy `parameters.imageVersion` spelling.
    assert ('imageVersion' in new['parameters']) is (image_version is None)
    assert new['parameters']['autoSuspendAfterSeconds'] == 600
    # original must not be mutated
    assert existing['parameters']['autoSuspendAfterSeconds'] == 900


@pytest.mark.parametrize(
    ('configuration', 'expected_image', 'expected_pinned'),
    [
        pytest.param({'runtime': {'image': {'version': _NODE_24}}}, _PYTHON_JS_IMAGES[1], True, id='offered_pin'),
        pytest.param({'parameters': {'imageVersion': _NODE_24}}, _PYTHON_JS_IMAGES[1], True, id='legacy_pin'),
        pytest.param(
            {'runtime': {'image': {'version': 'gone'}}},
            RuntimeImage(version='gone', description='no longer offered by the platform'),
            True,
            id='dropped_pin',
        ),
        pytest.param({'parameters': {}}, _PYTHON_JS_IMAGES[0], False, id='no_pin_follows_default'),
    ],
)
def test_resolve_app_image(configuration: JsonDict, expected_image: RuntimeImage, expected_pinned: bool) -> None:
    assert _resolve_app_image(configuration, _PYTHON_JS_IMAGES) == (expected_image, expected_pinned)


@pytest.fixture
def python_js_image_client(mocker, mcp_context_client: Context, workspace_manager) -> KeboolaClient:
    """A client whose python-js create and update paths both succeed against `_RUNTIMES`."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=CustomDomainCallbacks()
    )
    keboola_client.data_science_client.list_runtimes = mocker.AsyncMock(return_value=_RUNTIMES)
    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(
        return_value=_make_python_js_data_app_response()
    )
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(https_url='https://managed.repo/org/app.git', is_managed_git_repo=True)
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_python_js_prod_data_app(configuration_id='cfg-1')),
    )
    for helper in ('set_cfg_creation_metadata', 'set_cfg_update_metadata'):
        mocker.patch(f'keboola_mcp_server.tools.data_apps.{helper}', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))
    return keboola_client


@pytest.mark.asyncio
async def test_modify_python_js_data_app_create_pins_image_version(
    mcp_context_client: Context, python_js_image_client: KeboolaClient
) -> None:
    await modify_python_js_data_app(ctx=mcp_context_client, name='My App', description='desc', image_version=_NODE_24)

    configuration = python_js_image_client.data_science_client.create_data_app.await_args.kwargs['configuration']
    assert configuration.model_dump(by_alias=True, exclude_none=True)['runtime']['image'] == {'version': _NODE_24}


@pytest.mark.asyncio
async def test_modify_python_js_data_app_update_pins_image_version(
    mcp_context_client: Context, python_js_image_client: KeboolaClient
) -> None:
    result = await modify_python_js_data_app(
        ctx=mcp_context_client, name='My App', description='desc', configuration_id='cfg-1', image_version=_NODE_24
    )

    written = python_js_image_client.storage_client.configuration_update.await_args.kwargs['configuration']
    assert written['runtime']['image'] == {'version': _NODE_24}
    assert result.change_summary is not None
    assert f"Backend set to image '{_NODE_24}'" in result.change_summary


@pytest.mark.asyncio
async def test_modify_python_js_data_app_image_version_fails_closed_without_catalog(
    mcp_context_client: Context, python_js_image_client: KeboolaClient
) -> None:
    python_js_image_client.data_science_client.list_runtimes.side_effect = httpx.ConnectError('catalog down')

    with pytest.raises(ValueError, match='runtimes catalog is unavailable'):
        await modify_python_js_data_app(
            ctx=mcp_context_client, name='My App', description='desc', configuration_id='cfg-1', image_version=_NODE_24
        )

    python_js_image_client.storage_client.configuration_update.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('configuration_id', 'image_version'),
    [
        pytest.param('', 'node-24', id='create_unknown_tag'),
        # A tag of another app type is not a python-js image.
        pytest.param('cfg-1', 'streamlit-1.0', id='update_other_type_tag'),
    ],
)
async def test_modify_python_js_data_app_rejects_unknown_image_version(
    mcp_context_client: Context, python_js_image_client: KeboolaClient, configuration_id: str, image_version: str
) -> None:
    with pytest.raises(ValueError, match=re.escape(f'Unknown image_version "{image_version}"')) as exc:
        await modify_python_js_data_app(
            ctx=mcp_context_client,
            name='My App',
            description='desc',
            configuration_id=configuration_id,
            image_version=image_version,
        )

    # The error lists the valid tags, so the agent can retry with one.
    assert _NODE_20 in str(exc.value) and _NODE_24 in str(exc.value)
    python_js_image_client.data_science_client.create_data_app.assert_not_awaited()
    python_js_image_client.storage_client.configuration_update.assert_not_awaited()


def test_update_existing_code_data_app_config_keeps_auto_suspend_when_omitted() -> None:
    existing = {'parameters': {'autoSuspendAfterSeconds': 3600, 'dataApp': {'slug': 'x'}}}
    new = _update_existing_code_data_app_config(existing)
    assert new['parameters']['autoSuspendAfterSeconds'] == 3600


def test_update_existing_code_data_app_config_default_auth_preserves_existing() -> None:
    """`authentication_type='default'` must not touch an existing authorization block (e.g. OIDC)."""
    existing_authorization = {
        'app_proxy': {
            'auth_providers': [{'id': 'oidc', 'type': 'oidc', 'issuer_url': 'https://issuer'}],
            'auth_rules': [{'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['oidc']}],
        }
    }
    existing = {
        'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'x'}},
        'authorization': existing_authorization,
    }
    new = _update_existing_code_data_app_config(existing, auto_suspend_after_seconds=900, authentication_type='default')
    # Deepcopy makes it equal-but-not-identical.
    assert new['authorization'] == existing_authorization


@pytest.mark.parametrize(
    ('existing_authorization', 'expected_provider'),
    [
        (
            {'app_proxy': {'auth_providers': [{'id': 'simpleAuth', 'type': 'password'}], 'auth_rules': []}},
            {'id': 'oidc-1', 'type': 'oidc', 'client_id': 'c', 'issuer_url': 'https://i'},
        ),
        (
            {
                'app_proxy': {
                    'auth_providers': [{'id': 'oidc-1', 'type': 'oidc', '#client_secret': 'KBC::ProjectSecure::abc'}],
                    'auth_rules': [],
                }
            },
            {
                'id': 'oidc-1',
                'type': 'oidc',
                '#client_secret': 'KBC::ProjectSecure::abc',
                'client_id': 'c',
                'issuer_url': 'https://i',
            },
        ),
    ],
    ids=['from_basic_auth', 'keeps_stored_secret'],
)
def test_update_existing_code_data_app_config_oidc(existing_authorization: dict, expected_provider: dict) -> None:
    existing = {
        'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'x'}},
        'authorization': existing_authorization,
    }
    new = _update_existing_code_data_app_config(
        existing,
        authentication_type='oidc',
        oidc=OidcAuthConfig(client_id='c', issuer_url='https://i'),
    )
    assert new['authorization']['app_proxy']['auth_providers'] == [expected_provider]
    assert new['authorization']['app_proxy']['auth_rules'] == [
        {'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['oidc-1']}
    ]


def test_update_existing_code_data_app_config_basic_auth_overwrites() -> None:
    existing = {
        'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'x'}},
        'authorization': {'app_proxy': {'auth_providers': [], 'auth_rules': []}},
    }
    new = _update_existing_code_data_app_config(
        existing, auto_suspend_after_seconds=900, authentication_type='basic-auth'
    )
    assert new['authorization']['app_proxy']['auth_rules'] == [
        {'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['simpleAuth']}
    ]


def test_update_existing_code_data_app_config_preserves_legacy_secrets() -> None:
    """Legacy configs written by older MCP versions may carry a `secrets` block. We no longer
    write secrets (platform injects KBC_TOKEN/KBC_URL/BRANCH_ID at runtime), but the deepcopy
    of the existing config must leave any pre-existing keys untouched."""
    existing = {
        'parameters': {
            'autoSuspendAfterSeconds': 900,
            'dataApp': {
                'slug': 'x',
                'secrets': {'WORKSPACE_ID': 'wid-legacy', 'KEEP': 'x'},
            },
        },
    }
    new = _update_existing_code_data_app_config(
        existing,
        auto_suspend_after_seconds=900,
    )
    assert new['parameters']['dataApp']['secrets'] == {'WORKSPACE_ID': 'wid-legacy', 'KEEP': 'x'}


def test_update_existing_code_data_app_config_no_auth_overwrites() -> None:
    existing = {
        'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'x'}},
        'authorization': {
            'app_proxy': {
                'auth_providers': [{'id': 'simpleAuth', 'type': 'password'}],
                'auth_rules': [{'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['simpleAuth']}],
            }
        },
    }
    new = _update_existing_code_data_app_config(existing, auto_suspend_after_seconds=900, authentication_type='no-auth')
    assert new['authorization']['app_proxy']['auth_rules'] == [
        {'type': 'pathPrefix', 'value': '/', 'auth_required': False}
    ]


@pytest.mark.parametrize(
    ('passed_storage', 'expected_storage_key_present', 'expected_storage'),
    [
        # None preserves the existing storage block untouched
        (None, True, {'input': {'tables': [{'source': 'in.c-main.kept', 'destination': 'kept.csv'}]}}),
        # Empty dict is an explicit wipe — the `storage` key is removed entirely (never persisted as
        # `{}`, which the backend collapses to `[]` and breaks the mapping editor, AI-3135).
        ({}, False, None),
        # A block that prunes down to nothing (only empty objects) is treated like a wipe.
        ({'input': {}, 'output': {}}, False, None),
        # Non-empty dict replaces the existing block wholesale.
        (
            {'output': {'tables': [{'destination': 'in.c-main.new', 'unload_strategy': 'direct-grant'}]}},
            True,
            {'output': {'tables': [{'destination': 'in.c-main.new', 'unload_strategy': 'direct-grant'}]}},
        ),
        # Empty mapping containers are pruned from an otherwise-populated block.
        (
            {
                'input': {},
                'output': {'tables': [{'destination': 'in.c-main.new', 'unload_strategy': 'direct-grant'}]},
            },
            True,
            {'output': {'tables': [{'destination': 'in.c-main.new', 'unload_strategy': 'direct-grant'}]}},
        ),
    ],
)
def test_update_existing_code_data_app_config_storage_semantics(
    passed_storage, expected_storage_key_present, expected_storage
) -> None:
    """`storage=None` preserves; an empty/all-empty block wipes (removes the key); a non-empty dict
    replaces wholesale (with empty mapping containers pruned)."""
    existing = {
        'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'x'}},
        'storage': {'input': {'tables': [{'source': 'in.c-main.kept', 'destination': 'kept.csv'}]}},
    }
    new = _update_existing_code_data_app_config(
        existing,
        auto_suspend_after_seconds=900,
        storage=passed_storage,
    )
    assert ('storage' in new) is expected_storage_key_present
    if expected_storage_key_present:
        assert new['storage'] == expected_storage


def _make_external_git_data_app(*, is_managed_git_repo: bool | None = False) -> DataApp:
    """A python-js DataApp with an external-git block, as `_fetch_data_app` would return it."""
    return DataApp(
        name='Repo App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='python-js',
        configuration={
            'parameters': {
                'dataApp': {
                    'slug': 'repo-app',
                    'git': {'repository': 'r', 'username': 'kai', '#password': 'p', 'branch': 'main'},
                }
            }
        },
        state='stopped',
        is_managed_git_repo=is_managed_git_repo,
    )


@pytest.mark.parametrize('bad_branch', ['   ', 'has space', '\t'])
def test_validate_branch_update_rejects_invalid_branch_name(bad_branch: str) -> None:
    """On the update path an external-git app rejects an empty/whitespace-containing branch name."""
    app = _make_external_git_data_app(is_managed_git_repo=False)
    with pytest.raises(ValueError, match='not a valid git branch name'):
        _validate_branch_update(bad_branch, app, 'cfg-1')


def test_validate_branch_update_refuses_an_undetermined_repository_kind() -> None:
    """An undetermined `is_managed_git_repo` (lookup failed, or not a python-js app) refuses the change
    rather than guessing the `target` of the git-repo change."""
    app = _make_external_git_data_app(is_managed_git_repo=None)
    with pytest.raises(ValueError, match='could not determine'):
        _validate_branch_update('feature-x', app, 'cfg-1')


# ===== Tests for deploy_data_app: publishing and waiting for the new deployment =====


def _make_failed_app_run(**overrides) -> AppRunResponse:
    payload = {
        'id': 'run-1',
        'appId': 'app-prod-1',
        'state': 'failed',
        'createdAt': '2026-06-12T10:36:20+00:00',
        'startedAt': None,
        'stoppedAt': '2026-06-12T10:36:21+00:00',
        'startupLogs': None,
        'failureReason': {
            'reason': 'ConfigDecryptionFailed',
            'message': 'failed to decrypt key "#API_KEY"',
        },
        'mode': 'prod',
    }
    payload.update(overrides)
    return AppRunResponse.model_validate(payload)


def _deploy_record(
    state: str, actual: str | None, *, desired: str | None = 'dep-new', config_version: str = '5'
) -> DataAppResponse:
    """The app record as `GET /v2/apps/{id}` reports it during a deploy."""
    return _make_data_app_response(data_app_id='app-1', config_id='cfg-1').model_copy(
        update={
            'type': 'python-js',
            'state': state,
            'url': 'https://app-1.hub.test',
            'production': AppProductionResponse(
                desired_deployment_id=desired,
                actual_deployment_id=actual,
                desired_config_version=config_version if desired else None,
                actual_config_version=config_version if actual == desired else '4',
            ),
        }
    )


_PREVIOUS = _deploy_record('running', 'dep-old', desired='dep-old', config_version='4')
_ROLLING_OUT = _deploy_record('running', 'dep-old')
_LIVE = _deploy_record('running', 'dep-new')
_FAILED_RUN = _make_failed_app_run()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('app_type', 'polls', 'runs', 'wait', 'expected_state', 'expected_summary', 'expected_polls'),
    # `polls`/`runs`: what successive reads return; the last reading repeats.
    [
        # A running app keeps `state=running` through the rollout; only `actualDeploymentId` tells it is done.
        pytest.param(
            'python-js', [_ROLLING_OUT, _ROLLING_OUT, _LIVE], [], True, 'running', None, 3, id='running_after_polls'
        ),
        pytest.param('streamlit', [_LIVE], [], True, 'running', None, 1, id='streamlit_running'),
        pytest.param(
            'python-js',
            [_ROLLING_OUT, _ROLLING_OUT],
            [[], [_FAILED_RUN]],
            True,
            'starting',
            'failed to start.*previous deployment',
            2,
            id='new_deployment_failed',
        ),
        pytest.param(
            'python-js',
            [_deploy_record('disabled', None)],
            [[_FAILED_RUN]],
            True,
            'disabled',
            'failed to start; ',
            1,
            id='first_deployment_failed',
        ),
        # The previous deployment keeps serving `running` until the budget runs out: never reported as live.
        pytest.param('python-js', [_ROLLING_OUT], [], True, 'starting', 'still starting after', None, id='timeout'),
        pytest.param('python-js', [], [], False, 'starting', 'deploy started', 0, id='no_wait'),
    ],
)
async def test_deploy_data_app_waits_for_the_new_deployment(
    mocker,
    mcp_context_client: Context,
    app_type: str,
    polls: list[DataAppResponse],
    runs: list[list[AppRunResponse]],
    wait: bool,
    expected_state: str,
    expected_summary: str | None,
    expected_polls: int | None,
) -> None:
    """Requests a deploy sends: the detail read, the POST of the latest config version, then polls of the app
    record and the new deployment's runs; logs only after a failure."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.storage_client.configuration_detail = mocker.AsyncMock(
        return_value={
            'id': 'cfg-1',
            'name': 'app',
            'configuration': {'parameters': {'id': 'app-1', 'dataApp': {'slug': 'app'}}},
            'version': 5,
        }
    )
    keboola_client.storage_client.configuration_version_latest = mocker.AsyncMock()
    ds = keboola_client.data_science_client
    records = [_PREVIOUS.model_copy(update={'type': app_type}), *polls]
    run_pages = [*runs, []]
    ds.get_data_app = mocker.AsyncMock(side_effect=lambda *_: records.pop(0) if len(records) > 1 else records[0])
    ds.list_app_runs = mocker.AsyncMock(side_effect=lambda *_, **__: run_pages.pop(0) if len(run_pages) > 1 else [])
    ds.deploy_data_app = mocker.AsyncMock(return_value=DeploymentResponse(id='dep-new', config_version='5'))
    ds.tail_app_logs = mocker.AsyncMock(return_value='boom')
    ds.list_runtimes = mocker.AsyncMock()
    mocker.patch('keboola_mcp_server.tools.data_apps._deploy_poll_interval', return_value=0.001)
    mocker.patch('keboola_mcp_server.tools.data_apps._DEPLOY_WAIT_SECONDS', 0.1)

    result = await deploy_data_app(ctx=mcp_context_client, action='deploy', configuration_id='cfg-1', wait=wait)

    # The detail read carries the latest version: no separate version lookup, no second detail read.
    ds.deploy_data_app.assert_awaited_once_with('app-1', '5')
    keboola_client.storage_client.configuration_version_latest.assert_not_called()
    keboola_client.storage_client.configuration_detail.assert_awaited_once()
    ds.list_runtimes.assert_not_called()
    if expected_polls is not None:
        assert ds.get_data_app.await_count == 1 + expected_polls
    for call in ds.list_app_runs.await_args_list:
        assert call.kwargs['deployment_id'] == 'dep-new'
    assert result.state == expected_state
    assert result.deployment_info is not None
    assert result.deployment_info.version == '5'
    assert result.deployment_info.has_unpublished_changes is False
    failed = expected_summary is not None and expected_summary.startswith('failed')
    assert (result.deployment_info.last_run is not None) is failed
    assert result.deployment_info.logs == (['boom'] if failed else [])
    assert ds.tail_app_logs.await_count == (1 if failed else 0)
    if expected_summary is None:
        assert result.change_summary is None
    else:
        assert result.change_summary is not None
        assert re.search(expected_summary, result.change_summary)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('first_read', 'expected_state', 'expected_reads'),
    [
        # /v1 returns no deployment id: the new one is the desired deployment once it changed.
        pytest.param(_ROLLING_OUT, 'running', 2, id='new_desired_deployment'),
        # Nothing new to wait on (an app still on a /v1 workload): return at once.
        pytest.param(_PREVIOUS, 'starting', 1, id='no_new_deployment'),
    ],
)
async def test_deploy_data_app_waits_after_a_mode_deploy(
    mocker, mcp_context_client: Context, first_read: DataAppResponse, expected_state: str, expected_reads: int
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    ds = keboola_client.data_science_client = mocker.AsyncMock()
    app = _make_organization_git_data_app()
    app.desired_deployment_id = 'dep-old'
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=app))
    mocker.patch('keboola_mcp_server.tools.data_apps._deploy_poll_interval', return_value=0.001)
    ds.get_data_app = mocker.AsyncMock(side_effect=[first_read, _LIVE])
    ds.list_app_runs = mocker.AsyncMock(return_value=[])

    result = await deploy_data_app(ctx=mcp_context_client, action='deploy', configuration_id='cfg-org-1')

    ds.deploy_data_app_in_mode.assert_awaited_once_with('app-org-1', '1', 'prod')
    assert ds.get_data_app.await_count == expected_reads
    assert result.state == expected_state


@pytest.mark.parametrize(
    ('config_version', 'published_config_version', 'expected_version', 'expected_unpublished'),
    [
        pytest.param('5', '5', '5', False, id='up_to_date'),
        pytest.param('5', '3', '3', True, id='unpublished_changes'),
        pytest.param('5', None, '5', False, id='published_unknown_falls_back_to_latest'),
    ],
)
def test_with_deployment_info_reports_published_version(
    data_app: DataApp,
    config_version: str,
    published_config_version: str | None,
    expected_version: str,
    expected_unpublished: bool,
) -> None:
    data_app.config_version = config_version
    data_app.published_config_version = published_config_version

    info = data_app.with_deployment_info(logs=[]).deployment_info

    assert info is not None
    assert info.version == expected_version
    assert info.latest_config_version == config_version
    assert info.has_unpublished_changes is expected_unpublished


@pytest.mark.parametrize(
    ('state', 'desired', 'actual', 'expected'),
    [
        pytest.param('running', 'dep-1', 'dep-1', 'running', id='serving'),
        pytest.param('running', 'dep-2', 'dep-1', 'starting', id='rollout_on_a_running_app'),
        pytest.param('notDeployed', 'dep-1', None, 'starting', id='first_deploy'),
        pytest.param('suspended', 'dep-2', 'dep-1', 'starting', id='rollout_wakes_a_suspended_app'),
        pytest.param('disabled', 'dep-2', 'dep-1', 'disabled', id='rollout_on_a_failed_app'),
        pytest.param('notDeployed', None, None, 'notDeployed', id='never_deployed'),
    ],
)
def test_data_app_from_api_responses_reports_a_rollout_as_starting(
    state: str, desired: str | None, actual: str | None, expected: str
) -> None:
    api_response = _make_data_app_response().model_copy(
        update={
            'state': state,
            'production': AppProductionResponse(desired_deployment_id=desired, actual_deployment_id=actual),
        }
    )
    api_configuration = ConfigurationAPIResponse.model_validate(
        {'componentId': DATA_APP_COMPONENT_ID, 'id': 'cfg-123', 'name': 'app', 'version': 5}
        | {'configuration': {'parameters': {'autoSuspendAfterSeconds': 900}}}
    )

    data_app = DataApp.from_api_responses(api_response, api_configuration)

    assert data_app.state == expected
    assert data_app.auto_suspend_after_seconds == 900


@pytest.mark.parametrize(
    ('configuration', 'expected_branch', 'expected_auth_type'),
    [
        pytest.param(
            {'parameters': {'dataApp': {'git': {'branch': 'draft-6cf279'}}}}, 'draft-6cf279', None, id='branch'
        ),
        pytest.param({'parameters': {'dataApp': {'slug': 'app'}}}, None, None, id='no_git_block'),
        pytest.param({'parameters': {'dataApp': {'git': {'branch': ''}}}}, None, None, id='empty_branch'),
        pytest.param({'parameters': {'dataApp': {'git': 'corrupted'}}}, None, None, id='git_not_mapping'),
        pytest.param(
            {'parameters': {'dataApp': {'git': {'branch': 'main', 'authType': 'organization'}}}},
            'main',
            'organization',
            id='organization_auth',
        ),
    ],
)
def test_data_app_from_api_responses_reads_git_branch(
    configuration: dict, expected_branch: str | None, expected_auth_type: str | None
) -> None:
    api_configuration = ConfigurationAPIResponse.model_validate(
        {'componentId': DATA_APP_COMPONENT_ID, 'id': 'cfg-123', 'name': 'app', 'version': 5}
        | {'configuration': configuration}
    )

    data_app = DataApp.from_api_responses(_make_data_app_response(), api_configuration)

    assert data_app.git_branch == expected_branch
    assert data_app.git_auth_type == expected_auth_type


@pytest.mark.parametrize(
    ('script', 'expected_notice'),
    [
        ([_LEGACY_QUERY_DATA_SNIPPET, 'import streamlit'], DEPRECATED_QUERY_ENDPOINT_NOTICE),
        (
            # a legacy block whose END marker is missing is not stripped on update, so its notice asks
            # for a manual fix instead of promising an automatic migration
            [_LEGACY_QUERY_DATA_SNIPPET.replace('# ### END_OF_INJECTED_CODE ####', '')],
            UNTERMINATED_LEGACY_BLOCK_NOTICE,
        ),
        ([_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE], None),
        (['print(1)'], None),
        ([], None),
    ],
    ids=['legacy-snippet', 'legacy-unterminated', 'query-service-snippet', 'plain-script', 'empty-script'],
)
def test_data_app_from_api_responses_sets_deprecation_notice(script: list, expected_notice: str | None) -> None:
    """The deprecation_notice wiring: set exactly when the stored script still has the legacy injected
    query_data calling the deprecated Storage API workspace query endpoint."""
    api_configuration = ConfigurationAPIResponse.model_validate(
        {'componentId': DATA_APP_COMPONENT_ID, 'id': 'cfg-123', 'name': 'app', 'version': 5}
        | {'configuration': {'parameters': {'script': script}}}
    )

    data_app = DataApp.from_api_responses(_make_data_app_response(), api_configuration)

    assert data_app.deprecation_notice == expected_notice


# ===== Tests for modify_python_js_data_app draft create path =====


def _make_python_js_parent_data_app(
    *,
    data_app_id: str = 'app-prod-1',
    configuration_id: str = 'cfg-prod-1',
    repo_url: str | None = 'https://managed.repo/org/prod.git',
    type: str = 'python-js',
    is_draft: bool = False,
) -> DataApp:
    """Build a DataApp the way `_fetch_data_app` would when looking up the parent.

    `is_draft=True` models a caller mistakenly passing a draft as the parent — drafts cannot
    parent another draft.
    """
    data_app_block: dict = {'slug': 'demo'}
    if is_draft:
        data_app_block['isDraft'] = True
        data_app_block['parentConfigurationId'] = 'cfg-grandparent'
    return DataApp(
        name='Prod App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id=configuration_id,
        data_app_id=data_app_id,
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type=type,
        configuration={'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': data_app_block}},
        state='running',
        repo_url=repo_url,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('post_write_fails', [False, True])
async def test_modify_python_js_data_app_create_prod_calls_get_app_git_repo_for_url(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    post_write_fails: bool,
) -> None:
    """Prod creates always go through get_app_git_repo (no short-circuit branch). Once the app exists, a failed
    repo read or metadata write still reports it created, so a retry cannot duplicate it."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')

    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(
        return_value=_make_python_js_data_app_response()
    )
    error = httpx.ConnectError('boom')
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url=None,
            https_url='https://managed.repo/org/prod.git',
            is_managed_git_repo=True,
        ),
        side_effect=error if post_write_fails else None,
    )
    mocker.patch(
        'keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata',
        mocker.AsyncMock(side_effect=error if post_write_fails else None),
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    result = await modify_python_js_data_app(ctx=mcp_context_client, name='Prod', description='', slug='demo')

    assert result.response == 'created'
    if post_write_fails:
        assert result.repo_url is None
        assert 'WAS created' in (result.change_summary or '')
    else:
        assert result.repo_url == 'https://managed.repo/org/prod.git'
    keboola_client.data_science_client.get_app_git_repo.assert_awaited_once()
    create_kwargs = keboola_client.data_science_client.create_data_app.await_args.kwargs
    assert create_kwargs['use_managed_git_repo'] is True
    # No git block on prod create.
    serialized = create_kwargs['configuration'].model_dump(by_alias=True, exclude_none=True)
    assert 'git' not in serialized['parameters']['dataApp']


# ===== Tests for create_python_js_data_app_git_credential =====


@pytest.mark.parametrize('permissions', ['readWrite', 'readOnly'])
@pytest.mark.asyncio
async def test_create_python_js_data_app_git_credential_happy_path(
    mocker,
    mcp_context_client: Context,
    permissions: str,
) -> None:
    """Resolves configuration_id → data_app_id, mints an http_token credential, and embeds the
    one-time secret into a ready-to-use HTTPS clone URL."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    pyjs_app = DataApp(
        name='my-app',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-pyjs-1',
        data_app_id='app-pyjs-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='python-js',
        configuration={'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'my-app'}}},
        state='running',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=pyjs_app))
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@managed.repo:org/app.git',
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    keboola_client.data_science_client.create_app_git_credential = mocker.AsyncMock(
        return_value=CreatedGitCredentialResponse(
            id='cred-99',
            type='http_token',
            name='',
            permissions=permissions,
            secret='token-xyz',
        )
    )

    result = await create_python_js_data_app_git_credential(
        ctx=mcp_context_client,
        configuration_id='cfg-pyjs-1',
        permissions=permissions,
    )

    assert isinstance(result, CreatedGitCredentialOutput)
    assert result.response == 'created'
    assert result.configuration_id == 'cfg-pyjs-1'
    assert result.data_app_id == 'app-pyjs-1'
    assert result.credential_id == 'cred-99'
    assert result.secret == 'token-xyz'
    assert result.git_clone_url == 'https://kai:token-xyz@managed.repo/org/app.git'
    assert result.permissions == permissions

    keboola_client.data_science_client.create_app_git_credential.assert_awaited_once_with(
        data_app_id='app-pyjs-1', permissions=permissions
    )


@pytest.mark.asyncio
async def test_create_python_js_data_app_git_credential_url_encodes_secret(
    mocker,
    mcp_context_client: Context,
) -> None:
    """Secrets containing URL-reserved characters must be percent-encoded in `git_clone_url`."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    pyjs_app = DataApp(
        name='my-app',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-pyjs-1',
        data_app_id='app-pyjs-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='python-js',
        configuration={'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'my-app'}}},
        state='running',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=pyjs_app))
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url=None,
            https_url='https://managed.repo/org/app.git',
            is_managed_git_repo=True,
        )
    )
    keboola_client.data_science_client.create_app_git_credential = mocker.AsyncMock(
        return_value=CreatedGitCredentialResponse(
            id='cred-99',
            type='http_token',
            name='',
            permissions='readWrite',
            secret='ab/cd:ef@gh',
        )
    )

    result = await create_python_js_data_app_git_credential(
        ctx=mcp_context_client,
        configuration_id='cfg-pyjs-1',
    )

    # Reserved characters in the secret (/, :, @) must be percent-encoded so the URL parses
    # back to the original token when git authenticates.
    assert result.git_clone_url == 'https://kai:ab%2Fcd%3Aef%40gh@managed.repo/org/app.git'


@pytest.mark.asyncio
async def test_create_python_js_data_app_git_credential_rejects_streamlit_app(
    mocker,
    mcp_context_client: Context,
) -> None:
    """Streamlit apps have no managed git repo — must raise a clear ValueError."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    streamlit_app = DataApp(
        name='streamlit-app',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-streamlit-1',
        data_app_id='app-streamlit-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='streamlit',
        configuration={'parameters': {'dataApp': {'slug': 'streamlit-app'}}},
        state='running',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=streamlit_app))

    with pytest.raises(ValueError, match='only supports python-js data apps'):
        await create_python_js_data_app_git_credential(
            ctx=mcp_context_client,
            configuration_id='cfg-streamlit-1',
        )

    keboola_client.data_science_client.create_app_git_credential.assert_not_called()


@pytest.mark.asyncio
async def test_create_python_js_data_app_git_credential_rejects_draft(
    mocker,
    mcp_context_client: Context,
) -> None:
    """Drafts have no managed repo of their own — the tool must reject them early (before touching
    get_app_git_repo) and point at the parent prod app, rather than falling through to the
    misleading https_url=None 'platform bug' error."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    draft = _make_python_js_draft_data_app(
        configuration_id='cfg-draft-1', data_app_id='app-draft-1', parent_configuration_id='cfg-prod-1'
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=draft))

    with pytest.raises(ValueError, match=r'is a python-js \*\*draft\*\*') as excinfo:
        await create_python_js_data_app_git_credential(
            ctx=mcp_context_client,
            configuration_id='cfg-draft-1',
        )

    # The error must steer the caller to the parent prod app, and no repo/credential calls happen.
    assert 'parentConfigurationId="cfg-prod-1"' in str(excinfo.value)
    keboola_client.data_science_client.get_app_git_repo.assert_not_called()
    keboola_client.data_science_client.create_app_git_credential.assert_not_called()


@pytest.mark.asyncio
async def test_create_python_js_data_app_git_credential_invalid_configuration_id(
    mocker,
    mcp_context_client: Context,
) -> None:
    """Regression smoke test: _fetch_data_app's component_id validation still surfaces through the new tool."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    # Simulate a configuration_id that resolves to a non-data-app component_id, mirroring how
    # _fetch_data_app raises today.
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(
            side_effect=ValueError(
                f'Data app tools only support {DATA_APP_COMPONENT_ID} component, but the data app '
                f'"app-x" has component_id "keboola.sandboxes".'
            )
        ),
    )

    with pytest.raises(ValueError, match=f'Data app tools only support {DATA_APP_COMPONENT_ID} component'):
        await create_python_js_data_app_git_credential(
            ctx=mcp_context_client,
            configuration_id='cfg-bogus',
        )

    keboola_client.data_science_client.create_app_git_credential.assert_not_called()


# ===== Tests for get_data_apps drafts list (detail path, python-js prod) =====


from keboola_mcp_server.tools.data_apps import (  # noqa: E402
    DeletedDraftOutput,
    delete_python_js_data_app_draft,
)


def _make_python_js_prod_data_app(
    *,
    configuration_id: str = 'cfg-prod-1',
    data_app_id: str = 'app-prod-1',
    repo_url: str | None = 'https://managed.repo/org/prod.git',
    state: str = 'running',
) -> DataApp:
    """A python-js **prod** app — no `isDraft` flag, no `parentConfigurationId`."""
    return DataApp(
        name='Prod App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id=configuration_id,
        data_app_id=data_app_id,
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='python-js',
        configuration={'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'prod'}}},
        state=state,
        repo_url=repo_url,
    )


def _make_python_js_draft_data_app(
    *,
    configuration_id: str,
    data_app_id: str,
    parent_configuration_id: str,
    branch: str = 'init',
    state: str = 'created',
) -> DataApp:
    """A python-js **draft** app — `isDraft=true` and `parentConfigurationId` set."""
    return DataApp(
        name=f'Draft {configuration_id}',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id=configuration_id,
        data_app_id=data_app_id,
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='python-js',
        configuration={
            'parameters': {
                'autoSuspendAfterSeconds': 900,
                'dataApp': {
                    'slug': f'draft-{configuration_id}',
                    'isDraft': True,
                    'parentConfigurationId': parent_configuration_id,
                    'git': {'repository': 'https://managed.repo/org/prod.git', 'branch': branch},
                },
            },
        },
        state=state,
        repo_url=None,
        git_branch=branch,
    )


def _build_storage_config_entry(*, cfg_id: str, parent_configuration_id: str | None, is_draft: bool = True) -> dict:
    """Mirror the shape returned by `storage_client.configuration_list` for python-js apps.

    `is_draft=False` with a `parent_configuration_id` set models a misconfigured non-draft that
    points at a prod but lacks the `isDraft` flag — it must NOT be surfaced as a draft.
    """
    data_app_block: dict = {'slug': f'app-{cfg_id}'}
    if parent_configuration_id is not None:
        data_app_block['parentConfigurationId'] = parent_configuration_id
        data_app_block['git'] = {'repository': 'https://managed.repo/org/prod.git', 'branch': f'branch-{cfg_id}'}
        if is_draft:
            data_app_block['isDraft'] = True
    return {
        'id': cfg_id,
        'name': f'app-{cfg_id}',
        'configuration': {
            'parameters': {'id': f'app-{cfg_id}', 'autoSuspendAfterSeconds': 900, 'dataApp': data_app_block},
        },
        'version': 1,
    }


def _legacy_draft_app(cfg_id: str) -> DataAppResponse:
    """The `/v2/apps` listing entry of the legacy draft `_build_storage_config_entry(cfg_id=...)` stores."""
    return _make_data_app_response(data_app_id=f'app-{cfg_id}', config_id=cfg_id).model_copy(
        update={'type': 'python-js', 'url': f'https://{cfg_id}.hub.test'}
    )


@pytest.mark.parametrize(
    ('configuration', 'expected'),
    [
        ({'parameters': {'dataApp': {'isDraft': True}}}, True),
        ({'parameters': {'dataApp': {'isDraft': False}}}, False),
        ({'parameters': {'dataApp': {'slug': 'prod'}}}, False),
        ({'parameters': {}}, False),
        ({}, False),
        # Malformed/corrupted shapes must be treated as "not a draft", never raise AttributeError.
        ({'parameters': {'dataApp': 'corrupted'}}, False),
        ({'parameters': 'corrupted'}, False),
        ({'parameters': None}, False),
    ],
    ids=[
        'is_draft',
        'not_draft',
        'no_flag',
        'no_data_app',
        'empty',
        'data_app_not_mapping',
        'parameters_not_mapping',
        'parameters_none',
    ],
)
def test_is_draft_config(configuration: dict, expected: bool) -> None:
    """`_is_draft_config` is true only for `isDraft=true` and is shape-safe against malformed configs."""
    assert _is_draft_config(configuration) is expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'n_drafts',
    [0, 1, 3],
    ids=['no_drafts', 'one_draft', 'three_drafts'],
)
async def test_get_data_apps_detail_for_prod_lists_drafts(
    mocker,
    mcp_context_client: Context,
    n_drafts: int,
) -> None:
    """The detail of a python-js prod lists its drafts from the drafts API and its legacy draft configurations.
    Includes the 0-draft case to guard the empty path."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod_cfg_id = 'cfg-prod-1'
    prod = _make_python_js_prod_data_app(configuration_id=prod_cfg_id)
    draft_cfg_ids = [f'cfg-draft-{i}' for i in range(n_drafts)]
    # Throw in a config that's parented to a DIFFERENT prod to verify we filter properly.
    foreign_cfg = _build_storage_config_entry(cfg_id='cfg-other-draft', parent_configuration_id='cfg-prod-other')
    configs = [
        _build_storage_config_entry(cfg_id=cfg_id, parent_configuration_id=prod_cfg_id) for cfg_id in draft_cfg_ids
    ]
    configs.append(foreign_cfg)
    # A config that points at THIS prod but lacks `isDraft` is a misconfiguration, not a draft —
    # it must be excluded.
    configs.append(
        _build_storage_config_entry(cfg_id='cfg-non-draft-child', parent_configuration_id=prod_cfg_id, is_draft=False)
    )
    # Also include the prod's own config (no parentConfigurationId) — must not be matched.
    configs.append(_build_storage_config_entry(cfg_id=prod_cfg_id, parent_configuration_id=None))

    keboola_client.storage_client.configuration_list = mocker.AsyncMock(return_value=configs)
    fetch = mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_logs', mocker.AsyncMock(return_value=[]))
    # One listing of the project's apps covers every legacy draft: no detail read per draft.
    keboola_client.data_science_client.list_all_data_apps = mocker.AsyncMock(
        return_value=[_legacy_draft_app(cfg_id) for cfg_id in [*draft_cfg_ids, 'cfg-other-draft']]
    )
    v2_drafts = [
        {'id': f'd-{i}', 'url': None, 'gitBranch': f'v2-{i}', 'runState': 'running', 'createdAt': 't'}
        for i in range(n_drafts)
    ]
    keboola_client.data_science_client.list_drafts = mocker.AsyncMock(
        return_value=[DraftResponse.model_validate(d) for d in v2_drafts]
    )

    result = await get_data_apps(ctx=mcp_context_client, configuration_ids=[prod_cfg_id])
    assert len(result.data_apps) == 1
    detail = result.data_apps[0]
    assert isinstance(detail, DataApp)
    keboola_client.data_science_client.list_drafts.assert_awaited_once_with(prod.data_app_id)
    assert detail.drafts_unavailable is False
    assert {d.draft_id: d.git_branch for d in detail.drafts} == {f'd-{i}': f'v2-{i}' for i in range(n_drafts)}
    assert {d.configuration_id: d.git_branch for d in detail.legacy_drafts} == {
        cfg_id: f'branch-{cfg_id}' for cfg_id in draft_cfg_ids
    }
    assert {d.configuration_id: d.state for d in detail.legacy_drafts} == dict.fromkeys(draft_cfg_ids, 'running')
    assert {d.deployment_url for d in detail.legacy_drafts} == {f'https://{c}.hub.test' for c in draft_cfg_ids}
    assert detail.legacy_drafts_unavailable == 0
    fetch.assert_awaited_once()
    assert keboola_client.data_science_client.list_all_data_apps.await_count == (1 if n_drafts else 0)


@pytest.mark.asyncio
async def test_get_data_apps_detail_for_prod_reports_unlisted_drafts(mocker, mcp_context_client: Context) -> None:
    """A failing drafts listing (e.g. a stack without the drafts API) is flagged, and the flag survives the
    compact serializer that drops null values."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod = _make_python_js_prod_data_app(configuration_id='cfg-prod-1')
    keboola_client.storage_client.configuration_list = mocker.AsyncMock(return_value=[])
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_logs', mocker.AsyncMock(return_value=[]))
    keboola_client.data_science_client.list_drafts = mocker.AsyncMock(
        side_effect=httpx.HTTPStatusError(
            'not found', request=httpx.Request('GET', 'https://x'), response=httpx.Response(404)
        )
    )

    result = await get_data_apps(ctx=mcp_context_client, configuration_ids=['cfg-prod-1'])
    detail = result.data_apps[0]
    assert isinstance(detail, DataApp)
    assert detail.drafts == []
    assert detail.drafts_unavailable is True
    assert 'drafts_unavailable: true' in toon_serializer_compact(detail)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('listed', 'expected_drafts', 'expected_unavailable'),
    [
        # One draft's app is missing from the listing: the other is still returned, the omission counted.
        pytest.param([_legacy_draft_app('cfg-draft-ok')], ['cfg-draft-ok'], 1, id='one_missing'),
        pytest.param(httpx.ConnectError('timeout'), [], 2, id='listing_failed'),
    ],
)
async def test_get_data_apps_detail_for_prod_counts_unavailable_drafts(
    mocker,
    mcp_context_client: Context,
    listed: list[DataAppResponse] | Exception,
    expected_drafts: list[str],
    expected_unavailable: int,
) -> None:
    """An unreadable legacy draft must NOT silently shrink the list: `legacy_drafts_unavailable` counts
    the omission so the caller can tell "temporarily unreachable" from "deleted"."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod_cfg_id = 'cfg-prod-1'
    prod = _make_python_js_prod_data_app(configuration_id=prod_cfg_id)
    configs = [
        _build_storage_config_entry(cfg_id='cfg-draft-ok', parent_configuration_id=prod_cfg_id),
        _build_storage_config_entry(cfg_id='cfg-draft-fail', parent_configuration_id=prod_cfg_id),
        _build_storage_config_entry(cfg_id=prod_cfg_id, parent_configuration_id=None),
    ]
    keboola_client.storage_client.configuration_list = mocker.AsyncMock(return_value=configs)
    keboola_client.data_science_client.list_all_data_apps = mocker.AsyncMock(side_effect=[listed])
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_logs', mocker.AsyncMock(return_value=[]))
    keboola_client.data_science_client.list_drafts = mocker.AsyncMock(return_value=[])

    result = await get_data_apps(ctx=mcp_context_client, configuration_ids=[prod_cfg_id])
    detail = result.data_apps[0]
    assert isinstance(detail, DataApp)
    assert [d.configuration_id for d in detail.legacy_drafts] == expected_drafts
    assert detail.legacy_drafts_unavailable == expected_unavailable


@pytest.mark.asyncio
async def test_get_data_apps_detail_for_draft_returns_empty_drafts(
    mocker,
    mcp_context_client: Context,
) -> None:
    """Fetching detail for a draft must not recurse — its `drafts` array stays empty and the
    cheap `configuration_list` lookup is skipped entirely."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    draft = _make_python_js_draft_data_app(
        configuration_id='cfg-draft-1', data_app_id='app-draft-1', parent_configuration_id='cfg-prod-1'
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=draft))
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_logs', mocker.AsyncMock(return_value=[]))
    keboola_client.storage_client.configuration_list = mocker.AsyncMock(
        side_effect=AssertionError('Drafts must not trigger a drafts lookup')
    )

    result = await get_data_apps(ctx=mcp_context_client, configuration_ids=['cfg-draft-1'])
    detail = result.data_apps[0]
    assert isinstance(detail, DataApp)
    assert detail.legacy_drafts == []
    assert detail.drafts == []
    keboola_client.storage_client.configuration_list.assert_not_called()
    keboola_client.data_science_client.list_drafts.assert_not_called()


@pytest.mark.asyncio
async def test_get_data_apps_detail_for_streamlit_returns_empty_drafts(
    mocker,
    mcp_context_client: Context,
    data_app: DataApp,
) -> None:
    """Streamlit apps have no draft concept — the detail path must not call `configuration_list`."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    data_app.type = 'streamlit'
    data_app.configuration = {'parameters': {'dataApp': {'slug': 'sl'}}}
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=data_app))
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_logs', mocker.AsyncMock(return_value=[]))
    keboola_client.storage_client.configuration_list = mocker.AsyncMock(
        side_effect=AssertionError('Streamlit apps must not trigger a drafts lookup')
    )

    result = await get_data_apps(ctx=mcp_context_client, configuration_ids=['cfg-streamlit-1'])
    detail = result.data_apps[0]
    assert isinstance(detail, DataApp)
    assert detail.legacy_drafts == []
    assert detail.drafts == []
    keboola_client.storage_client.configuration_list.assert_not_called()
    keboola_client.data_science_client.list_drafts.assert_not_called()


# ===== Tests for delete_python_js_data_app_draft =====


@pytest.mark.asyncio
@pytest.mark.parametrize('dsapi_deadlocks', [0, 1], ids=['no_deadlock', 'deadlock_then_success'])
async def test_delete_python_js_data_app_draft_success(
    mocker,
    mcp_context_client: Context,
    dsapi_deadlocks: int,
) -> None:
    """Happy path: deletes the data app via DSAPI only and returns the parent configuration_id so
    the agent can pivot back. The Storage config must NOT be deleted by the tool — DSAPI already
    moves it to the trash, and a second delete would purge it from the trash permanently.
    A DSAPI 500 on the delete (typically a deadlock, code 1213) is retried and still ends as `deleted`."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    draft = _make_python_js_draft_data_app(
        configuration_id='cfg-draft-1', data_app_id='app-draft-1', parent_configuration_id='cfg-prod-1'
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=draft))
    deadlock = httpx.HTTPStatusError(
        'deadlock',
        request=httpx.Request('DELETE', 'https://api.example.com/v2/apps/app-draft-1'),
        response=httpx.Response(500, json={'error': 'Deadlock found', 'code': 1213}),
    )
    keboola_client.data_science_client = DataScienceClient.create('https://api.example.com', token=None)
    keboola_client.data_science_client.delete = mocker.AsyncMock(side_effect=[deadlock] * dsapi_deadlocks + [None])
    mocker.patch('keboola_mcp_server.clients.data_science.asyncio.sleep', new=mocker.AsyncMock())
    keboola_client.storage_client.configuration_delete = mocker.AsyncMock()

    result = await delete_python_js_data_app_draft(ctx=mcp_context_client, configuration_id='cfg-draft-1')

    assert isinstance(result, DeletedDraftOutput)
    assert result.response == 'deleted'
    assert result.configuration_id == 'cfg-draft-1'
    assert result.data_app_id == 'app-draft-1'
    assert result.parent_configuration_id == 'cfg-prod-1'
    assert keboola_client.data_science_client.delete.await_count == dsapi_deadlocks + 1
    keboola_client.data_science_client.delete.assert_awaited_with(endpoint='v2/apps/app-draft-1')
    keboola_client.storage_client.configuration_delete.assert_not_called()
    # The config link pivots to the parent prod and is labelled as such — not with the draft's name,
    # which would mislabel a link pointing at a different configuration.
    config_link = next(link for link in result.links if 'Data App Configuration' in link.title)
    assert 'data-apps/cfg-prod-1' in config_link.url
    assert 'parent prod app' in config_link.title
    assert draft.name not in config_link.title


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('configuration', 'error_match'),
    [
        (
            {'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'prod'}}},
            'is a python-js .*prod.* app, not a draft',
        ),
        (
            {'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'prod', 'isDraft': False}}},
            'is a python-js .*prod.* app, not a draft',
        ),
    ],
    ids=['no_isDraft_key', 'isDraft_false'],
)
async def test_delete_python_js_data_app_draft_refuses_prod(
    mocker,
    mcp_context_client: Context,
    configuration: dict,
    error_match: str,
) -> None:
    """Refusing to delete prod apps is the single safety check — both shapes (missing flag or
    explicit `false`) must be rejected, and neither delete endpoint must be called."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod = DataApp(
        name='Prod',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-prod-1',
        data_app_id='app-prod-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='python-js',
        configuration=configuration,
        state='running',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    keboola_client.data_science_client.delete_data_app = mocker.AsyncMock()
    keboola_client.storage_client.configuration_delete = mocker.AsyncMock()

    with pytest.raises(ValueError, match=error_match):
        await delete_python_js_data_app_draft(ctx=mcp_context_client, configuration_id='cfg-prod-1')

    keboola_client.data_science_client.delete_data_app.assert_not_called()
    keboola_client.storage_client.configuration_delete.assert_not_called()


@pytest.mark.asyncio
async def test_delete_python_js_data_app_draft_refuses_streamlit(
    mocker,
    mcp_context_client: Context,
) -> None:
    """Streamlit apps have no draft concept — the tool must refuse and never call delete."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    streamlit_app = DataApp(
        name='SL',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-sl-1',
        data_app_id='app-sl-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='streamlit',
        configuration={'parameters': {'dataApp': {'slug': 'sl'}}},
        state='running',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=streamlit_app))
    keboola_client.data_science_client.delete_data_app = mocker.AsyncMock()
    keboola_client.storage_client.configuration_delete = mocker.AsyncMock()

    with pytest.raises(ValueError, match='only supports python-js data apps'):
        await delete_python_js_data_app_draft(ctx=mcp_context_client, configuration_id='cfg-sl-1')

    keboola_client.data_science_client.delete_data_app.assert_not_called()
    keboola_client.storage_client.configuration_delete.assert_not_called()


def test_app_run_info_flattens_failure_reason() -> None:
    info = AppRunInfo.from_api_response(_make_failed_app_run())
    assert info.state == 'failed'
    assert info.created_at == '2026-06-12T10:36:20+00:00'
    assert info.stopped_at == '2026-06-12T10:36:21+00:00'
    assert info.failure_reason == 'ConfigDecryptionFailed'
    assert info.failure_message == 'failed to decrypt key "#API_KEY"'
    assert info.startup_logs == []


def test_app_run_info_handles_successful_run_without_failure_reason() -> None:
    info = AppRunInfo.from_api_response(
        _make_failed_app_run(state='finished', failureReason=None, startupLogs='booting\nready')
    )
    assert info.failure_reason is None
    assert info.failure_message is None
    assert info.startup_logs == ['booting', 'ready']


def test_app_run_info_truncates_long_logs_and_message() -> None:
    long_logs = '\n'.join(f'line-{i}' for i in range(100))
    long_message = 'x' * (_APP_RUN_MESSAGE_LIMIT + 1000)
    info = AppRunInfo.from_api_response(
        _make_failed_app_run(
            startupLogs=long_logs,
            failureReason={'reason': 'StartupProbeFailed', 'message': long_message},
        )
    )
    # The error tail is what matters: keep the LAST lines/chars, marking message truncation with an ellipsis.
    assert info.startup_logs == [f'line-{i}' for i in range(100 - _APP_RUN_LOG_LINES, 100)]
    assert len(info.failure_message) == _APP_RUN_MESSAGE_LIMIT
    assert info.failure_message.startswith('…')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('app_kind', 'desired_deployment_id', 'expected_filter'),
    [('prod', 'dep-2', 'dep-2'), ('draft', 'dep-9', None)],
    ids=['prod_latest_deployment', 'legacy_draft_any_run'],
)
async def test_fetch_latest_run_reads_the_latest_deployment(
    mocker,
    mcp_context_client: Context,
    app_kind: str,
    desired_deployment_id: str | None,
    expected_filter: str | None,
) -> None:
    """A prod app's runs list its drafts' runs too: its last run is the latest deployment's, not the newest."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client.list_app_runs = mocker.AsyncMock(return_value=[_make_failed_app_run()])
    data_app = _preview_app(app_kind).model_copy(update={'desired_deployment_id': desired_deployment_id})

    info = await _fetch_latest_run(keboola_client, data_app)

    keboola_client.data_science_client.list_app_runs.assert_awaited_once_with(
        data_app.data_app_id, limit=1, deployment_id=expected_filter
    )
    assert info is not None
    assert info.failure_reason == 'ConfigDecryptionFailed'


@pytest.mark.asyncio
async def test_fetch_latest_run_of_a_never_deployed_prod_app_is_none(mocker, mcp_context_client: Context) -> None:
    """With no deployment of its own, a prod app's newest run is a draft's: it reports none."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client.list_app_runs = mocker.AsyncMock(return_value=[_make_failed_app_run()])
    data_app = _preview_app('prod').model_copy(update={'desired_deployment_id': None})

    assert await _fetch_latest_run(keboola_client, data_app) is None
    keboola_client.data_science_client.list_app_runs.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('list_app_runs_behavior', ['empty', 'raises'])
async def test_fetch_latest_run_degrades_to_none(
    mocker, mcp_context_client: Context, list_app_runs_behavior: str
) -> None:
    """Diagnostics must not break the detail fetch: no runs (brand-new app) and a failing runs
    endpoint (older DSAPI) both surface as `None` rather than an error."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    if list_app_runs_behavior == 'empty':
        mock = mocker.AsyncMock(return_value=[])
    else:
        mock = mocker.AsyncMock(side_effect=RuntimeError('404 Not Found'))
    keboola_client.data_science_client.list_app_runs = mock
    data_app = _preview_app('prod').model_copy(update={'desired_deployment_id': 'dep-1'})

    assert await _fetch_latest_run(keboola_client, data_app) is None
    mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_get_data_apps_detail_includes_last_run_failure(mocker, mcp_context_client: Context) -> None:
    """The detail path must surface the latest AppRun's failure so agents can diagnose apps whose
    setup-phase failures (e.g. invalid secrets) produce no container logs at all."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod_cfg_id = 'cfg-prod-1'
    prod = _make_python_js_prod_data_app(configuration_id=prod_cfg_id, state='stopped').model_copy(
        update={'desired_deployment_id': 'dep-1'}
    )
    keboola_client.storage_client.configuration_list = mocker.AsyncMock(return_value=[])
    keboola_client.data_science_client.list_app_runs = mocker.AsyncMock(return_value=[_make_failed_app_run()])
    keboola_client.data_science_client.list_runtimes = mocker.AsyncMock(return_value=_RUNTIMES)
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_logs', mocker.AsyncMock(return_value=[]))

    result = await get_data_apps(ctx=mcp_context_client, configuration_ids=[prod_cfg_id])

    assert len(result.data_apps) == 1
    detail = result.data_apps[0]
    assert isinstance(detail, DataApp)
    assert detail.deployment_info is not None
    last_run = detail.deployment_info.last_run
    assert last_run is not None
    assert last_run.state == 'failed'
    assert last_run.failure_reason == 'ConfigDecryptionFailed'
    assert last_run.failure_message == 'failed to decrypt key "#API_KEY"'
    # The image catalog and the image the app runs come with the detail.
    assert result.available_images == _PYTHON_JS_IMAGES
    assert detail.deployment_info.image == _PYTHON_JS_IMAGES[0]


# ===== Tests for get_data_app_preview_link =====


from pydantic import ValidationError  # noqa: E402

from keboola_mcp_server.clients.base import RawKeboolaClient  # noqa: E402
from keboola_mcp_server.clients.data_science import AppPreviewLinkResponse, DataScienceClient  # noqa: E402
from keboola_mcp_server.tools.data_apps import (  # noqa: E402
    DataAppPreviewLinkOutput,
    get_data_app_preview_link,
)

_PREVIEW_TOKEN = 'SENTINEL-PREVIEW-TOKEN-4f2a'
_PREVIEW_URL = f'https://draft-cfg-draft-1-123.hub.test.keboola.com/_proxy/preview#t={_PREVIEW_TOKEN}'


def _make_streamlit_data_app() -> DataApp:
    return DataApp(
        name='SL',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-sl-1',
        data_app_id='app-sl-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='streamlit',
        configuration={'parameters': {'dataApp': {'slug': 'sl'}}},
        state='running',
    )


def _preview_app(kind: str) -> DataApp:
    if kind == 'prod':
        return _make_python_js_prod_data_app()
    if kind == 'organization':
        return _make_organization_git_data_app()
    if kind == 'streamlit':
        return _make_streamlit_data_app()
    return _make_python_js_draft_data_app(
        configuration_id='cfg-draft-1', data_app_id='app-draft-1', parent_configuration_id='cfg-prod-1'
    )


def _sandboxes_error(status: int, message: str) -> dict:
    return {'error': message, 'code': status, 'exceptionId': 'exc-1', 'status': 'error', 'context': {}}


def _http_error(status: int, body: dict | str) -> httpx.HTTPStatusError:
    """Builds the exception exactly as the real client raises it (via `_raise_for_status`)."""
    request = httpx.Request('POST', 'https://data-science.test.keboola.com/apps/app-1/preview-link')
    if isinstance(body, dict):
        response = httpx.Response(status, json=body, request=request)
    else:
        response = httpx.Response(status, text=body, request=request)
    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        RawKeboolaClient._raise_for_status(response)
    return exc_info.value


@pytest.mark.asyncio
async def test_get_data_app_preview_link_malformed_response_does_not_leak_link(
    mocker,
    mcp_context_client: Context,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=_preview_app('draft'))
    )
    keboola_client.data_science_client = DataScienceClient.create('https://api.example.com', token=None)
    keboola_client.data_science_client.post = mocker.AsyncMock(return_value={'url': _PREVIEW_URL})

    with pytest.raises(Exception) as exc_info:
        await get_data_app_preview_link(ctx=mcp_context_client, configuration_id='cfg-draft-1')

    assert _PREVIEW_TOKEN not in str(exc_info.value)
    chain: list[BaseException] = []
    pending: list[BaseException | None] = [exc_info.value]
    while pending:
        current = pending.pop()
        if current is None or any(current is seen for seen in chain):
            continue
        chain.append(current)
        pending.extend([current.__cause__, current.__context__])
    for link in chain:
        assert _PREVIEW_TOKEN not in str(link)
        assert _PREVIEW_TOKEN not in repr(link)
        if isinstance(link, ValidationError):
            assert _PREVIEW_TOKEN not in repr(link.errors())
    assert _PREVIEW_TOKEN not in caplog.text
    assert _PREVIEW_TOKEN not in str(keboola_client.storage_client.trigger_event.call_args_list)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('app_kind', 'data_app_id'),
    [('draft', 'app-draft-1'), ('streamlit', 'app-sl-1')],
)
async def test_get_data_app_preview_link_returns_link_without_leaking_it(
    mocker,
    mcp_context_client: Context,
    caplog: pytest.LogCaptureFixture,
    app_kind: str,
    data_app_id: str,
) -> None:
    caplog.set_level(logging.DEBUG)
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    data_app = _preview_app(app_kind)
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=data_app))
    keboola_client.data_science_client.create_app_preview_link = mocker.AsyncMock(
        return_value=AppPreviewLinkResponse(url=_PREVIEW_URL, link_expires_at='2026-09-27T10:01:00+00:00')
    )

    result = await get_data_app_preview_link(ctx=mcp_context_client, configuration_id=data_app.configuration_id)

    assert isinstance(result, DataAppPreviewLinkOutput)
    assert result.url == _PREVIEW_URL
    assert result.link_expires_at == '2026-09-27T10:01:00+00:00'
    keboola_client.data_science_client.create_app_preview_link.assert_awaited_once_with(data_app_id)
    assert _PREVIEW_TOKEN not in repr(result)
    assert _PREVIEW_TOKEN not in str(result)
    assert _PREVIEW_TOKEN not in caplog.text
    keboola_client.storage_client.trigger_event.assert_awaited_once()
    assert _PREVIEW_TOKEN not in str(keboola_client.storage_client.trigger_event.call_args_list)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('app_kind', 'status', 'body', 'expected_match', 'not_expected'),
    [
        (
            'draft',
            400,
            _sandboxes_error(400, 'App "app-draft-1" is not in dev mode.'),
            r'legacy draft.*create_python_js_data_app_draft\(configuration_id="cfg-prod-1", git_branch="[^"]+"\)',
            'mode="dev"',
        ),
        (
            'prod',
            400,
            _sandboxes_error(400, 'App "app-prod-1" is not in dev mode.'),
            r'is a production app.*Do not switch it to dev mode.*create_python_js_data_app_draft',
            'Deploy it in dev mode first',
        ),
        (
            'organization',
            400,
            _sandboxes_error(400, 'App "app-org-1" is not in dev mode.'),
            r'"cfg-org-1" is a production app.*create_python_js_data_app_draft',
            'not supported',
        ),
        (
            'streamlit',
            400,
            _sandboxes_error(400, 'App "app-sl-1" is not in dev mode.'),
            r'"cfg-sl-1" \(streamlit\) is not in dev mode.*Tell the user; do not change its deploy mode',
            'mode="dev"',
        ),
        (
            'draft',
            400,
            _sandboxes_error(400, 'App "app-draft-1" has no URL yet.'),
            r'legacy draft.*create_python_js_data_app_draft\(configuration_id="cfg-prod-1", git_branch="[^"]+"\)',
            'mode="dev"',
        ),
        (
            'draft',
            403,
            _sandboxes_error(403, "You don't have access to the resource."),
            r'The token cannot manage data app "cfg-draft-1", so it cannot get a preview link',
            'project_id',
        ),
        (
            'draft',
            400,
            _sandboxes_error(400, "Token is not authorized to manage app 'app-draft-1', app is from different project"),
            r'The token cannot manage data app "cfg-draft-1", so it cannot get a preview link',
            'project_id',
        ),
        (
            'draft',
            404,
            _sandboxes_error(404, 'App "app-draft-1" not found.'),
            r'"cfg-draft-1" \(data app ID "app-draft-1"\) was not found by the data-science service',
            None,
        ),
        (
            'draft',
            404,
            _sandboxes_error(404, 'No route found for "POST http://localhost/apps/app-draft-1/preview-link"'),
            r'not available on this Keboola stack yet',
            'was not found by the data-science service',
        ),
        (
            'draft',
            503,
            _sandboxes_error(503, 'App preview links are not configured.'),
            r"not configured on this Keboola stack.*Do not try the app's password login",
            None,
        ),
    ],
    ids=[
        'draft_not_dev',
        'prod_not_dev',
        'organization_not_dev',
        'streamlit_not_dev',
        'no_url',
        'forbidden',
        'forbidden_400',
        'not_found',
        'no_route',
        'not_configured',
    ],
)
async def test_get_data_app_preview_link_maps_errors(
    mocker,
    mcp_context_client: Context,
    app_kind: str,
    status: int,
    body: dict,
    expected_match: str,
    not_expected: str | None,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    data_app = _preview_app(app_kind)
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=data_app))
    keboola_client.data_science_client.create_app_preview_link = mocker.AsyncMock(side_effect=_http_error(status, body))

    with pytest.raises(ValueError, match=expected_match) as exc_info:
        await get_data_app_preview_link(ctx=mcp_context_client, configuration_id=data_app.configuration_id)

    assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)
    if not_expected:
        assert not_expected not in str(exc_info.value)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('status', 'body'),
    [
        (400, _sandboxes_error(400, 'Some other validation error.')),
        (503, '<html><body>503 Service Temporarily Unavailable</body></html>'),
        (500, _sandboxes_error(500, 'Internal Server Error occurred.')),
    ],
    ids=['other_400', 'html_503', 'server_error'],
)
async def test_get_data_app_preview_link_passes_through_unmapped_errors(
    mocker,
    mcp_context_client: Context,
    status: int,
    body: dict | str,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=_preview_app('draft'))
    )
    error = _http_error(status, body)
    keboola_client.data_science_client.create_app_preview_link = mocker.AsyncMock(side_effect=error)

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        await get_data_app_preview_link(ctx=mcp_context_client, configuration_id='cfg-draft-1')

    assert exc_info.value is error


@pytest.mark.asyncio
async def test_get_data_app_preview_link_does_not_mint_when_lookup_fails(
    mocker,
    mcp_context_client: Context,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    error = _http_error(404, {'error': 'Configuration cfg-missing not found', 'code': 404})
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(side_effect=error))
    keboola_client.data_science_client.create_app_preview_link = mocker.AsyncMock()

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        await get_data_app_preview_link(ctx=mcp_context_client, configuration_id='cfg-missing')

    assert exc_info.value is error
    keboola_client.data_science_client.create_app_preview_link.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('status', [400, 403], ids=['400', '403'])
async def test_get_data_app_preview_link_maps_other_project_refusal_from_lookup(
    mocker,
    mcp_context_client: Context,
    status: int,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.storage_client.configuration_detail = mocker.AsyncMock(
        return_value={
            'id': 'cfg-draft-1',
            'name': 'draft',
            'description': 'draft',
            'configuration': {'parameters': {'id': 'app-draft-1'}},
            'version': 1,
        }
    )
    keboola_client.data_science_client.get_data_app = mocker.AsyncMock(
        side_effect=_http_error(
            status,
            _sandboxes_error(
                status, "Token is not authorized to manage app 'app-draft-1', app is from different project"
            ),
        )
    )
    keboola_client.data_science_client.create_app_preview_link = mocker.AsyncMock()

    with pytest.raises(ValueError, match=r'The token cannot manage data app "cfg-draft-1"') as exc_info:
        await get_data_app_preview_link(ctx=mcp_context_client, configuration_id='cfg-draft-1')

    assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)
    assert 'project_id' not in str(exc_info.value)
    keboola_client.data_science_client.create_app_preview_link.assert_not_called()


def test_get_data_app_preview_link_description_allows_a_browser_run_from_the_shell():
    """Kai has no browser tool, only a headless browser CLI in its shell; the text must not rule that out."""
    doc = get_data_app_preview_link.__doc__ or ''
    url_description = DataAppPreviewLinkOutput.model_fields['url'].description or ''
    for text in (doc, url_description):
        assert 'your browser tool' not in text
        assert 'other than your browser' not in text
    assert 'a headless browser CLI run from your shell' in doc
    assert 'chrome-devtools-axi' not in doc, 'the description must not assume a specific browser tool'
    assert 'any command other than the one that opens the browser' in doc
    assert 'Do not fetch it with an HTTP client or curl' in doc


# ===== Tests for the /v2 deploy and stop refusals =====


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('action', 'state', 'error', 'error_match'),
    [
        pytest.param(
            'deploy',
            'running',
            _sandboxes_error(
                409,
                'App "app-1" is still running as a /v1 workload (state "Running") and cannot be adopted into the '
                'deployments model. Stop it first, then deploy again.',
            ),
            'falls asleep on its own after 900 seconds without visitors',
            id='deploy_live_v1_workload',
        ),
        pytest.param(
            'stop',
            'notDeployed',
            _sandboxes_error(409, 'App "app-1" has no currently serving deployment'),
            'has no running deployment to stop',
            id='stop_without_serving_deployment',
        ),
    ],
)
async def test_deploy_data_app_turns_a_conflict_into_guidance(
    mocker,
    mcp_context_client: Context,
    action: Literal['deploy', 'stop'],
    state: str,
    error: dict,
    error_match: str,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.deploy_data_app.side_effect = _http_error(409, error)
    keboola_client.data_science_client.suspend_data_app.side_effect = _http_error(409, error)
    app = DataApp(
        name='app',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='5',
        type='python-js',
        configuration={},
        state=state,
        auto_suspend_after_seconds=900,
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=app))

    with pytest.raises(ValueError, match=error_match):
        await deploy_data_app(ctx=mcp_context_client, action=action, configuration_id='cfg-1')


@pytest.mark.asyncio
async def test_deploy_data_app_stop_leaves_a_suspended_app_alone(mocker, mcp_context_client: Context) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    app = DataApp(
        name='app',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='5',
        type='streamlit',
        configuration={},
        state='suspended',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=app))

    result = await deploy_data_app(ctx=mcp_context_client, action='stop', configuration_id='cfg-1')

    keboola_client.data_science_client.suspend_data_app.assert_not_awaited()
    assert result.state == 'suspended'


# ===== Tests for apps on a customer GitHub repository (organization git auth) =====

_ORG_REPOSITORY = 'https://github.com/acme/sales-app'


def _make_organization_git_data_app(*, is_managed_git_repo: bool | None = False) -> DataApp:
    """A python-js prod app cloned through the organization's GitHub connection."""
    return DataApp(
        name='Org App',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-org-1',
        data_app_id='app-org-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='python-js',
        configuration={
            'parameters': {
                'autoSuspendAfterSeconds': 900,
                'dataApp': {
                    'slug': 'org-app',
                    'git': {
                        'repository': _ORG_REPOSITORY,
                        'branch': 'main',
                        'authType': 'organization',
                        'private': True,
                    },
                },
            }
        },
        state='running',
        repo_url=_ORG_REPOSITORY,
        is_managed_git_repo=is_managed_git_repo,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(('branch', 'expected_branch'), [(None, 'main'), (' release ', 'release')])
async def test_modify_python_js_data_app_create_prod_on_organization_repo(
    mocker,
    mcp_context_client: Context,
    workspace_manager,
    branch: str | None,
    expected_branch: str,
) -> None:
    """A prod app on a customer GitHub repo gets no managed repo and a credential-free git block; nothing is
    encrypted and no git-repo lookup or credential mint happens."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.encryption_client = mocker.AsyncMock()
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')
    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(
        return_value=_make_python_js_data_app_response()
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='Sales',
        description='',
        git_repository=_ORG_REPOSITORY,
        git_auth='organization',
        branch=branch,
    )

    create_kwargs = keboola_client.data_science_client.create_data_app.await_args.kwargs
    assert create_kwargs['use_managed_git_repo'] is False
    serialized = create_kwargs['configuration'].model_dump(by_alias=True, exclude_none=True)
    assert serialized['parameters']['dataApp']['git'] == {
        'repository': _ORG_REPOSITORY,
        'authType': 'organization',
        'private': True,
        'branch': expected_branch,
    }
    keboola_client.encryption_client.encrypt.assert_not_called()
    keboola_client.data_science_client.get_app_git_repo.assert_not_called()
    keboola_client.data_science_client.create_app_git_credential.assert_not_called()
    assert result.repo_url == _ORG_REPOSITORY
    assert result.branch == expected_branch
    assert result.data_app.git_branch == expected_branch
    assert result.data_app.git_auth_type == 'organization'
    assert result.change_summary is not None
    assert 'create_python_js_data_app_git_credential' in result.change_summary
    assert '#connect-github' in result.change_summary


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('kwargs', 'error_match'),
    [
        pytest.param({'git_repository': _ORG_REPOSITORY}, 'must be passed together', id='repository_only'),
        pytest.param({'git_auth': 'organization'}, 'must be passed together', id='auth_only'),
        pytest.param(
            {'git_repository': 'http://github.com/acme/app', 'git_auth': 'organization'},
            'https:// URL is required',
            id='http',
        ),
        pytest.param(
            {'git_repository': 'https://gitlab.com/acme/app', 'git_auth': 'organization'},
            'only available for GitHub repositories',
            id='not_github',
        ),
        pytest.param(
            {'branch': 'main'}, 'only valid on create together with git_repository', id='branch_on_managed_prod'
        ),
    ],
)
async def test_modify_python_js_data_app_create_rejects_invalid_git_repository_args(
    mocker, mcp_context_client: Context, kwargs: dict, error_match: str
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()

    with pytest.raises(ValueError, match=error_match):
        await modify_python_js_data_app(ctx=mcp_context_client, name='Sales', description='', **kwargs)

    keboola_client.data_science_client.create_data_app.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('branch', [None, 'release'])
async def test_modify_python_js_data_app_update_rebinds_to_organization_repo(
    mocker, mcp_context_client: Context, workspace_manager, branch: str | None
) -> None:
    """The rebind of an app on an external repository goes through git-repo/change with organization auth;
    nothing is encrypted and the change summary points at the repo and the deploy."""
    existing = _make_external_git_data_app(is_managed_git_repo=False)
    keboola_client = _git_update_setup(
        mocker, mcp_context_client, workspace_manager, existing, [existing, existing, existing]
    )
    keboola_client.data_science_client.change_app_git_repository.return_value = GitRepositoryChangeResponse(
        https_url=_ORG_REPOSITORY,
        is_managed_git_repo=False,
        branch=branch or 'main',
        auth_type='organization',
        config_version='2',
    )

    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='',
        description='',
        configuration_id='cfg-1',
        git_repository=_ORG_REPOSITORY,
        git_auth='organization',
        branch=branch,
    )

    keboola_client.data_science_client.change_app_git_repository.assert_awaited_once_with(
        'app-1',
        target='external',
        repository=_ORG_REPOSITORY,
        branch=branch,
        entrypoint=None,
        auth={'type': 'organization'},
    )
    keboola_client.encryption_client.encrypt.assert_not_called()
    assert result.change_summary is not None
    assert _ORG_REPOSITORY in result.change_summary
    assert '#connect-github' in result.change_summary


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('data_app', 'error_match'),
    [
        pytest.param(
            _make_external_git_data_app(is_managed_git_repo=True),
            r'change_data_app_git_repository\(target="external"',
            id='managed_repo',
        ),
        pytest.param(_make_external_git_data_app(is_managed_git_repo=None), 'could not determine', id='unknown'),
        pytest.param(
            _make_python_js_draft_data_app(
                configuration_id='cfg-1', data_app_id='app-1', parent_configuration_id='cfg-prod-1'
            ),
            'it is a draft',
            id='draft',
        ),
    ],
)
async def test_modify_python_js_data_app_update_rebind_rejected(
    mocker, mcp_context_client: Context, workspace_manager, data_app: DataApp, error_match: str
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value='branch-1')
    keboola_client.data_science_client = mocker.AsyncMock()
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=data_app))
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})

    with pytest.raises(ValueError, match=error_match):
        await modify_python_js_data_app(
            ctx=mcp_context_client,
            name='',
            description='',
            configuration_id='cfg-1',
            git_repository=_ORG_REPOSITORY,
            git_auth='organization',
        )

    keboola_client.data_science_client.change_app_git_repository.assert_not_called()
    keboola_client.storage_client.configuration_update.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('app_kind', 'mode', 'match'),
    [
        ('organization', 'dev', 'cannot be deployed in dev mode'),
        ('prod', 'dev', 'cannot be deployed in dev mode'),
        (
            'draft',
            None,
            r'legacy draft.*create_python_js_data_app_draft\(configuration_id="cfg-prod-1", git_branch="[^"]+"\)',
        ),
    ],
    ids=['organization_dev', 'prod_dev', 'legacy_draft'],
)
async def test_deploy_data_app_refuses_dev_mode_and_legacy_drafts(
    mocker, mcp_context_client: Context, app_kind: str, mode: Literal['dev'] | None, match: str
) -> None:
    """Dev mode and legacy drafts are refused up front: no config version lookup and no deploy call."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    data_app = _preview_app(app_kind)
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=data_app))

    with pytest.raises(ValueError, match=match):
        await deploy_data_app(
            ctx=mcp_context_client, action='deploy', configuration_id=data_app.configuration_id, mode=mode
        )

    keboola_client.data_science_client.deploy_data_app_in_mode.assert_not_called()
    keboola_client.data_science_client.deploy_data_app.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', [None, 'production'])
async def test_deploy_data_app_switches_organization_git_app_to_production(
    mocker, mcp_context_client: Context, mode: Literal['production'] | None
) -> None:
    """A deploy without `mode` still sets production mode explicitly: an app keeps the mode of its last deploy,
    so an external-repo app once deployed in dev mode would otherwise be refused for organization auth."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_organization_git_data_app()),
    )

    await deploy_data_app(ctx=mcp_context_client, action='deploy', configuration_id='cfg-org-1', mode=mode, wait=False)

    keboola_client.data_science_client.deploy_data_app_in_mode.assert_awaited_once_with('app-org-1', '1', 'prod')
    keboola_client.data_science_client.deploy_data_app.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('organization_auth', 'status', 'api_error', 'error_match'),
    [
        pytest.param(
            True,
            400,
            'No GitHub App is registered for "github.com" on this stack.',
            "no GitHub App registered for the repository's host.*contact Keboola support",
            id='no_github_app',
        ),
        pytest.param(
            True,
            400,
            'No GitHub connection for "acme" in organization "42".',
            'installs the Keboola GitHub App.*first, then connects.*#connect-github',
            id='not_connected',
        ),
        pytest.param(
            True,
            502,
            'The OAuth service cannot issue Git tokens for "acme" on this stack yet.',
            "no GitHub App registered for the repository's host",
            id='hinted_server_error',
        ),
        # The hint is only for organization-auth apps, and only for errors about the GitHub connection;
        # anything else passes through as the original HTTP error.
        pytest.param(
            False,
            400,
            'No GitHub connection for "acme" in organization "42".',
            None,
            id='credential_app_passes_through',
        ),
        pytest.param(True, 500, 'Internal Server Error occurred.', None, id='unrelated_error_passes_through'),
    ],
)
async def test_deploy_data_app_maps_organization_git_errors(
    mocker,
    mcp_context_client: Context,
    organization_auth: bool,
    status: int,
    api_error: str,
    error_match: str | None,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    error = _http_error(status, _sandboxes_error(status, api_error))
    # An organization-auth app deploys through the mode endpoint, any other app through /v2 deployments.
    keboola_client.data_science_client.deploy_data_app_in_mode.side_effect = error
    keboola_client.data_science_client.deploy_data_app.side_effect = error
    data_app = _make_organization_git_data_app() if organization_auth else _make_external_git_data_app()
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=data_app))

    if error_match is None:
        with pytest.raises(httpx.HTTPStatusError) as passthrough:
            await deploy_data_app(ctx=mcp_context_client, action='deploy', configuration_id=data_app.configuration_id)
        assert passthrough.value is error
        return

    with pytest.raises(ValueError, match=error_match) as exc_info:
        await deploy_data_app(ctx=mcp_context_client, action='deploy', configuration_id=data_app.configuration_id)

    assert api_error in str(exc_info.value)
    assert f'HTTP {status}' in str(exc_info.value)
    assert exc_info.value.__cause__ is error
    # A 4xx refusal stays a caller error after the hint is added, a 5xx stays an internal one.
    assert is_caller_error(exc_info.value) is (status < 500)


@pytest.mark.parametrize(
    ('message', 'expected_fragment'),
    [
        ('No GitHub App is registered for "slsp.ghe.com" on this stack.', 'no GitHub App registered'),
        ('The OAuth service cannot issue Git tokens for "x" on this stack yet.', 'no GitHub App registered'),
        ('No GitHub connection for "acme" in organization "42".', '#connect-github'),
        ('The requested repository is not covered by this GitHub installation.', '#connect-github'),
        ('The GitHub App is not installed on "acme".', '#connect-github'),
        ('Startup probe failed.', None),
        (None, None),
    ],
)
def test_organization_git_error_hint(message: str | None, expected_fragment: str | None) -> None:
    hint = _organization_git_error_hint(message)
    if expected_fragment is None:
        assert hint is None
    else:
        assert hint is not None and expected_fragment in hint


@pytest.mark.parametrize(
    ('organization_auth', 'message', 'hinted'),
    [
        (True, 'No GitHub connection for "acme" in organization "42".', True),
        (False, 'No GitHub connection for "acme" in organization "42".', False),
        (True, 'Startup probe failed.', False),
    ],
)
def test_with_deployment_info_hints_at_organization_connection(
    organization_auth: bool, message: str, hinted: bool
) -> None:
    """A GitHub-connection failure of an organization-auth app gets the hint appended; anything else is untouched."""
    data_app = _make_organization_git_data_app() if organization_auth else _make_python_js_prod_data_app()
    last_run = AppRunInfo(state='failed', failure_reason='GitCredentialFailed', failure_message=message)

    data_app.with_deployment_info([], last_run=last_run)

    assert data_app.deployment_info is not None and data_app.deployment_info.last_run is not None
    failure_message = data_app.deployment_info.last_run.failure_message
    assert failure_message is not None and failure_message.startswith(message)
    assert ('#connect-github' in failure_message) is hinted
    if not hinted:
        assert failure_message == message


def _mock_customer_repo(
    mocker,
    ctx: Context,
    *,
    configuration: dict | None = None,
    supports_access_token: bool = True,
    is_managed_git_repo: bool | None = False,
):
    """The data science client of a prod app on a customer GitHub repo; `configuration` overrides the app's."""
    keboola_client = KeboolaClient.from_state(ctx.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    app = _make_organization_git_data_app()
    if configuration is not None:
        app.configuration = configuration
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=app))
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            https_url=f'{_ORG_REPOSITORY}.git',
            is_managed_git_repo=is_managed_git_repo,
            supports_access_token=supports_access_token,
        )
    )
    return keboola_client.data_science_client


@pytest.mark.parametrize('permissions', ['readWrite', 'readOnly'])
@pytest.mark.asyncio
async def test_create_python_js_data_app_git_credential_on_organization_repo(
    mocker, mcp_context_client: Context, permissions: str
) -> None:
    """An app on the organization connection gets a short-lived token embedded in a clone URL for its host."""
    ds_client = _mock_customer_repo(mocker, mcp_context_client)
    ds_client.create_app_git_access_token = mocker.AsyncMock(
        return_value=AppGitAccessTokenResponse(
            username='x-access-token', token='ghs_a/b', expires_at='2026-11-12T12:00:00Z'
        )
    )

    result = await create_python_js_data_app_git_credential(
        ctx=mcp_context_client, configuration_id='cfg-org-1', permissions=permissions
    )

    assert result.permissions == permissions
    assert result.git_clone_url == 'https://x-access-token:ghs_a%2Fb@github.com/acme/sales-app.git'
    assert result.secret == 'ghs_a/b'
    assert result.credential_id is None
    assert result.expires_at == '2026-11-12T12:00:00Z'
    ds_client.create_app_git_access_token.assert_awaited_once_with('app-org-1', permissions=permissions)
    ds_client.create_app_git_credential.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('personal_token', 'is_managed_git_repo', 'supports_access_token', 'error', 'match'),
    [
        (True, False, False, None, "Kai needs the Keboola organization's GitHub connection"),
        (False, False, False, None, 'cannot issue push tokens.*contact Keboola support'),
        (False, False, True, (400, 'Write permissions not approved yet.'), 'waiting for approval.*owner of the GitHub'),
        (False, False, True, (400, 'Your role does not allow this action.'), 'read-only role cannot push'),
        (False, False, True, (502, 'OAuth service did not confirm write'), 'contact Keboola support; do not retry'),
        (False, None, True, None, 'did not say whether its repository is Keboola-managed'),
        (
            False,
            False,
            True,
            (400, 'Repository is not covered by this GitHub installation.'),
            'GitHub App is not installed on the repository owner.*connect-github',
        ),
        (
            False,
            False,
            True,
            (503, 'No GitHub App is registered for host github.com.'),
            "no GitHub App registered for the repository's host",
        ),
    ],
    ids=[
        'personal_token',
        'stack_without_tokens',
        'write_not_approved',
        'read_only_role',
        'bad_gateway',
        'unknown_repo',
        'connection_not_covering_repo',
        'stack_without_github_app',
    ],
)
async def test_create_python_js_data_app_git_credential_refuses_customer_repo(
    mocker,
    mcp_context_client: Context,
    personal_token: bool,
    is_managed_git_repo: bool | None,
    supports_access_token: bool,
    error: tuple[int, str] | None,
    match: str,
) -> None:
    configuration = (
        {'parameters': {'dataApp': {'git': {'repository': _ORG_REPOSITORY, 'username': 'me', '#password': 'x'}}}}
        if personal_token
        else None
    )
    ds_client = _mock_customer_repo(
        mocker,
        mcp_context_client,
        configuration=configuration,
        supports_access_token=supports_access_token,
        is_managed_git_repo=is_managed_git_repo,
    )
    if error:
        ds_client.create_app_git_access_token = mocker.AsyncMock(
            side_effect=_http_error(error[0], _sandboxes_error(*error))
        )

    with pytest.raises(ValueError, match=match):
        await create_python_js_data_app_git_credential(ctx=mcp_context_client, configuration_id='cfg-org-1')
    if not error:
        ds_client.create_app_git_access_token.assert_not_called()
        ds_client.create_app_git_credential.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('error', 'match'),
    [
        ((400, 'Write permissions not approved yet.'), 'access is waiting for approval.*owner of the GitHub'),
        ((400, 'Your role does not allow this action.'), 'may lack the permission to read'),
        ((502, 'OAuth service did not confirm access'), 'support reading customer GitHub repositories.*do not retry'),
    ],
    ids=['not_approved', 'role', 'bad_gateway'],
)
async def test_create_python_js_data_app_git_credential_read_only_errors_do_not_talk_about_pushing(
    mocker, mcp_context_client: Context, error: tuple[int, str], match: str
) -> None:
    """A caller that only reads the code gets no push or write-access remedy."""
    ds_client = _mock_customer_repo(mocker, mcp_context_client)
    ds_client.create_app_git_access_token = mocker.AsyncMock(
        side_effect=_http_error(error[0], _sandboxes_error(*error))
    )

    with pytest.raises(ValueError, match=match) as exc_info:
        await create_python_js_data_app_git_credential(
            ctx=mcp_context_client, configuration_id='cfg-org-1', permissions='readOnly'
        )

    message = str(exc_info.value).split('API error:')[0].lower()
    assert 'push' not in message
    assert 'write' not in message
    assert 'read-only role' not in message


def _draft(url: str | None, run_state: str = 'neverRun', git_branch: str = 'feat') -> DraftResponse:
    return DraftResponse(id='d-1', url=url, git_branch=git_branch, run_state=run_state, created_at='t')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'make_prod',
    [
        lambda: _make_python_js_prod_data_app(configuration_id='cfg-prod-1', data_app_id='app-prod-1'),
        _make_organization_git_data_app,
    ],
    ids=['managed_repo', 'organization_repo'],
)
async def test_create_python_js_data_app_draft_waits_for_url(mocker, mcp_context_client: Context, make_prod) -> None:
    """The draft is created on the prod app for the normalized branch and returned once it has a URL."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod = make_prod()
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    mocker.patch('keboola_mcp_server.tools.data_apps.asyncio.sleep', mocker.AsyncMock())
    # A draft on another branch does not block this one.
    keboola_client.data_science_client.list_drafts = mocker.AsyncMock(
        return_value=[_draft('https://draft-0.hub.test', 'running', git_branch='other')]
    )
    keboola_client.data_science_client.create_draft = mocker.AsyncMock(return_value=_draft(None))
    keboola_client.data_science_client.get_draft = mocker.AsyncMock(
        side_effect=[_draft(None, 'pending'), _draft('https://draft-1.hub.test', 'starting')]
    )

    result = await create_python_js_data_app_draft(
        ctx=mcp_context_client, configuration_id=prod.configuration_id, git_branch=' feat '
    )

    keboola_client.data_science_client.create_draft.assert_awaited_once_with(prod.data_app_id, 'feat')
    assert keboola_client.data_science_client.get_draft.await_count == 2
    assert result.draft.draft_id == 'd-1'
    assert result.draft.url == 'https://draft-1.hub.test'
    assert result.change_summary is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('wait_seconds', 'get_draft'),
    [
        (0.05, asyncio.Event().wait),
        (30, _http_error(500, _sandboxes_error(500, 'Internal Server Error occurred.'))),
    ],
    ids=['stalled_read', 'failed_poll'],
)
async def test_create_python_js_data_app_draft_returns_a_draft_without_url(
    mocker, mcp_context_client: Context, wait_seconds: float, get_draft: Any
) -> None:
    """The POST created the draft: when a read outlasts the wait budget, or fails, it is returned without a URL."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod = _make_python_js_prod_data_app(configuration_id='cfg-prod-1', data_app_id='app-prod-1')
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    mocker.patch('keboola_mcp_server.tools.data_apps._DRAFT_URL_WAIT_SECONDS', wait_seconds)
    mocker.patch('keboola_mcp_server.tools.data_apps._DRAFT_URL_POLL_SECONDS', 0)
    keboola_client.data_science_client.create_draft = mocker.AsyncMock(return_value=_draft(None))
    keboola_client.data_science_client.get_draft = mocker.AsyncMock(side_effect=get_draft)

    result = await create_python_js_data_app_draft(
        ctx=mcp_context_client, configuration_id='cfg-prod-1', git_branch='feat'
    )

    assert result.draft.draft_id == 'd-1'
    assert result.draft.url is None
    assert result.change_summary is not None
    assert 'do not create another draft' in result.change_summary
    # The stalled read is cut off by the budget; a failed read ends the wait at once.
    assert keboola_client.data_science_client.get_draft.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('error', NEVER_SENT_ERRORS)
async def test_create_python_js_data_app_draft_reraises_an_unsent_request(
    mocker, mcp_context_client: Context, error: type[httpx.TransportError]
) -> None:
    """A request that never left starts no draft, so the connection error goes up as it is."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=_preview_app('prod'))
    )
    keboola_client.data_science_client.create_draft = mocker.AsyncMock(side_effect=error('never sent'))

    with pytest.raises(error):
        await create_python_js_data_app_draft(ctx=mcp_context_client, configuration_id='cfg-prod-1', git_branch='x')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('app_kind', 'error', 'match'),
    [
        pytest.param('draft', None, 'is a legacy draft, not a prod app', id='legacy_draft'),
        pytest.param('streamlit', None, 'only python-js apps have drafts', id='streamlit'),
        pytest.param('prod', httpx.ReadTimeout('timed out'), 'may exist already.*get_data_apps', id='unanswered'),
        pytest.param(
            'prod', _http_error(502, {'error': 'Bad Gateway'}), 'may exist already.*get_data_apps', id='server_error'
        ),
        pytest.param(
            'prod',
            ValueError('1 validation error for DraftResponse'),
            'may exist already.*get_data_apps',
            id='unreadable_answer',
        ),
        pytest.param(
            'prod',
            _http_error(400, _sandboxes_error(400, 'Branch "x" does not exist in the app\'s Git repository.')),
            'does not exist.*Push the branch first',
            id='missing_branch',
        ),
        pytest.param(
            'prod',
            _http_error(404, _sandboxes_error(404, 'No route found for "POST /v2/apps/a/drafts"')),
            'not available on this Keboola stack',
            id='no_route',
        ),
        pytest.param(
            'prod',
            None,
            r'Draft "d-1" already serves branch "x" \(run_state: stopped\).*delete_python_js_data_app_draft',
            id='branch_has_a_draft',
        ),
    ],
)
async def test_create_python_js_data_app_draft_errors(
    mocker, mcp_context_client: Context, app_kind: str, error: Exception | None, match: str
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=_preview_app(app_kind))
    )
    # Only a prod app with no create error reaches the listing; its branch already has a draft.
    keboola_client.data_science_client.list_drafts = mocker.AsyncMock(
        return_value=[_draft('https://draft-1.hub.test', 'stopped', git_branch='x')] if error is None else []
    )
    keboola_client.data_science_client.create_draft = mocker.AsyncMock(side_effect=error)

    with pytest.raises(ValueError, match=match):
        await create_python_js_data_app_draft(ctx=mcp_context_client, configuration_id='cfg-1', git_branch='x')
    if error is None:
        keboola_client.data_science_client.create_draft.assert_not_called()


@pytest.mark.parametrize('missing', ['parent', 'branch'])
def test_legacy_draft_convert_message_without_parent_or_branch(missing: str) -> None:
    """A legacy draft missing its parent or branch gets no ready-to-run convert call, only the delete."""
    draft = _preview_app('draft')
    block = draft.configuration['parameters']['dataApp']
    if missing == 'parent':
        del block['parentConfigurationId']
    else:
        del block['git']['branch']

    message = _legacy_draft_convert_message(draft)

    assert 'cannot be converted' in message
    assert 'create_python_js_data_app_draft' not in message
    assert '"None"' not in message


@pytest.mark.asyncio
async def test_create_python_js_data_app_draft_on_a_legacy_draft_without_parent(
    mocker, mcp_context_client: Context
) -> None:
    """A legacy draft with no parent gets no `configuration_id="None"` to pass, and no draft is created."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    draft = _preview_app('draft')
    del draft.configuration['parameters']['dataApp']['parentConfigurationId']
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=draft))
    keboola_client.data_science_client.create_draft = mocker.AsyncMock()

    with pytest.raises(ValueError, match='cannot be converted') as exc_info:
        await create_python_js_data_app_draft(ctx=mcp_context_client, configuration_id='cfg-draft-1', git_branch='x')
    assert '"None"' not in str(exc_info.value)
    keboola_client.data_science_client.create_draft.assert_not_called()


@pytest.mark.asyncio
async def test_create_python_js_data_app_draft_passes_a_4xx_through(mocker, mcp_context_client: Context) -> None:
    """A 4xx the tool does not map is a refused create, not a draft that may exist."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=_preview_app('prod'))
    )
    error = _http_error(403, _sandboxes_error(403, 'Access denied.'))
    keboola_client.data_science_client.create_draft = mocker.AsyncMock(side_effect=error)

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        await create_python_js_data_app_draft(ctx=mcp_context_client, configuration_id='cfg-1', git_branch='x')
    assert exc_info.value is error


@pytest.mark.asyncio
async def test_delete_python_js_data_app_draft_by_draft_id(mocker, mcp_context_client: Context) -> None:
    """With `draft_id`, the draft is deleted through the drafts API of the prod app; the app itself stays."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod = _make_python_js_prod_data_app(configuration_id='cfg-prod-1', data_app_id='app-prod-1')
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    keboola_client.data_science_client.delete_draft = mocker.AsyncMock()
    keboola_client.data_science_client.delete_data_app = mocker.AsyncMock()

    result = await delete_python_js_data_app_draft(
        ctx=mcp_context_client, configuration_id='cfg-prod-1', draft_id='01a1c00c-07e3-7c46-99ec-6a814a0baa19'
    )

    keboola_client.data_science_client.delete_draft.assert_awaited_once_with(
        'app-prod-1', '01a1c00c-07e3-7c46-99ec-6a814a0baa19'
    )
    keboola_client.data_science_client.delete_data_app.assert_not_called()
    assert (result.response, result.draft_id) == ('deleted', '01a1c00c-07e3-7c46-99ec-6a814a0baa19')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('status', 'expected', 'match'),
    [(404, ValueError, 'has no draft "01a1c00c-07e3-7c46-99ec-6a814a0baa19"'), (500, httpx.HTTPStatusError, None)],
    ids=['gone_is_reported', 'server_error_is_raised'],
)
async def test_delete_python_js_data_app_draft_errors(
    mocker, mcp_context_client: Context, status: int, expected: type[Exception], match: str | None
) -> None:
    """Only a 404 means the draft is gone already; any other failure is raised as it is."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod = _make_python_js_prod_data_app(configuration_id='cfg-prod-1', data_app_id='app-prod-1')
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    keboola_client.data_science_client.delete_draft = mocker.AsyncMock(
        side_effect=_http_error(
            status, _sandboxes_error(status, 'Draft "01a1c00c-07e3-7c46-99ec-6a814a0baa19" not found.')
        )
    )

    with pytest.raises(expected, match=match):
        await delete_python_js_data_app_draft(
            ctx=mcp_context_client, configuration_id='cfg-prod-1', draft_id='01a1c00c-07e3-7c46-99ec-6a814a0baa19'
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('status', 'message', 'match'),
    [
        (400, 'Draft "01a1c00c-07e3-7c46-99ec-6a814a0baa19" has no URL yet.', 'has no URL yet: it is still starting'),
        (
            404,
            'Draft "01a1c00c-07e3-7c46-99ec-6a814a0baa19" not found.',
            'has no draft "01a1c00c-07e3-7c46-99ec-6a814a0baa19"',
        ),
        (
            404,
            'No route found for "POST /v2/apps/app-prod-1/drafts/01a1c00c-07e3-7c46-99ec-6a814a0baa19/preview-link"',
            'not available on this',
        ),
        (403, 'Access denied.', 'cannot manage data app "cfg-prod-1"'),
    ],
    ids=['no_url', 'not_found', 'no_route', 'forbidden'],
)
async def test_get_data_app_preview_link_for_draft(
    mocker, mcp_context_client: Context, status: int, message: str, match: str
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod = _make_python_js_prod_data_app(configuration_id='cfg-prod-1', data_app_id='app-prod-1')
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    keboola_client.data_science_client.create_draft_preview_link = mocker.AsyncMock(
        side_effect=_http_error(status, _sandboxes_error(status, message))
    )

    with pytest.raises(ValueError, match=match):
        await get_data_app_preview_link(
            ctx=mcp_context_client, configuration_id='cfg-prod-1', draft_id='01a1c00c-07e3-7c46-99ec-6a814a0baa19'
        )
    keboola_client.data_science_client.create_draft_preview_link.assert_awaited_once_with(
        'app-prod-1', '01a1c00c-07e3-7c46-99ec-6a814a0baa19'
    )


@pytest.mark.asyncio
async def test_get_data_app_preview_link_for_draft_returns_the_link(mocker, mcp_context_client: Context) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    prod = _make_python_js_prod_data_app(configuration_id='cfg-prod-1', data_app_id='app-prod-1')
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=prod))
    link = AppPreviewLinkResponse(
        url='https://draft-d-1.hub.test/_proxy/preview#t=secret', link_expires_at='2026-11-09T10:01:00+00:00'
    )
    keboola_client.data_science_client.create_draft_preview_link = mocker.AsyncMock(return_value=link)

    result = await get_data_app_preview_link(
        ctx=mcp_context_client, configuration_id='cfg-prod-1', draft_id='01a1c00c-07e3-7c46-99ec-6a814a0baa19'
    )

    keboola_client.data_science_client.create_draft_preview_link.assert_awaited_once_with(
        'app-prod-1', '01a1c00c-07e3-7c46-99ec-6a814a0baa19'
    )
    assert (result.url, result.link_expires_at) == (link.url, link.link_expires_at)


@pytest.mark.asyncio
@pytest.mark.parametrize('draft_id', ['..', '../..', 'a/b', ''], ids=['dot_dot', 'two_up', 'slash', 'empty'])
@pytest.mark.parametrize('tool', ['delete', 'preview'])
async def test_draft_tools_refuse_a_draft_id_that_is_not_one(
    mocker, mcp_context_client: Context, tool: str, draft_id: str
) -> None:
    """A draft id lands in the request path: `..` would reach the prod app itself, so only a UUID passes."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    fetch = mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock())
    call = delete_python_js_data_app_draft if tool == 'delete' else get_data_app_preview_link

    with pytest.raises(ValueError, match='is not a draft id'):
        await call(ctx=mcp_context_client, configuration_id='cfg-prod-1', draft_id=draft_id)
    fetch.assert_not_called()
    keboola_client.data_science_client.delete_draft.assert_not_called()
    keboola_client.data_science_client.create_draft_preview_link.assert_not_called()


# ===== Tests for change_data_app_git_repository =====


def _git_change_error(status: int, body: dict) -> httpx.HTTPStatusError:
    request = httpx.Request('POST', 'https://dsapi.example.com/v2/apps/app-pyjs-1/git-repo/change')
    response = httpx.Response(status, json=body, request=request)
    return httpx.HTTPStatusError(f'{status}', request=request, response=response)


@pytest.fixture
def git_change_setup(mocker, mcp_context_client: Context):
    """A prod python-js app; returns the data-science client mock whose `change_app_git_repository` is awaited."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    app = DataApp(
        name='my-app',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-pyjs-1',
        data_app_id='app-pyjs-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='1',
        type='python-js',
        configuration={'parameters': {'id': 'app-pyjs-1', 'dataApp': {'slug': 'my-app'}}},
        state='running',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=app))
    return keboola_client.data_science_client


@pytest.mark.parametrize(
    ('kwargs', 'expected_call'),
    [
        pytest.param(
            {'target': 'external', 'repository': 'https://github.com/acme/app', 'auth_type': 'organization'},
            {
                'target': 'external',
                'repository': 'https://github.com/acme/app',
                'branch': None,
                'auth': {'type': 'organization'},
            },
            id='external_organization',
        ),
        pytest.param(
            {
                'target': 'external',
                'repository': 'https://gitlab.com/acme/app.git',
                'branch': 'prod',
                'auth_type': 'password',
                'username': 'bot',
                'password': 'pw-secret',
            },
            {
                'target': 'external',
                'repository': 'https://gitlab.com/acme/app.git',
                'branch': 'prod',
                'auth': {'type': 'password', 'username': 'bot', 'password': 'pw-secret'},
            },
            id='external_password',
        ),
        pytest.param(
            {
                'target': 'external',
                'repository': 'git@github.com:acme/app.git',
                'auth_type': 'ssh_key',
                'ssh_key': 'KEY-secret',
            },
            {
                'target': 'external',
                'repository': 'git@github.com:acme/app.git',
                'branch': None,
                'auth': {'type': 'sshKey', 'sshKey': 'KEY-secret'},
            },
            id='external_ssh_key',
        ),
        pytest.param(
            {'target': 'external', 'repository': 'https://github.com/acme/public', 'auth_type': 'none'},
            {
                'target': 'external',
                'repository': 'https://github.com/acme/public',
                'branch': None,
                'auth': {'type': 'none'},
            },
            id='external_public',
        ),
        pytest.param(
            {'target': 'external', 'repository': 'https://github.com/acme/app', 'branch': 'dev'},
            {'target': 'external', 'repository': 'https://github.com/acme/app', 'branch': 'dev', 'auth': None},
            id='external_keeps_stored_auth',
        ),
        pytest.param(
            {'target': 'managed'},
            {'target': 'managed', 'repository': None, 'branch': None, 'auth': None},
            id='back_to_managed',
        ),
    ],
)
@pytest.mark.asyncio
async def test_change_data_app_git_repository_sends_the_change_and_never_echoes_secrets(
    git_change_setup, mcp_context_client: Context, kwargs: dict, expected_call: dict
) -> None:
    git_change_setup.change_app_git_repository.return_value = GitRepositoryChangeResponse(
        https_url='https://github.com/acme/app',
        is_managed_git_repo=kwargs['target'] == 'managed',
        branch='main',
        auth_type=None if kwargs['target'] == 'managed' else 'organization',
        config_version='5',
    )

    result = await change_data_app_git_repository(ctx=mcp_context_client, configuration_id='cfg-pyjs-1', **kwargs)

    git_change_setup.change_app_git_repository.assert_awaited_once_with('app-pyjs-1', entrypoint=None, **expected_call)
    assert isinstance(result, ChangedGitRepositoryOutput)
    assert result.response == 'changed'
    assert result.config_version == '5'
    assert result.branch == 'main'
    assert 'secret' not in result.model_dump_json()
    assert 'It did not copy any code' in (result.hint or '')
    assert 'deploy_data_app' in (result.hint or '')


@pytest.mark.asyncio
async def test_change_data_app_git_repository_reports_nothing_changed_on_204(
    git_change_setup, mcp_context_client: Context
) -> None:
    git_change_setup.change_app_git_repository.return_value = None

    result = await change_data_app_git_repository(
        ctx=mcp_context_client, configuration_id='cfg-pyjs-1', target='managed'
    )

    assert result.response == 'unchanged'
    assert result.config_version is None


@pytest.mark.parametrize(
    ('kwargs', 'error_match'),
    [
        pytest.param({'target': 'external'}, 'repository is required', id='external_without_repository'),
        pytest.param(
            {'target': 'managed', 'repository': 'https://github.com/acme/app'},
            'target "managed" takes no repository or auth',
            id='managed_with_repository',
        ),
        pytest.param(
            {'target': 'managed', 'auth_type': 'none'},
            'target "managed" takes no repository or auth',
            id='managed_with_auth',
        ),
        pytest.param(
            {'target': 'external', 'repository': 'https://u:tok@github.com/acme/app'},
            'must not contain credentials',
            id='url_with_credentials',
        ),
        pytest.param(
            {'target': 'external', 'repository': 'https://github.com/a/b', 'auth_type': 'password', 'username': 'u'},
            'password',
            id='password_without_password',
        ),
        pytest.param(
            {'target': 'external', 'repository': 'git@github.com:a/b.git', 'auth_type': 'ssh_key'},
            'ssh_key',
            id='ssh_key_without_key',
        ),
        pytest.param(
            {
                'target': 'external',
                'repository': 'https://github.com/a/b',
                'auth_type': 'organization',
                'password': 'pw-secret',
            },
            'only with auth_type',
            id='secret_with_other_auth_type',
        ),
        pytest.param(
            {'target': 'external', 'repository': 'https://github.com/a/b', 'password': 'pw-secret'},
            'only with auth_type',
            id='secret_without_auth_type',
        ),
    ],
)
@pytest.mark.asyncio
async def test_change_data_app_git_repository_rejects_bad_arguments_before_any_call(
    git_change_setup, mcp_context_client: Context, kwargs: dict, error_match: str
) -> None:
    with pytest.raises((ValueError, ToolError), match=error_match) as excinfo:
        await change_data_app_git_repository(ctx=mcp_context_client, configuration_id='cfg-pyjs-1', **kwargs)

    assert 'pw-secret' not in str(excinfo.value)
    assert 'tok' not in str(excinfo.value)
    git_change_setup.change_app_git_repository.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('kwargs', 'expected_call'),
    [
        pytest.param(
            {'branch': 'dev'},
            {'repository': 'r', 'branch': 'dev', 'auth': None},
            id='branch_only_keeps_stored_repository_and_auth',
        ),
        pytest.param(
            {'auth_type': 'none'},
            {'repository': 'r', 'branch': None, 'auth': {'type': 'none'}},
            id='auth_only_keeps_stored_repository',
        ),
    ],
)
async def test_change_data_app_git_repository_external_app_keeps_the_stored_repository(
    mocker, git_change_setup, mcp_context_client: Context, kwargs: dict, expected_call: dict
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_external_git_data_app(is_managed_git_repo=False)),
    )
    git_change_setup.change_app_git_repository.return_value = None

    await change_data_app_git_repository(ctx=mcp_context_client, configuration_id='cfg-1', target='external', **kwargs)

    git_change_setup.change_app_git_repository.assert_awaited_once_with(
        'app-1', target='external', entrypoint=None, **expected_call
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('is_managed', [True, None], ids=['managed', 'unknown'])
async def test_change_data_app_git_repository_external_needs_a_repository_unless_already_external(
    mocker, git_change_setup, mcp_context_client: Context, is_managed: bool | None
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_external_git_data_app(is_managed_git_repo=is_managed)),
    )

    with pytest.raises(ValueError, match='repository is required'):
        await change_data_app_git_repository(
            ctx=mcp_context_client, configuration_id='cfg-1', target='external', branch='dev'
        )

    git_change_setup.change_app_git_repository.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(('is_managed', 'warns'), [(True, True), (False, False)], ids=['left_managed', 'was_external'])
async def test_change_data_app_git_repository_warns_that_a_left_managed_repository_is_deleted(
    mocker, git_change_setup, mcp_context_client: Context, is_managed: bool, warns: bool
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_external_git_data_app(is_managed_git_repo=is_managed)),
    )
    git_change_setup.change_app_git_repository.return_value = GitRepositoryChangeResponse(
        https_url='https://github.com/acme/app', is_managed_git_repo=False, branch='main', config_version='4'
    )

    result = await change_data_app_git_repository(
        ctx=mcp_context_client,
        configuration_id='cfg-1',
        target='external',
        repository='https://github.com/acme/app',
        auth_type='organization',
    )

    assert result.hint is not None
    assert ('will be deleted' in result.hint) is warns
    assert ('every reference' in result.hint) is warns
    assert (result.message_for_user is not None) is warns
    if warns:
        assert 'managed repository is deleted' in result.message_for_user
        assert 'tokens stopped working' in result.message_for_user
        assert 'message_for_user' in result.hint


@pytest.mark.asyncio
async def test_change_data_app_git_repository_shows_the_api_message_of_a_400(
    git_change_setup, mcp_context_client: Context
) -> None:
    git_change_setup.change_app_git_repository.side_effect = _git_change_error(
        400, {'error': 'Branch "x y" is not a valid Git reference.'}
    )

    with pytest.raises(ValueError, match='Branch "x y" is not a valid Git reference') as excinfo:
        await change_data_app_git_repository(
            ctx=mcp_context_client, configuration_id='cfg-pyjs-1', target='managed', branch='x y'
        )

    assert 'Client error' not in str(excinfo.value)
    assert is_caller_error(excinfo.value)


@pytest.mark.asyncio
async def test_change_data_app_git_repository_rejects_a_draft(
    mocker, git_change_setup, mcp_context_client: Context
) -> None:
    draft = _make_python_js_draft_data_app(
        configuration_id='cfg-draft-1', data_app_id='app-draft-1', parent_configuration_id='cfg-prod-1'
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=draft))

    with pytest.raises(ValueError, match='is a draft.*cfg-prod-1'):
        await change_data_app_git_repository(ctx=mcp_context_client, configuration_id='cfg-draft-1', target='managed')

    git_change_setup.change_app_git_repository.assert_not_called()


def _git_change_app(app_type: str) -> DataApp:
    return DataApp(
        name='app',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='p',
        branch_id='b',
        config_version='1',
        type=app_type,
        configuration={'parameters': {'id': 'app-1'}},
        state='running',
    )


@pytest.mark.asyncio
async def test_change_data_app_git_repository_passes_entrypoint_for_streamlit(
    mocker, git_change_setup, mcp_context_client: Context
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_git_change_app('streamlit')),
    )
    git_change_setup.change_app_git_repository.return_value = GitRepositoryChangeResponse(
        https_url='https://github.com/acme/st', is_managed_git_repo=False, branch='main', config_version='3'
    )

    result = await change_data_app_git_repository(
        ctx=mcp_context_client,
        configuration_id='cfg-1',
        target='external',
        repository='https://github.com/acme/st',
        auth_type='none',
        entrypoint='app/main.py',
    )

    git_change_setup.change_app_git_repository.assert_awaited_once_with(
        'app-1',
        target='external',
        repository='https://github.com/acme/st',
        branch=None,
        entrypoint='app/main.py',
        auth={'type': 'none'},
    )
    assert result.response == 'changed'


@pytest.mark.asyncio
async def test_change_data_app_git_repository_refuses_entrypoint_for_python_js(
    mocker, git_change_setup, mcp_context_client: Context
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_git_change_app('python-js')),
    )

    with pytest.raises(ValueError, match='entrypoint.*Streamlit'):
        await change_data_app_git_repository(
            ctx=mcp_context_client, configuration_id='cfg-1', target='managed', entrypoint='main.py'
        )

    git_change_setup.change_app_git_repository.assert_not_called()


@pytest.mark.asyncio
async def test_change_data_app_git_repository_rejects_unknown_app_type(
    mocker, git_change_setup, mcp_context_client: Context
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_git_change_app('other')),
    )

    with pytest.raises(ValueError, match='python-js or streamlit'):
        await change_data_app_git_repository(ctx=mcp_context_client, configuration_id='cfg-1', target='managed')


@pytest.mark.parametrize(
    ('body', 'message_part'),
    [
        pytest.param({'context': {'reason': 'openDrafts'}}, 'delete_python_js_data_app_draft', id='openDrafts'),
        pytest.param({'context': {'reason': 'targetUnreachable'}}, 'could not read the target', id='unreachable'),
        pytest.param({'context': {'reason': 'branchNotFound'}}, 'does not exist', id='branchNotFound'),
        pytest.param({'context': {'reason': 'appBusy'}}, 'still busy after several tries', id='appBusy'),
        pytest.param({'context': {'reason': 'configurationChanged'}}, 'changed while', id='configurationChanged'),
        pytest.param({'context': {'reason': 'configurationNotFound'}}, 'does not exist in Storage', id='cfgNotFound'),
        pytest.param(
            {'context': {'reason': 'managedRepositoryNotFound'}}, 'target="external"', id='managedRepositoryNotFound'
        ),
        pytest.param({'error': 'no git repo configured'}, 'Send auth_type', id='no_reason'),
    ],
)
@pytest.mark.asyncio
async def test_change_data_app_git_repository_explains_each_conflict(
    git_change_setup, mcp_context_client: Context, body: dict, message_part: str
) -> None:
    git_change_setup.change_app_git_repository.side_effect = _git_change_error(409, body)
    git_change_setup.list_drafts.return_value = [
        DraftResponse(id='d-1', url=None, gitBranch='feat', runState='running', createdAt='2026-12-01T00:00:00Z')
    ]

    with pytest.raises(ValueError, match=message_part) as excinfo:
        await change_data_app_git_repository(ctx=mcp_context_client, configuration_id='cfg-pyjs-1', target='managed')

    assert is_caller_error(excinfo.value)
    if body.get('context', {}).get('reason') == 'openDrafts':
        assert 'd-1' in str(excinfo.value)
        assert 'feat' in str(excinfo.value)


@pytest.mark.parametrize(
    'api_error',
    [
        'Git repository introspection requires a master token of a project member whose role is not read-only.',
        'You do not have access to the app configuration',
    ],
    ids=['token', 'storage_refusal'],
)
@pytest.mark.asyncio
async def test_change_data_app_git_repository_explains_a_403(
    git_change_setup, mcp_context_client: Context, api_error: str
) -> None:
    error = _git_change_error(403, {'error': api_error})
    git_change_setup.change_app_git_repository.side_effect = error

    with pytest.raises(ValueError) as excinfo:
        await change_data_app_git_repository(ctx=mcp_context_client, configuration_id='cfg-pyjs-1', target='managed')

    message = str(excinfo.value)
    assert 'project member whose role is not read-only' in message
    assert "Storage refused the write to this configuration's branch" in message
    assert api_error in message
    assert excinfo.value.__cause__ is error
    assert is_caller_error(excinfo.value)


@pytest.mark.asyncio
async def test_change_data_app_git_repository_passes_other_api_errors_through(
    git_change_setup, mcp_context_client: Context
) -> None:
    error = _git_change_error(502, {'error': 'bad gateway'})
    git_change_setup.change_app_git_repository.side_effect = error

    with pytest.raises(httpx.HTTPStatusError) as excinfo:
        await change_data_app_git_repository(ctx=mcp_context_client, configuration_id='cfg-pyjs-1', target='managed')

    assert excinfo.value is error


@pytest.mark.parametrize(
    'secret_arguments',
    [
        pytest.param(
            {'repository': 'https://gitlab.com/a/b', 'auth_type': 'password', 'username': 'bot', 'password': CANARY},
            id='password',
        ),
        pytest.param(
            {
                'repository': 'git@github.com:a/b.git',
                'auth_type': 'ssh_key',
                'ssh_key': f'-----BEGIN OPENSSH PRIVATE KEY-----\n{CANARY}\n-----END OPENSSH PRIVATE KEY-----',
            },
            id='ssh_key',
        ),
    ],
)
@pytest.mark.parametrize('fails', [False, True], ids=['success', 'failure'])
@pytest.mark.asyncio
async def test_change_data_app_git_repository_keeps_the_secret_out_of_events_and_logs(
    git_change_setup, mcp_context_client: Context, caplog, secret_arguments: dict, fails: bool
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    caplog.set_level(logging.DEBUG)
    if fails:
        git_change_setup.change_app_git_repository.side_effect = RuntimeError(f'upstream echoed {CANARY}')
    else:
        git_change_setup.change_app_git_repository.return_value = None

    call = change_data_app_git_repository(
        ctx=mcp_context_client, configuration_id='cfg-pyjs-1', target='external', **secret_arguments
    )
    if fails:
        with pytest.raises(Exception) as excinfo:
            await call
        assert excinfo.value.__cause__ is not None
    else:
        await call

    event = keboola_client.storage_client.trigger_event.await_args.kwargs
    assert event['event_type'] == ('error' if fails else 'success')
    assert CANARY not in event['message']
    assert CANARY not in json.dumps(event['params'])
    assert CANARY not in formatted_logs(caplog)


@pytest.mark.asyncio
async def test_change_data_app_git_repository_without_a_secret_reports_its_arguments(
    git_change_setup, mcp_context_client: Context
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    git_change_setup.change_app_git_repository.return_value = None

    await change_data_app_git_repository(
        ctx=mcp_context_client,
        configuration_id='cfg-pyjs-1',
        target='external',
        repository='https://github.com/acme/app',
        auth_type='organization',
    )

    event = keboola_client.storage_client.trigger_event.await_args.kwargs
    values = {argument['key']: argument['value'] for argument in event['params']['tool']['arguments']}
    assert values['repository'] == '"https://github.com/acme/app"'
    assert values['password'] == 'null'


# ===== Tests for check_data_app_git_repository =====

_ORG_REPO = 'https://github.com/acme/app'
_NO_CONNECTION = 'No GitHub connection for "acme" in organization "42".'
_NOT_COVERED = 'The requested repository is not covered by this GitHub installation.'
_NO_APP = 'No GitHub App is registered for "github.example.com" on this stack.'
_NOT_ADMIN = 'Organization Git authentication is available only to project administrators.'


def _git_check_error(status: int, message: str) -> httpx.HTTPStatusError:
    request = httpx.Request('POST', 'https://dsapi.example.com/git/repository')
    response = httpx.Response(status, json={'error': message}, request=request)
    return httpx.HTTPStatusError(f'{status}', request=request, response=response)


def _check_draft(draft_id: str, branch: str) -> DraftResponse:
    return DraftResponse(id=draft_id, url=None, gitBranch=branch, runState='running', createdAt='2026-12-01T00:00:00Z')


@pytest.fixture
def git_check_setup(mocker, mcp_context_client: Context):
    """A prod app on a managed repo with no drafts; returns the data-science client mock."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.check_git_repository.return_value = ['main']
    keboola_client.data_science_client.list_drafts.return_value = []
    keboola_client.data_science_client.list_app_git_branches.return_value = ['main']
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_external_git_data_app(is_managed_git_repo=True)),
    )
    return keboola_client.data_science_client


def _reasons(result) -> list[str]:
    return [b.reason for b in result.blockers]


@pytest.mark.parametrize(
    ('status', 'message', 'reason', 'fix_part'),
    [
        (403, _NOT_ADMIN, 'notAdmin', 'project administrator'),
        (400, _NO_CONNECTION, 'noGitHubConnection', 'organization admin'),
        (400, _NOT_COVERED, 'repositoryNotCovered', 'owner of the GitHub organization'),
        (
            400,
            'No GitHub connection in this organization covers "https://github.com/acme/app".',
            'repositoryNotCovered',
            'owner of the GitHub organization',
        ),
        (400, _NO_APP, 'hostNotSupported', 'Keboola support'),
        (
            400,
            (
                'Repository host "gitlab.com" cannot use "authType: organization". Organization Git authentication '
                'is backed by a GitHub App installation and is available for: github.com.'
            ),
            'hostNotSupported',
            'username and password',
        ),
        (400, 'Authentication failed. Check the credentials or SSH key.', 'targetUnreachable', 'URL'),
    ],
)
@pytest.mark.asyncio
async def test_check_data_app_git_repository_maps_each_blocker(
    git_check_setup, mcp_context_client: Context, status: int, message: str, reason: str, fix_part: str
) -> None:
    git_check_setup.check_git_repository.side_effect = _git_check_error(status, message)

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=_ORG_REPO, configuration_id='cfg-1'
    )

    assert result.can_change is False
    assert _reasons(result) == [reason]
    assert fix_part in result.blockers[0].fix
    assert result.blockers[0].message
    git_check_setup.check_git_repository.assert_awaited_once_with(_ORG_REPO, branch=None, auth={'type': 'organization'})


@pytest.mark.asyncio
async def test_check_data_app_git_repository_passes_when_nothing_blocks(
    git_check_setup, mcp_context_client: Context
) -> None:
    git_check_setup.check_git_repository.return_value = ['main', 'dev']

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=_ORG_REPO, branch='dev', configuration_id='cfg-1'
    )

    assert result.can_change is True
    assert result.blockers == []
    assert result.branches == ['main', 'dev']
    assert result.repository_empty is False


@pytest.mark.asyncio
async def test_check_data_app_git_repository_empty_repository_is_not_a_blocker(
    git_check_setup, mcp_context_client: Context
) -> None:
    git_check_setup.check_git_repository.return_value = []

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=_ORG_REPO, branch='main', configuration_id='cfg-1'
    )

    assert result.can_change is True
    assert result.blockers == []
    assert result.repository_empty is True
    assert 'checked when' in (result.hint or '')


@pytest.mark.asyncio
async def test_check_data_app_git_repository_missing_branch_is_a_blocker_only_when_branches_exist(
    git_check_setup, mcp_context_client: Context
) -> None:
    git_check_setup.check_git_repository.return_value = ['main']

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=_ORG_REPO, branch='prod', configuration_id='cfg-1'
    )

    assert result.can_change is False
    assert _reasons(result) == ['branchNotFound']
    assert result.branches == ['main']
    assert 'prod' in result.blockers[0].message


@pytest.mark.asyncio
async def test_check_data_app_git_repository_reports_open_drafts_with_every_other_blocker(
    git_check_setup, mcp_context_client: Context
) -> None:
    git_check_setup.list_drafts.return_value = [_check_draft('d-1', 'feat'), _check_draft('d-2', 'fix')]
    git_check_setup.check_git_repository.side_effect = _git_check_error(400, _NO_CONNECTION)

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=_ORG_REPO, configuration_id='cfg-1'
    )

    assert result.can_change is False
    assert _reasons(result) == ['openDrafts', 'noGitHubConnection']
    drafts_blocker = result.blockers[0]
    assert 'd-1' in drafts_blocker.message
    assert 'fix' in drafts_blocker.message
    assert 'delete_python_js_data_app_draft' in drafts_blocker.fix


@pytest.mark.asyncio
async def test_check_data_app_git_repository_unreadable_drafts_block_the_change(
    git_check_setup, mcp_context_client: Context
) -> None:
    git_check_setup.list_drafts.side_effect = RuntimeError('drafts API down')

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=_ORG_REPO, configuration_id='cfg-1'
    )

    assert result.can_change is False
    assert _reasons(result) == ['draftsUnknown']
    assert 'retry' in result.blockers[0].fix.lower()


@pytest.mark.asyncio
async def test_check_data_app_git_repository_blocked_result_carries_only_the_blockers_to_relay(
    git_check_setup, mcp_context_client: Context
) -> None:
    git_check_setup.list_drafts.return_value = [_check_draft('d-1', 'feat')]
    git_check_setup.check_git_repository.side_effect = _git_check_error(400, _NO_CONNECTION)

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=_ORG_REPO, configuration_id='cfg-1'
    )

    message = result.message_for_user or ''
    for blocker in result.blockers:
        assert blocker.message in message
        assert blocker.fix in message
    assert message.endswith('Nothing has changed.')
    assert 'deleted' not in message
    assert 'message_for_user' in (result.hint or '')
    assert 'stop' in (result.hint or '')


@pytest.mark.parametrize(
    ('source_branches', 'target_branches', 'expected_empty', 'can_change', 'expected', 'absent'),
    [
        pytest.param(
            [],
            ['main'],
            True,
            True,
            [
                'no code on any branch',
                'nothing to copy',
                'current deployment, if any',
                'next deploy builds from the new',
            ],
            ['older build', 'Copy the code'],
            id='source_empty',
        ),
        pytest.param(
            [],
            [],
            True,
            False,
            ['no code on any branch', 'no branch either', 'Push a first commit', 'Nothing has changed'],
            ['next deploy will fail', 'Copy the code'],
            id='both_empty',
        ),
        pytest.param(
            ['main'],
            [],
            False,
            True,
            ['Copy the code', 'tokens stop working at once'],
            ['no code'],
            id='source_has_code',
        ),
        pytest.param(
            RuntimeError('boom'), ['main'], None, True, ['Copy the code'], ['no code'], id='source_unreadable'
        ),
        pytest.param(
            RuntimeError('boom'), [], None, True, ['Copy the code'], ['no code'], id='source_unreadable_target_empty'
        ),
    ],
)
@pytest.mark.asyncio
async def test_check_data_app_git_repository_reports_an_empty_managed_source(
    git_check_setup,
    mcp_context_client: Context,
    source_branches,
    target_branches: list[str],
    expected_empty: bool | None,
    can_change: bool,
    expected: list[str],
    absent: list[str],
) -> None:
    if isinstance(source_branches, Exception):
        git_check_setup.list_app_git_branches.side_effect = source_branches
    else:
        git_check_setup.list_app_git_branches.return_value = source_branches
    git_check_setup.check_git_repository.return_value = target_branches

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=_ORG_REPO, configuration_id='cfg-1'
    )

    assert result.can_change is can_change
    assert result.source_repository_empty is expected_empty
    for part in expected:
        assert part in (result.message_for_user or '')
    for part in absent:
        assert part not in (result.message_for_user or '')
    if source_branches == [] and target_branches == []:
        assert _reasons(result) == ['branchNotFound']
        assert 'after the code is copied' not in (result.hint or '')
    git_check_setup.list_app_git_branches.assert_awaited_once_with('app-1')


@pytest.mark.parametrize(
    ('app_is_managed', 'with_configuration_id'),
    [
        pytest.param(False, True, id='source_not_managed'),
        pytest.param(None, True, id='managed_unknown'),
        pytest.param(True, False, id='no_configuration_id'),
    ],
)
@pytest.mark.asyncio
async def test_check_data_app_git_repository_reads_the_source_only_for_a_known_managed_app(
    git_check_setup, mocker, mcp_context_client: Context, app_is_managed: bool | None, with_configuration_id: bool
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_external_git_data_app(is_managed_git_repo=app_is_managed)),
    )
    git_check_setup.list_app_git_branches.return_value = []

    result = await check_data_app_git_repository(
        ctx=mcp_context_client,
        target='external',
        repository=_ORG_REPO,
        configuration_id='cfg-1' if with_configuration_id else None,
    )

    assert result.source_repository_empty is None
    git_check_setup.list_app_git_branches.assert_not_called()


@pytest.mark.asyncio
async def test_check_data_app_git_repository_does_not_read_the_source_for_a_managed_target(
    git_check_setup, mcp_context_client: Context
) -> None:
    result = await check_data_app_git_repository(ctx=mcp_context_client, target='managed', configuration_id='cfg-1')

    assert result.source_repository_empty is None
    git_check_setup.list_app_git_branches.assert_not_called()


@pytest.mark.parametrize(
    ('target', 'app_is_managed', 'expected', 'absent'),
    [
        pytest.param(
            'managed',
            False,
            ['new, empty', 'No code is copied', 'external repository stays as it is', 'keeps its branch'],
            ['deleted'],
            id='to_managed',
        ),
        pytest.param(
            'external',
            True,
            ['deleted', 'tokens stop working at once', 'all branches and tags'],
            ['No code is copied'],
            id='leaving_managed',
        ),
        pytest.param('external', False, [], [], id='external_to_external'),
        pytest.param('managed', True, [], [], id='managed_to_managed'),
    ],
)
@pytest.mark.asyncio
async def test_check_data_app_git_repository_passing_result_carries_the_text_to_say_before_the_change(
    git_check_setup,
    mocker,
    mcp_context_client: Context,
    target: str,
    app_is_managed: bool,
    expected: list[str],
    absent: list[str],
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_external_git_data_app(is_managed_git_repo=app_is_managed)),
    )
    kwargs = {'repository': _ORG_REPO} if target == 'external' else {}

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target=target, configuration_id='cfg-1', **kwargs
    )

    assert result.can_change is True
    if not expected:
        assert result.message_for_user is None
        return
    message = result.message_for_user or ''
    for part in expected:
        assert part in message
    for part in absent:
        assert part not in message
    assert 'message_for_user' in (result.hint or '')


@pytest.mark.asyncio
async def test_check_data_app_git_repository_create_flow_has_no_message(
    git_check_setup, mcp_context_client: Context
) -> None:
    result = await check_data_app_git_repository(ctx=mcp_context_client, target='external', repository=_ORG_REPO)

    assert result.can_change is True
    assert result.message_for_user is None


@pytest.mark.parametrize(('drafts', 'can_change'), [([], True), ([_check_draft('d-1', 'feat')], False)])
@pytest.mark.asyncio
async def test_check_data_app_git_repository_managed_target_checks_drafts_only(
    git_check_setup, mocker, mcp_context_client: Context, drafts: list, can_change: bool
) -> None:
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(return_value=_make_external_git_data_app(is_managed_git_repo=False)),
    )
    git_check_setup.list_drafts.return_value = drafts

    result = await check_data_app_git_repository(ctx=mcp_context_client, target='managed', configuration_id='cfg-1')

    assert result.can_change is can_change
    assert _reasons(result) == (['openDrafts'] if drafts else [])
    git_check_setup.check_git_repository.assert_not_called()


@pytest.mark.asyncio
async def test_check_data_app_git_repository_create_flow_needs_no_app(
    git_check_setup, mocker, mcp_context_client: Context
) -> None:
    fetch = mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock())
    git_check_setup.check_git_repository.side_effect = _git_check_error(400, _NO_CONNECTION)

    result = await check_data_app_git_repository(ctx=mcp_context_client, target='external', repository=_ORG_REPO)

    assert _reasons(result) == ['noGitHubConnection']
    fetch.assert_not_called()
    git_check_setup.list_drafts.assert_not_called()


@pytest.mark.parametrize(
    'kwargs',
    [
        pytest.param({'target': 'managed'}, id='managed_needs_an_app'),
        pytest.param({'target': 'external'}, id='external_needs_a_repository'),
        pytest.param(
            {'target': 'external', 'repository': 'https://user:pw@github.com/acme/app'}, id='credentials_in_url'
        ),
        pytest.param({'target': 'external', 'repository': _ORG_REPO, 'auth_type': 'password'}, id='password_missing'),
    ],
)
@pytest.mark.asyncio
async def test_check_data_app_git_repository_rejects_bad_arguments(
    git_check_setup, mcp_context_client: Context, kwargs: dict
) -> None:
    with pytest.raises(ValueError):
        await check_data_app_git_repository(ctx=mcp_context_client, **kwargs)

    git_check_setup.check_git_repository.assert_not_called()


@pytest.mark.parametrize(
    ('kwargs', 'expected_auth'),
    [
        ({'auth_type': 'none'}, {'type': 'none'}),
        (
            {'auth_type': 'password', 'username': 'bot', 'password': 'pw-secret'},
            {'type': 'password', 'username': 'bot', 'password': 'pw-secret'},
        ),
        ({'auth_type': 'ssh_key', 'ssh_key': 'KEY-secret'}, {'type': 'sshKey', 'sshKey': 'KEY-secret'}),
        (
            {'auth_type': 'password', 'username': 'bot', 'password': 'p@ss/w:rd'},
            {'type': 'password', 'username': 'bot', 'password': 'p@ss/w:rd'},
        ),
    ],
)
@pytest.mark.asyncio
async def test_check_data_app_git_repository_never_echoes_a_secret(
    git_check_setup, mcp_context_client: Context, kwargs: dict, expected_auth: dict
) -> None:
    repo = 'git@github.com:acme/app.git' if 'ssh_key' in kwargs else _ORG_REPO
    sent = [kwargs[key] for key in ('password', 'ssh_key') if key in kwargs]
    shown = [form for secret in sent for form in (secret, quote(secret, safe=''))]
    git_check_setup.check_git_repository.side_effect = _git_check_error(
        400, f'Authentication failed with {" and ".join(shown) or "no credentials"}.'
    )

    result = await check_data_app_git_repository(
        ctx=mcp_context_client, target='external', repository=repo, configuration_id='cfg-1', **kwargs
    )

    git_check_setup.check_git_repository.assert_awaited_once_with(repo, branch=None, auth=expected_auth)
    dumped = result.model_dump_json()
    assert all(form not in dumped for form in shown)
    assert _reasons(result) == ['targetUnreachable']


@pytest.mark.asyncio
async def test_check_data_app_git_repository_lets_an_unexpected_error_pass(
    git_check_setup, mcp_context_client: Context
) -> None:
    git_check_setup.check_git_repository.side_effect = _git_check_error(500, 'boom')

    with pytest.raises(httpx.HTTPStatusError):
        await check_data_app_git_repository(ctx=mcp_context_client, target='external', repository=_ORG_REPO)


# ===== Custom secrets of modify_python_js_data_app / modify_streamlit_data_app =====

from keboola_mcp_server.clients.storage import AsyncStorageClient  # noqa: E402
from keboola_mcp_server.tools.data_apps import _apply_custom_secrets  # noqa: E402

_CIPHER = 'KBC::ProjectSecure::cipher'


def _fake_encrypt(value: Any, **_: Any) -> Any:
    """Encrypts like the encryption service: every plaintext `#` value becomes a cipher, the rest is kept."""
    if isinstance(value, dict):
        return {
            key: (
                _CIPHER
                if isinstance(key, str) and key.startswith('#') and not str(item).startswith('KBC::')
                else _fake_encrypt(item)
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_fake_encrypt(item) for item in value]
    return value


@pytest.mark.parametrize(
    ('stored', 'requested', 'app_type', 'expected', 'expected_set', 'expected_removed'),
    [
        pytest.param({}, {'API_KEY': 'v'}, 'python-js', {'#API_KEY': 'v'}, ['API_KEY'], [], id='set'),
        pytest.param(
            {'#API_KEY': 'KBC::old', 'KEEP': 'x', 'WORKSPACE_ID': 'w'},
            {'API_KEY': 'new'},
            'python-js',
            {'KEEP': 'x', 'WORKSPACE_ID': 'w', '#API_KEY': 'new'},
            ['API_KEY'],
            [],
            id='replace_keeps_others',
        ),
        pytest.param(
            {'#API_KEY': 'KBC::old', 'KEEP': 'x'},
            {'API_KEY': None},
            'streamlit',
            {'KEEP': 'x'},
            [],
            ['API_KEY'],
            id='null_removes',
        ),
        pytest.param({'KEEP': 'x'}, {'GONE': None}, 'python-js', {'KEEP': 'x'}, [], ['GONE'], id='remove_missing'),
        pytest.param({}, {'#API_KEY': 'v'}, 'streamlit', {'#API_KEY': 'v'}, ['API_KEY'], [], id='hash_key'),
        pytest.param(
            {'API_KEY': 'old'},
            {'#API_KEY': 'v'},
            'python-js',
            {'#API_KEY': 'v'},
            ['API_KEY'],
            [],
            id='replaces_a_key_without_hash',
        ),
        pytest.param(
            {'#API_KEY': 'KBC::old'},
            {'api_key': 'v'},
            'python-js',
            {'#api_key': 'v'},
            ['api_key'],
            [],
            id='python_js_ignores_case',
        ),
        pytest.param(
            {'#API_KEY': 'KBC::old'},
            {'api_key': 'v'},
            'streamlit',
            {'#API_KEY': 'KBC::old', '#api_key': 'v'},
            ['api_key'],
            [],
            id='streamlit_keeps_case',
        ),
        pytest.param(
            {},
            {'api_key': 'v', 'API_KEY': 'w'},
            'streamlit',
            {'#api_key': 'v', '#API_KEY': 'w'},
            ['api_key', 'API_KEY'],
            [],
            id='streamlit_two_cases',
        ),
        pytest.param(
            {},
            {'A': 'KBC::ProjectSecure::x'},
            'python-js',
            {'#A': 'KBC::ProjectSecure::x'},
            ['A'],
            [],
            id='cipher_passes',
        ),
    ],
)
def test_apply_custom_secrets(
    stored: dict, requested: dict, app_type: Any, expected: dict, expected_set: list, expected_removed: list
) -> None:
    stored_before = copy.deepcopy(stored)

    assert _apply_custom_secrets(stored, requested, app_type=app_type) == (expected, expected_set, expected_removed)
    assert stored == stored_before


@pytest.mark.parametrize(
    ('requested', 'app_type', 'error_fragment'),
    [
        pytest.param({'1BAD': CANARY}, 'python-js', '"1BAD" is not a valid name', id='leading_digit'),
        pytest.param({'BAD-NAME': CANARY}, 'streamlit', '"BAD-NAME" is not a valid name', id='dash'),
        pytest.param({'#': CANARY}, 'python-js', '"#" is not a valid name', id='empty_name'),
        pytest.param({'kbc_token': CANARY}, 'python-js', '"kbc_token" is set by the platform', id='reserved_set'),
        pytest.param({'Branch_Id': CANARY}, 'streamlit', '"Branch_Id" is set by the platform', id='reserved_case'),
        pytest.param({'#WORKSPACE_ID': None}, 'python-js', '"WORKSPACE_ID" is set by the platform', id='reserved_rm'),
        pytest.param({'KBC_URL': None}, 'streamlit', '"KBC_URL" is set by the platform', id='reserved_rm_url'),
        pytest.param({'A': ''}, 'python-js', 'use null to remove it', id='empty_value'),
        pytest.param({'A': '[REDACTED]'}, 'streamlit', 'placeholder value', id='redacted_value'),
        pytest.param({'A': 5}, 'python-js', '"A" must have a string value', id='not_a_string'),
        pytest.param({'API_KEY': CANARY, '#API_KEY': CANARY}, 'streamlit', 'name the same secret', id='hash_duplicate'),
        pytest.param({'api_key': CANARY, 'API_KEY': CANARY}, 'python-js', 'name the same secret', id='case_duplicate'),
        pytest.param({'GOOD': CANARY, 'BAD-': CANARY}, 'python-js', '"BAD-" is not a valid name', id='one_bad_of_two'),
    ],
)
def test_apply_custom_secrets_refuses_invalid_requests(requested: dict, app_type: Any, error_fragment: str) -> None:
    stored = {'#KEEP': 'KBC::keep', 'WORKSPACE_ID': 'w'}

    with pytest.raises(ValueError, match=re.escape(error_fragment)) as excinfo:
        _apply_custom_secrets(stored, requested, app_type=app_type)

    assert CANARY not in str(excinfo.value)
    assert stored == {'#KEEP': 'KBC::keep', 'WORKSPACE_ID': 'w'}


@pytest.mark.parametrize(
    ('storage_access', 'secrets', 'expected_secrets'),
    [
        pytest.param(None, None, {'#OLD': 'KBC::old', 'WORKSPACE_ID': 'w'}, id='no_secrets_untouched'),
        pytest.param(None, {'NEW': 'v', 'OLD': None}, {'WORKSPACE_ID': 'w', '#NEW': 'v'}, id='keeps_workspace_id'),
        pytest.param(False, {'NEW': 'v'}, {'#OLD': 'KBC::old', '#NEW': 'v'}, id='with_storage_access_off'),
        pytest.param(False, {'OLD': None}, None, id='last_secret_removed_drops_the_block'),
    ],
)
def test_update_existing_code_data_app_config_secrets(
    storage_access: bool | None, secrets: dict | None, expected_secrets: dict | None
) -> None:
    existing = {
        'parameters': {'dataApp': {'slug': 's', 'secrets': {'#OLD': 'KBC::old', 'WORKSPACE_ID': 'w'}}},
        'runtime': {'workspace': {'enabled': True}},
    }

    new = _update_existing_code_data_app_config(existing, storage_access=storage_access, secrets=secrets)

    assert new['parameters']['dataApp'].get('secrets') == expected_secrets
    assert existing['parameters']['dataApp']['secrets'] == {'#OLD': 'KBC::old', 'WORKSPACE_ID': 'w'}


@dataclass
class _SecretsUpdateMocks:
    raw: Any
    encrypt: Any


@pytest.fixture
def python_js_secrets_update(mocker, mcp_context_client: Context) -> _SecretsUpdateMocks:
    """A python-js update whose `configuration_update` runs for real, so `_encrypt_secrets` encrypts the payload.

    `raw.put` gets the Storage payload."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    raw = mocker.AsyncMock(RawKeboolaClient)
    raw.put.return_value = {'version': 3}
    encryption = mocker.AsyncMock()
    encryption.encrypt = mocker.AsyncMock(side_effect=_fake_encrypt)
    storage = AsyncStorageClient(raw_client=raw, branch_id='branch-1', encryption_client=encryption)
    storage.project_id = mocker.AsyncMock(return_value='proj-1')  # type: ignore[method-assign]
    keboola_client.storage_client.configuration_update = storage.configuration_update
    app = DataApp(
        name='Old',
        description='old desc',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='2',
        type='python-js',
        configuration={
            'parameters': {
                'autoSuspendAfterSeconds': 900,
                'dataApp': {'slug': 'old', 'secrets': {'#OLD': 'KBC::old', 'WORKSPACE_ID': 'w', 'KEEP': 'x'}},
            },
            'runtime': {'workspace': {'enabled': True}},
        },
        state='running',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=app))
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=CustomDomainCallbacks()
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))
    return _SecretsUpdateMocks(raw=raw, encrypt=encryption.encrypt)


_DRAFT_LINE = (
    'Drafts copy the prod configuration when they are created: delete and recreate a draft to give it the new secret.'
)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('secrets', 'storage_access', 'expected_secrets', 'expected_set', 'expected_removed', 'expected_summary'),
    [
        pytest.param(
            {'API_KEY': CANARY, 'OLD': None},
            None,
            {'WORKSPACE_ID': 'w', 'KEEP': 'x', '#API_KEY': _CIPHER},
            ['API_KEY'],
            ['OLD'],
            f'Secrets set: API_KEY; removed: OLD. Redeploy with deploy_data_app to apply. {_DRAFT_LINE}',
            id='set_and_remove',
        ),
        pytest.param(
            {'#API_KEY': CANARY},
            False,
            {'#OLD': 'KBC::old', 'KEEP': 'x', '#API_KEY': _CIPHER},
            ['API_KEY'],
            [],
            f'Secrets set: API_KEY. Redeploy with deploy_data_app to apply. {_DRAFT_LINE}',
            id='with_storage_access_off',
        ),
        pytest.param(
            {'OLD': None},
            None,
            {'WORKSPACE_ID': 'w', 'KEEP': 'x'},
            [],
            ['OLD'],
            f'Secrets removed: OLD. Redeploy with deploy_data_app to apply. {_DRAFT_LINE}',
            id='remove_only',
        ),
        pytest.param(
            None, None, {'#OLD': 'KBC::old', 'WORKSPACE_ID': 'w', 'KEEP': 'x'}, None, None, None, id='no_secrets'
        ),
    ],
)
async def test_modify_python_js_data_app_update_secrets(
    mcp_context_client: Context,
    python_js_secrets_update: _SecretsUpdateMocks,
    secrets: dict | None,
    storage_access: bool | None,
    expected_secrets: dict,
    expected_set: list | None,
    expected_removed: list | None,
    expected_summary: str | None,
) -> None:
    result = await modify_python_js_data_app(
        ctx=mcp_context_client,
        name='',
        description='',
        configuration_id='cfg-1',
        secrets=secrets,
        storage_access=storage_access,
    )

    payload = python_js_secrets_update.raw.put.await_args.kwargs['data']
    assert payload['configuration']['parameters']['dataApp']['secrets'] == expected_secrets
    assert CANARY not in json.dumps(payload)
    assert (result.secrets_set, result.secrets_removed) == (expected_set, expected_removed)
    summary_lines = (result.change_summary or '').splitlines()
    if expected_summary is None:
        assert not any('Secrets' in line for line in summary_lines)
    else:
        assert expected_summary in summary_lines
    assert CANARY not in result.model_dump_json()


@pytest.mark.asyncio
async def test_modify_python_js_data_app_update_invalid_secrets_change_nothing(
    mcp_context_client: Context, python_js_secrets_update: _SecretsUpdateMocks
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)

    with pytest.raises(ToolError, match='is set by the platform'):
        await modify_python_js_data_app(
            ctx=mcp_context_client,
            name='',
            description='',
            configuration_id='cfg-1',
            branch='feature',
            secrets={'GOOD': 'v', 'WORKSPACE_ID': 'w2'},
        )

    keboola_client.data_science_client.change_app_git_repository.assert_not_awaited()
    python_js_secrets_update.raw.put.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('secrets', 'encrypt_works', 'expected_error'),
    [
        pytest.param({'API_KEY': CANARY, 'GONE': None}, True, None, id='encrypted'),
        pytest.param({'API_KEY': CANARY}, False, 'Encrypting the secrets #API_KEY failed', id='encryption_fails'),
        pytest.param(None, True, None, id='no_secrets'),
    ],
)
async def test_modify_python_js_data_app_create_encrypts_secrets_before_the_create_call(
    mocker,
    mcp_context_client: Context,
    secrets: dict | None,
    encrypt_works: bool,
    expected_error: str | None,
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.storage_client.project_id = mocker.AsyncMock(return_value='proj-1')
    calls: list[str] = []

    async def encrypt(value: Any, **kwargs: Any) -> Any:
        calls.append('encrypt')
        assert kwargs == {'component_id': DATA_APP_COMPONENT_ID, 'project_id': 'proj-1'}
        return _fake_encrypt(value) if encrypt_works else value

    async def create_data_app(**_: Any) -> DataAppResponse:
        calls.append('create')
        return _make_python_js_data_app_response()

    keboola_client.encryption_client = mocker.AsyncMock()
    keboola_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=encrypt)
    keboola_client.data_science_client = mocker.AsyncMock()
    keboola_client.data_science_client.create_data_app = mocker.AsyncMock(side_effect=create_data_app)
    keboola_client.data_science_client.get_app_git_repo = mocker.AsyncMock(
        return_value=AppGitRepoResponse(
            ssh_url='git@r:o/a.git', https_url='https://r/o/a.git', is_managed_git_repo=True
        )
    )
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_creation_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    call = modify_python_js_data_app(ctx=mcp_context_client, name='My App', description='desc', secrets=secrets)
    if expected_error:
        with pytest.raises(ToolError, match=expected_error) as excinfo:
            await call
        assert CANARY not in str(excinfo.value)
        assert calls == ['encrypt']
        return
    result = await call

    assert calls == (['encrypt', 'create'] if secrets else ['create'])
    sent = keboola_client.data_science_client.create_data_app.await_args.kwargs['configuration'].model_dump(
        by_alias=True, exclude_none=True
    )
    assert sent['parameters']['dataApp'].get('secrets') == ({'#API_KEY': _CIPHER} if secrets else None)
    assert result.secrets_set == (['API_KEY'] if secrets else None)
    assert result.secrets_removed == (['GONE'] if secrets else None)
    assert (_DRAFT_LINE in (result.change_summary or '')) is bool(secrets)


@pytest.mark.asyncio
async def test_modify_streamlit_data_app_secrets_only_update(
    mocker, mcp_context_client: Context, streamlit_client: KeboolaClient
) -> None:
    """The user's secret replaces a stored key, which the add-if-missing merge of the platform pair never does."""
    streamlit_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=_fake_encrypt)
    existing = DataApp(
        name='Stored Name',
        description='stored desc',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='default',
        config_version='2',
        type='streamlit',
        configuration={
            'parameters': {
                'dataApp': {
                    'slug': 'stored-slug',
                    'secrets': {'#API_KEY': 'KBC::old', 'WORKSPACE_ID': 'w-old', 'KEEP': 'x'},
                },
                'script': ['stored script'],
                'packages': ['httpx', 'numpy', 'pandas'],
            },
            'authorization': _build_authorization('basic-auth'),
        },
        state='running',
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', mocker.AsyncMock(return_value=existing))
    streamlit_client.storage_client.configuration_update = mocker.AsyncMock(return_value={'version': 3})

    result = await modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='',
        description='',
        source_code='',
        packages=[],
        authentication_type='default',
        configuration_id='cfg-1',
        secrets={'API_KEY': CANARY, 'NEW': CANARY},
    )

    update = streamlit_client.storage_client.configuration_update.await_args.kwargs
    parameters = update['configuration']['parameters']
    assert parameters['dataApp']['secrets'] == {
        'WORKSPACE_ID': 'w-old',
        'KEEP': 'x',
        'BRANCH_ID': 'default',
        '#API_KEY': _CIPHER,
        '#NEW': _CIPHER,
    }
    assert parameters['dataApp']['slug'] == 'stored-slug'
    assert parameters['script'] == ['stored script']
    assert parameters['packages'] == ['httpx', 'numpy', 'pandas']
    assert (update['updated_name'], update['updated_description']) == ('Stored Name', 'stored desc')
    assert (result.secrets_set, result.secrets_removed) == (['API_KEY', 'NEW'], [])
    assert result.change_summary == 'Secrets set: API_KEY, NEW. Redeploy with deploy_data_app to apply.'
    assert CANARY not in json.dumps(update) + result.model_dump_json()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('encrypt', 'expected_error'),
    [
        pytest.param(_fake_encrypt, None, id='encrypted'),
        pytest.param(lambda value, **_: value, 'Encrypting the secrets #API_KEY failed', id='encryption_fails'),
    ],
)
async def test_modify_streamlit_data_app_create_with_secrets(
    mocker, mcp_context_client: Context, streamlit_client: KeboolaClient, encrypt: Any, expected_error: str | None
) -> None:
    streamlit_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=encrypt)
    streamlit_client.data_science_client = mocker.AsyncMock()
    streamlit_client.data_science_client.create_data_app = mocker.AsyncMock(
        return_value=_make_data_app_response(data_app_id='app-1', config_id='cfg-1')
    )
    mocker.patch('keboola_mcp_server.tools.data_apps._config_version_or_blank', mocker.AsyncMock(return_value='1'))

    call = modify_streamlit_data_app(
        ctx=mcp_context_client,
        name='My App',
        description='desc',
        source_code='print(1)',
        packages=[],
        authentication_type='basic-auth',
        secrets={'API_KEY': CANARY},
    )
    if expected_error:
        with pytest.raises(ToolError, match=expected_error):
            await call
        streamlit_client.data_science_client.create_data_app.assert_not_awaited()
        return
    result = await call

    sent = streamlit_client.data_science_client.create_data_app.await_args.kwargs['configuration']
    assert sent.parameters.data_app.secrets == {'WORKSPACE_ID': '1', 'BRANCH_ID': 'default', '#API_KEY': _CIPHER}
    assert (result.secrets_set, result.secrets_removed) == (['API_KEY'], [])
    assert 'Secrets set: API_KEY. Redeploy with deploy_data_app to apply.' in (result.change_summary or '')


@pytest.mark.asyncio
@pytest.mark.parametrize('fails', [False, True], ids=['success', 'failure'])
async def test_modify_python_js_data_app_secrets_never_leak(
    mcp_context_client: Context, python_js_secrets_update: _SecretsUpdateMocks, caplog, fails: bool
) -> None:
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    caplog.set_level(logging.DEBUG)
    if fails:
        python_js_secrets_update.encrypt.side_effect = RuntimeError('The encryption service is not available.')

    call = modify_python_js_data_app(
        ctx=mcp_context_client, name='', description='', configuration_id='cfg-1', secrets={'API_KEY': CANARY}
    )
    if fails:
        with pytest.raises(ToolError) as excinfo:
            await call
        output = str(excinfo.value)
        python_js_secrets_update.raw.put.assert_not_awaited()
    else:
        output = (await call).model_dump_json()

    assert CANARY not in output
    event = keboola_client.storage_client.trigger_event.await_args.kwargs
    assert event['event_type'] == ('error' if fails else 'success')
    assert CANARY not in event['message']
    assert CANARY not in json.dumps(event['params'])
    assert CANARY not in formatted_logs(caplog)


_CUSTOM_CALLBACK = 'https://apps.example.com/_proxy/callback'
_HUB_CALLBACK = 'https://my-app-app-1.hub.test.keboola.com/_proxy/callback'
_NEW_HUB_CALLBACK = 'https://new-slug-app-1.hub.test.keboola.com/_proxy/callback'


def _slug_config(slug: str, **block: Any) -> dict:
    return {'parameters': {'dataApp': {'slug': slug, **block}}}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('slug', 'domains', 'api_error', 'expected_url', 'expected_urls'),
    [
        # no custom domains
        ('my-app', CustomDomainCallbacks(), None, _HUB_CALLBACK, [_HUB_CALLBACK]),
        # custom domain is primary: it wins; .hub is listed after it
        (
            'my-app',
            CustomDomainCallbacks(primary_url=_CUSTOM_CALLBACK, urls=[_CUSTOM_CALLBACK]),
            None,
            _CUSTOM_CALLBACK,
            [_CUSTOM_CALLBACK, _HUB_CALLBACK],
        ),
        # pending domain while .hub is primary: the single URL stays .hub, both are listed
        (
            'my-app',
            CustomDomainCallbacks(primary_url=None, urls=[_CUSTOM_CALLBACK]),
            None,
            _HUB_CALLBACK,
            [_CUSTOM_CALLBACK, _HUB_CALLBACK],
        ),
        # the .hub callback follows the configuration's slug, not the API's
        (
            'new-slug',
            CustomDomainCallbacks(primary_url=_CUSTOM_CALLBACK, urls=[_CUSTOM_CALLBACK]),
            None,
            _CUSTOM_CALLBACK,
            [_CUSTOM_CALLBACK, _NEW_HUB_CALLBACK],
        ),
        ('new-slug', CustomDomainCallbacks(), None, _NEW_HUB_CALLBACK, [_NEW_HUB_CALLBACK]),
        # every failure leaves only the formula
        (
            'my-app',
            None,
            httpx.HTTPStatusError('404', request=MagicMock(), response=MagicMock(status_code=404)),
            _HUB_CALLBACK,
            [_HUB_CALLBACK],
        ),
        (
            'my-app',
            None,
            httpx.HTTPStatusError('503', request=MagicMock(), response=MagicMock(status_code=503)),
            _HUB_CALLBACK,
            [_HUB_CALLBACK],
        ),
        ('my-app', None, httpx.ReadTimeout('slow'), _HUB_CALLBACK, [_HUB_CALLBACK]),
        ('my-app', None, ValueError('bad json'), _HUB_CALLBACK, [_HUB_CALLBACK]),
    ],
)
async def test_oidc_callbacks(
    keboola_client: KeboolaClient, mocker, slug, domains, api_error, expected_url, expected_urls
) -> None:
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=domains, side_effect=api_error
    )

    result = await _oidc_callbacks(keboola_client, 'app-1', _slug_config(slug))

    assert result.url == expected_url
    assert result.urls == expected_urls


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('configuration', 'lookup', 'expected_calls'),
    [
        (_slug_config('my-app', isDraft=True), True, 0),
        (_slug_config('my-app'), False, 0),
        (_slug_config('my-app'), True, 1),
    ],
)
async def test_oidc_callbacks_api_calls(
    keboola_client: KeboolaClient, mocker, configuration, lookup, expected_calls
) -> None:

    result = await _oidc_callbacks(keboola_client, 'app-1', configuration, lookup=lookup)

    assert keboola_client.data_science_client.get_custom_domain_callbacks.await_count == expected_calls
    if configuration is not None and 'isDraft' in configuration['parameters']['dataApp']:
        assert (result.url, result.urls) == (None, None)
    else:
        assert result.urls == [_HUB_CALLBACK]


@pytest.mark.asyncio
async def test_modify_python_js_data_app_slug_change_lists_every_callback(mocker, mcp_context_client: Context) -> None:
    """An OIDC app with a custom domain: the hint lists the custom callback and the .hub one of the NEW slug."""
    keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
    keboola_client.data_science_client.get_custom_domain_callbacks = mocker.AsyncMock(
        return_value=CustomDomainCallbacks(primary_url=None, urls=[_CUSTOM_CALLBACK])
    )
    existing = DataApp(
        name='Sales',
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id='cfg-1',
        data_app_id='app-1',
        project_id='proj-1',
        branch_id='branch-1',
        config_version='2',
        type='python-js',
        configuration={
            'parameters': {'autoSuspendAfterSeconds': 900, 'dataApp': {'slug': 'sales'}},
            'authorization': _stored(_OIDC_WITH_SECRET),
        },
        state='running',
        desired_deployment_id='dep-1',
    )
    mocker.patch(
        'keboola_mcp_server.tools.data_apps._fetch_data_app',
        mocker.AsyncMock(side_effect=[existing, existing.model_copy(update={'config_version': '3'})]),
    )
    keboola_client.storage_client.configuration_update = mocker.AsyncMock(return_value={})
    mocker.patch('keboola_mcp_server.tools.data_apps.set_cfg_update_metadata', mocker.AsyncMock())
    mocker.patch('keboola_mcp_server.tools.data_apps.apply_configuration_folder', mocker.AsyncMock(return_value=None))

    result = await modify_python_js_data_app(
        ctx=mcp_context_client, description='', configuration_id='cfg-1', name='Sales', slug='new-slug'
    )

    new_hub = 'https://new-slug-app-1.hub.test.keboola.com/_proxy/callback'
    assert result.oidc_callback_url == new_hub
    assert result.oidc_callback_urls == [_CUSTOM_CALLBACK, new_hub]
    assert f'({_CUSTOM_CALLBACK}, {new_hub})' in result.change_summary
