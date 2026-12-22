from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, call

import httpx
import pytest

from keboola_mcp_server.clients.base import RawKeboolaClient
from keboola_mcp_server.clients.data_science import (
    AppGitAccessTokenResponse,
    AppGitRepoResponse,
    AppPreviewLinkResponse,
    AppRunResponse,
    CodeDataAppConfig,
    CreatedGitCredentialResponse,
    DataScienceClient,
    GitRepositoryChangeResponse,
    RuntimeResponse,
)


@pytest.mark.asyncio
async def test_tail_app_logs_with_lines_calls_get_text_with_lines() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get_text = AsyncMock(return_value='LOGS')  # type: ignore[assignment]

    result = await client.tail_app_logs('app-123', since=None, lines=5)

    assert result == 'LOGS'
    client.get_text.assert_awaited_once_with(endpoint='v2/apps/app-123/logs/tail', params={'lines': 5})


@pytest.mark.asyncio
async def test_tail_app_logs_with_lines_minimum_enforced() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get_text = AsyncMock(return_value='LOGS')  # type: ignore[assignment]

    _ = await client.tail_app_logs('app-123', since=None, lines=0)

    client.get_text.assert_awaited_once_with(endpoint='v2/apps/app-123/logs/tail', params={'lines': 1})


@pytest.mark.asyncio
async def test_tail_app_logs_with_since_calls_get_text_with_since_param() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get_text = AsyncMock(return_value='LOGS')  # type: ignore[assignment]

    since = datetime.now(timezone.utc) - timedelta(days=1)
    result = await client.tail_app_logs('app-xyz', since=since, lines=None)

    assert result == 'LOGS'
    client.get_text.assert_awaited_once_with(
        endpoint='v2/apps/app-xyz/logs/tail', params={'since': since.isoformat(timespec='microseconds')}
    )


@pytest.mark.asyncio
async def test_tail_app_logs_raises_when_both_since_and_lines_provided() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)

    with pytest.raises(ValueError, match='You cannot use both "since" and "lines"'):
        await client.tail_app_logs('app-123', since=datetime.now(timezone.utc), lines=10)


@pytest.mark.asyncio
async def test_tail_app_logs_raises_when_neither_param_provided() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)

    with pytest.raises(ValueError, match='Either "since" or "lines" must be provided.'):
        await client.tail_app_logs('app-123', since=None, lines=None)


# ---------- Tests for python-js / managed-git-repo support ----------


def _code_app_config() -> CodeDataAppConfig:
    return CodeDataAppConfig(
        parameters=CodeDataAppConfig.Parameters(
            auto_suspend_after_seconds=900,
            data_app=CodeDataAppConfig.Parameters.DataApp(slug='my-app'),
        ),
        runtime=CodeDataAppConfig.Runtime(
            image=CodeDataAppConfig.Runtime.Image(version='dev-1.0.0'),
        ),
    )


def _create_app_response(app_id: str = 'app-123', config_id: str = 'cfg-456') -> dict:
    return {
        'id': app_id,
        'projectId': 'p-1',
        'componentId': 'keboola.data-apps',
        'branchId': None,
        'configId': config_id,
        'type': 'python-js',
        'url': None,
        'hasManagedGitRepo': True,
        'production': {'desiredDeploymentId': None, 'actualDeploymentId': None},
        'state': 'notDeployed',
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('app_type', 'use_managed_git_repo', 'expected_extra_payload'),
    [
        ('streamlit', False, {}),
        ('python-js', True, {'useManagedGitRepo': True}),
        # Dev twin path: python-js app with an external-git binding lives inside the configuration
        # body (`parameters.dataApp.git`), not as a top-level request field — so no extra payload
        # keys are expected.
        ('python-js', False, {}),
    ],
)
async def test_create_data_app_passes_type_and_managed_repo_flag(
    app_type: str,
    use_managed_git_repo: bool,
    expected_extra_payload: dict,
) -> None:
    client = DataScienceClient.create('https://api.example.com', token=None, branch_id='br-1')
    client.post = AsyncMock(return_value=_create_app_response())  # type: ignore[assignment]

    config = _code_app_config()
    _ = await client.create_data_app(
        name='Demo',
        description='desc',
        configuration=config,
        app_type=app_type,
        use_managed_git_repo=use_managed_git_repo,
    )

    expected_payload = {
        'branchId': 'br-1',
        'name': 'Demo',
        'type': app_type,
        'description': 'desc',
        'config': config.model_dump(exclude_none=True, by_alias=True),
        **expected_extra_payload,
    }
    client.post.assert_awaited_once_with(endpoint='v2/apps', data=expected_payload)


@pytest.mark.asyncio
async def test_create_data_app_defaults_to_streamlit_without_managed_repo_flag() -> None:
    """Backwards compatibility: a call with no app_type/use_managed_git_repo behaves like before."""
    client = DataScienceClient.create('https://api.example.com', token=None, branch_id='br-1')
    client.post = AsyncMock(return_value=_create_app_response())  # type: ignore[assignment]
    config = _code_app_config()

    _ = await client.create_data_app(name='Demo', description='desc', configuration=config)

    sent = client.post.await_args.kwargs['data']
    assert sent['type'] == 'streamlit'
    assert 'useManagedGitRepo' not in sent


@pytest.mark.asyncio
async def test_deploy_data_app_creates_a_deployment_of_the_config_version() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.post = AsyncMock(  # type: ignore[assignment]
        return_value={'id': 'dep-1', 'configVersion': '42', 'createdAt': '2026-10-26T10:00:00+00:00'}
    )

    deployment = await client.deploy_data_app('app-123', '42')

    client.post.assert_awaited_once_with(endpoint='v2/apps/app-123/deployments', data={'configVersion': '42'})
    assert deployment.id == 'dep-1'
    assert deployment.config_version == '42'


@pytest.mark.asyncio
async def test_deploy_data_app_in_mode_patches_v1() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.patch = AsyncMock(return_value=_create_app_response())  # type: ignore[assignment]

    await client.deploy_data_app_in_mode('app-123', '42', 'dev')

    client.patch.assert_awaited_once_with(
        endpoint='apps/app-123',
        data={'desiredState': 'running', 'restartIfRunning': True, 'configVersion': '42', 'mode': 'dev'},
    )


@pytest.mark.asyncio
async def test_suspend_data_app_posts_to_suspend() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.post = AsyncMock(return_value=_create_app_response() | {'state': 'suspended'})  # type: ignore[assignment]

    await client.suspend_data_app('app-123')

    client.post.assert_awaited_once_with(endpoint='v2/apps/app-123/suspend', data={})


@pytest.mark.asyncio
async def test_get_data_app_parses_the_v2_record() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get = AsyncMock(  # type: ignore[assignment]
        return_value=_create_app_response()
        | {
            'state': 'running',
            'production': {
                'desiredDeploymentId': 'dep-2',
                'actualDeploymentId': 'dep-1',
                'desiredConfigVersion': '3',
                'actualConfigVersion': '2',
                'desiredCreatedAt': '2026-10-27T10:00:00Z',
            },
        }
    )

    app = await client.get_data_app('app-123')

    client.get.assert_awaited_once_with(endpoint='v2/apps/app-123')
    assert app.reported_state == 'starting'
    assert app.production.desired_deployment_id == 'dep-2'
    assert app.production.actual_deployment_id == 'dep-1'
    assert app.production.desired_config_version == '3'
    assert app.production.actual_config_version == '2'
    assert app.production.desired_created_at == datetime(2026, 10, 27, 10, tzinfo=timezone.utc)


@pytest.mark.parametrize('permissions', ['readWrite', 'readOnly'])
@pytest.mark.asyncio
async def test_create_app_git_credential_posts_to_expected_endpoint(permissions: str) -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.post = AsyncMock(  # type: ignore[assignment]
        return_value={
            'id': 'cred-1',
            'type': 'http_token',
            'name': '',
            'permissions': permissions,
            'ownerAdminId': 'admin-1',
            'createdAt': '2026-05-13T00:00:00Z',
            'secret': 'one-time-token-xyz',
        }
    )

    result = await client.create_app_git_credential('app-123', permissions=permissions)

    assert isinstance(result, CreatedGitCredentialResponse)
    assert result.id == 'cred-1'
    assert result.type == 'http_token'
    assert result.permissions == permissions
    assert result.secret == 'one-time-token-xyz'
    client.post.assert_awaited_once_with(
        endpoint='v2/apps/app-123/git-repo/credentials',
        data={'type': 'http_token', 'permissions': permissions},
    )


@pytest.mark.asyncio
async def test_get_app_git_repo_returns_urls() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get = AsyncMock(  # type: ignore[assignment]
        return_value={
            'sshUrl': 'git@managed.repo:org/app.git',
            'httpsUrl': 'https://managed.repo/org/app.git',
            'isManagedGitRepo': True,
        }
    )

    result = await client.get_app_git_repo('app-123')

    assert isinstance(result, AppGitRepoResponse)
    assert result.ssh_url == 'git@managed.repo:org/app.git'
    assert result.https_url == 'https://managed.repo/org/app.git'
    assert result.is_managed_git_repo is True
    client.get.assert_awaited_once_with(endpoint='v2/apps/app-123/git-repo')


@pytest.mark.parametrize(('kwargs', 'permissions'), [({}, 'readWrite'), ({'permissions': 'readOnly'}, 'readOnly')])
@pytest.mark.asyncio
async def test_create_app_git_access_token_posts_the_permissions_and_parses_the_token(
    kwargs: dict, permissions: str
) -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.post = AsyncMock(  # type: ignore[assignment]
        return_value={'username': 'x-access-token', 'token': 'ghs_abc', 'expiresAt': '2026-11-16T10:00:00+00:00'}
    )

    result = await client.create_app_git_access_token('app-123', **kwargs)

    assert result == AppGitAccessTokenResponse(
        username='x-access-token', token='ghs_abc', expires_at='2026-11-16T10:00:00+00:00'
    )
    client.post.assert_awaited_once_with(
        endpoint='v2/apps/app-123/git-repo/access-token', data={'permissions': permissions}
    )


@pytest.mark.parametrize(
    ('kwargs', 'expected_body', 'response', 'expected'),
    [
        pytest.param(
            {'target': 'external', 'repository': 'https://github.com/acme/app', 'auth': {'type': 'organization'}},
            {'target': 'external', 'repository': 'https://github.com/acme/app', 'auth': {'type': 'organization'}},
            {
                'httpsUrl': 'https://github.com/acme/app',
                'sshUrl': None,
                'isManagedGitRepo': False,
                'branch': 'main',
                'authType': 'organization',
                'configVersion': '7',
            },
            GitRepositoryChangeResponse(
                https_url='https://github.com/acme/app',
                ssh_url=None,
                is_managed_git_repo=False,
                branch='main',
                auth_type='organization',
                config_version='7',
            ),
            id='external_with_auth',
        ),
        pytest.param(
            {'target': 'managed', 'branch': 'dev'},
            {'target': 'managed', 'branch': 'dev'},
            {'isManagedGitRepo': True, 'branch': 'dev', 'authType': None, 'configVersion': '8'},
            GitRepositoryChangeResponse(is_managed_git_repo=True, branch='dev', auth_type=None, config_version='8'),
            id='managed_omits_unset_fields',
        ),
        pytest.param({'target': 'managed'}, {'target': 'managed'}, {}, None, id='nothing_changed'),
        pytest.param(
            {'target': 'managed', 'entrypoint': 'app/main.py'},
            {'target': 'managed', 'entrypoint': 'app/main.py'},
            {},
            None,
            id='entrypoint',
        ),
    ],
)
@pytest.mark.asyncio
async def test_change_app_git_repository_posts_the_change_and_maps_204_to_none(
    kwargs: dict, expected_body: dict, response: dict, expected: GitRepositoryChangeResponse | None
) -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.post = AsyncMock(return_value=response)  # type: ignore[assignment]

    result = await client.change_app_git_repository('app-123', **kwargs)

    assert result == expected
    client.post.assert_awaited_once_with(endpoint='v2/apps/app-123/git-repo/change', data=expected_body)


@pytest.mark.parametrize(('payload', 'expected'), [({'supportsAccessToken': True}, True), ({}, False)])
def test_app_git_repo_response_reads_supports_access_token(payload: dict, expected: bool) -> None:
    """An org-auth repo reports `supportsAccessToken`; a response without it (older service) mints no token."""
    response = AppGitRepoResponse.model_validate(
        {'httpsUrl': 'https://github.com/acme/app.git', 'isManagedGitRepo': False, **payload}
    )
    assert response.supports_access_token is expected


def test_app_git_repo_response_missing_managed_flag_defaults_to_none() -> None:
    """Fail-closed: a git-repo response without `isManagedGitRepo` yields None, not False, so
    callers gating on it (branch repoint) refuse rather than assume "external" on spec drift."""
    assert AppGitRepoResponse.model_validate({'httpsUrl': 'https://x/y.git'}).is_managed_git_repo is None


@pytest.mark.asyncio
async def test_list_runtimes_parses_catalog() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get = AsyncMock(  # type: ignore[assignment]
        return_value=[
            {
                'type': 'python-js',
                'description': 'Python 3.13 + Node.js 24',
                'isTypeDefault': False,
                'releaseDate': '2026-09-01T00:00:00+00:00',
                'endOfLifeDate': None,
                'imageName': 'keboola/data-app-python-js',
                'imageTag': '1.7.2_python-3.13_node-24',
            },
            {'type': 'python', 'description': 'Python 3.10', 'isTypeDefault': True, 'imageTag': None},
        ]
    )

    runtimes = await client.list_runtimes()

    client.get.assert_awaited_once_with(endpoint='runtimes')
    assert runtimes[0] == RuntimeResponse(
        type='python-js',
        description='Python 3.13 + Node.js 24',
        is_type_default=False,
        image_tag='1.7.2_python-3.13_node-24',
    )
    assert runtimes[1].image_tag is None


def test_code_data_app_config_serializes_to_expected_shape() -> None:
    """CodeDataAppConfig must match the data-science API payload exactly (aliased keys)."""
    config = _code_app_config()
    payload = config.model_dump(exclude_none=True, by_alias=True)
    assert payload == {
        'parameters': {
            'autoSuspendAfterSeconds': 900,
            'dataApp': {'slug': 'my-app'},
        },
        'runtime': {'image': {'version': 'dev-1.0.0'}},
    }


def test_code_data_app_config_serializes_organization_git_block() -> None:
    """An organization-auth git block keeps `authType` and `private` and carries no credential keys."""
    git = CodeDataAppConfig.Parameters.DataApp.Git(
        repository='https://github.com/acme/app', branch='main', auth_type='organization', private=True
    )
    assert git.model_dump(by_alias=True, exclude_none=True) == {
        'repository': 'https://github.com/acme/app',
        'authType': 'organization',
        'private': True,
        'branch': 'main',
    }
    # A stored block read back from Storage keeps the same shape.
    stored = CodeDataAppConfig.Parameters.DataApp.Git.model_validate(git.model_dump(by_alias=True))
    assert stored == git


@pytest.mark.parametrize(
    'repository',
    [
        'https://github.com/acme/app',
        'https://github.com/acme/app.git',
        'https://github.com/acme/app/',
        'https://GitHub.com/Acme/my_app.v2',
        'https://slsp.ghe.com/acme/app',
    ],
)
def test_organization_git_block_accepts_github_repository(repository: str) -> None:
    git = CodeDataAppConfig.Parameters.DataApp.Git(repository=repository, auth_type='organization')
    assert git.repository == repository


@pytest.mark.parametrize(
    ('git_block', 'error_match'),
    [
        pytest.param({'username': 'kai', '#password': 'secret'}, 'not both', id='password_credentials'),
        pytest.param({'#sshKey': 'key'}, 'not both', id='ssh_key'),
        pytest.param({'repository': 'http://github.com/acme/app'}, 'https:// URL is required', id='http'),
        pytest.param({'repository': 'git@github.com:acme/app.git'}, 'https:// URL is required', id='ssh_url'),
        pytest.param(
            {'repository': 'https://gitlab.com/acme/app'}, 'only available for GitHub repositories', id='gitlab'
        ),
        pytest.param(
            {'repository': 'https://github.com.evil.io/acme/app'},
            'only available for GitHub repositories',
            id='lookalike_host',
        ),
        pytest.param(
            {'repository': 'https://evilgithub.com/acme/app'},
            'only available for GitHub repositories',
            id='github_suffix_host',
        ),
        pytest.param(
            {'repository': 'https://evilghe.com/acme/app'},
            'only available for GitHub repositories',
            id='ghe_suffix_without_dot',
        ),
        pytest.param({'repository': 'https://user:pat@github.com/acme/app'}, 'must not embed credentials', id='creds'),
        pytest.param({'repository': 'https://github.com:8443/acme/app'}, 'port, query or fragment', id='port'),
        pytest.param({'repository': 'https://github.com/acme/app?ref=x'}, 'port, query or fragment', id='query'),
        pytest.param({'repository': 'https://github.com/acme/app#main'}, 'port, query or fragment', id='fragment'),
        pytest.param({'repository': 'https://github.com/acme/app\n'}, 'whitespace', id='trailing_newline'),
        pytest.param({'repository': 'https://github.com/acme'}, 'not a GitHub repository URL', id='owner_only'),
        pytest.param(
            {'repository': 'https://github.com/acme/app/tree/main'}, 'not a GitHub repository URL', id='deep_path'
        ),
        pytest.param({'repository': 'https://github.com/acme/%2e%2e'}, 'not a GitHub repository URL', id='percent'),
        pytest.param({'repository': 'https://github.com/acme/.git'}, 'not a GitHub repository URL', id='bare_suffix'),
        pytest.param({'repository': 'https://github.com/acme/..'}, 'not a GitHub repository URL', id='dot_dot_segment'),
        pytest.param({'repository': 'https://github.com/acme/.'}, 'not a GitHub repository URL', id='dot_segment'),
    ],
)
def test_organization_git_block_rejects_invalid_block(git_block: dict, error_match: str) -> None:
    payload = {'repository': 'https://github.com/acme/app', 'authType': 'organization'} | git_block
    with pytest.raises(ValueError, match=error_match):
        CodeDataAppConfig.Parameters.DataApp.Git.model_validate(payload)


def test_credential_git_block_skips_organization_checks() -> None:
    """A credential-based block (e.g. a draft on a managed repo) is not subject to the GitHub URL rules."""
    git = CodeDataAppConfig.Parameters.DataApp.Git.model_validate(
        {'repository': 'https://managed.repo/org/prod.git', 'username': 'kai', '#password': 'secret'}
    )
    assert git.auth_type is None
    assert git.model_dump(by_alias=True, exclude_none=True) == {
        'repository': 'https://managed.repo/org/prod.git',
        'username': 'kai',
        '#password': 'secret',
    }


@pytest.mark.asyncio
async def test_list_app_runs_gets_expected_endpoint_and_parses_failure_reason() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get = AsyncMock(  # type: ignore[assignment]
        return_value=[
            {
                'id': 'run-2',
                'appId': 'app-123',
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
            },
            {
                'id': 'run-1',
                'appId': 'app-123',
                'state': 'finished',
                'createdAt': '2026-06-12T09:00:00+00:00',
                'startedAt': '2026-06-12T09:00:05+00:00',
                'stoppedAt': '2026-06-12T09:30:00+00:00',
                'startupLogs': 'booting\nready',
                'failureReason': None,
                'mode': 'prod',
            },
            {
                'id': 'run-0',
                'appId': 'app-123',
                'state': None,
                'createdAt': '2026-06-11T09:00:00+00:00',
                'stoppedAt': '2026-06-11T09:30:00+00:00',
            },
        ]
    )

    runs = await client.list_app_runs('app-123', limit=2)

    client.get.assert_awaited_once_with(endpoint='v2/apps/app-123/runs', params={'limit': 2, 'offset': 0})
    assert len(runs) == 3
    assert runs[2].state == 'finished'
    assert all(isinstance(run, AppRunResponse) for run in runs)
    assert runs[0].state == 'failed'
    assert runs[0].started_at is None
    assert runs[0].failure_reason is not None
    assert runs[0].failure_reason.reason == 'ConfigDecryptionFailed'
    assert runs[0].failure_reason.message == 'failed to decrypt key "#API_KEY"'
    assert runs[1].failure_reason is None
    assert runs[1].startup_logs == 'booting\nready'


@pytest.mark.asyncio
async def test_create_app_preview_link_posts_without_body_and_hides_url_in_repr() -> None:
    token = 'SENTINEL-PREVIEW-TOKEN'
    url = f'https://my-app-123.hub.example.com/_proxy/preview#t={token}'
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.post = AsyncMock(  # type: ignore[assignment]
        return_value={'url': url, 'linkExpiresAt': '2026-09-27T10:01:00+00:00'}
    )

    result = await client.create_app_preview_link('app-123')

    assert isinstance(result, AppPreviewLinkResponse)
    assert result.url == url
    assert result.link_expires_at == '2026-09-27T10:01:00+00:00'
    assert token not in repr(result)
    assert token not in str(result)
    client.post.assert_awaited_once_with(endpoint='apps/app-123/preview-link')


@pytest.mark.asyncio
async def test_create_app_preview_link_hides_url_in_validation_error() -> None:
    token = 'SENTINEL-PREVIEW-TOKEN-' + 'x' * 40 + 'TAIL42'
    url = f'https://my-app-123.hub.example.com/_proxy/preview#t={token}'
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.post = AsyncMock(return_value={'url': url})  # type: ignore[assignment]

    with pytest.raises(ValueError) as exc_info:
        await client.create_app_preview_link('app-123')

    assert token not in str(exc_info.value)
    assert token[-6:] not in str(exc_info.value)
    assert 'linkExpiresAt' in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None


def _dsapi_error(status: int, code: int | str | None) -> httpx.HTTPStatusError:
    """Builds the exception exactly as the real client raises it (via `_raise_for_status`)."""
    request = httpx.Request('DELETE', 'https://api.example.com/v2/apps/app-123')
    response = httpx.Response(status, json={'error': 'boom', 'code': code, 'exceptionId': 'exc-1'}, request=request)
    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        RawKeboolaClient._raise_for_status(response)
    return exc_info.value


_DEADLOCK = _dsapi_error(500, 1213)
_LOCK_WAIT_TIMEOUT = _dsapi_error(500, '1205')
_FORBIDDEN = _dsapi_error(403, 403)
_NOT_FOUND = _dsapi_error(404, 404)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('delete_outcomes', 'expected_error', 'expected_sleeps'),
    [
        ([None], None, []),
        ([_DEADLOCK, None], None, [2.0]),
        ([_LOCK_WAIT_TIMEOUT, _DEADLOCK, None], None, [2.0, 5.0]),
        # A 404 on a retry means the failed attempt went through after all.
        ([_DEADLOCK, _NOT_FOUND], None, [2.0]),
        # A 404 on the first attempt is a real "no such app" and is raised as before.
        ([_NOT_FOUND], _NOT_FOUND, []),
        ([_FORBIDDEN], _FORBIDDEN, []),
        ([_DEADLOCK, _FORBIDDEN], _FORBIDDEN, [2.0]),
        ([_DEADLOCK, _DEADLOCK, _LOCK_WAIT_TIMEOUT], _LOCK_WAIT_TIMEOUT, [2.0, 5.0]),
    ],
    ids=[
        'success',
        'deadlock_then_success',
        'two_500s_then_success',
        'deadlock_then_404',
        'first_404_raised',
        'non_500_not_retried',
        'deadlock_then_non_500',
        'retries_exhausted',
    ],
)
async def test_delete_data_app_retries_dsapi_500(
    mocker,
    delete_outcomes: list[httpx.HTTPStatusError | None],
    expected_error: httpx.HTTPStatusError | None,
    expected_sleeps: list[float],
) -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.delete = AsyncMock(side_effect=delete_outcomes)  # type: ignore[assignment]
    sleep = mocker.patch('keboola_mcp_server.clients.data_science.asyncio.sleep', new=AsyncMock())

    if expected_error is None:
        await client.delete_data_app('app-123')
    else:
        with pytest.raises(httpx.HTTPStatusError) as exc_info:
            await client.delete_data_app('app-123')
        assert exc_info.value is expected_error

    assert client.delete.await_args_list == [call(endpoint='v2/apps/app-123')] * len(delete_outcomes)
    assert sleep.await_args_list == [call(delay) for delay in expected_sleeps]


@pytest.mark.asyncio
async def test_draft_endpoints() -> None:
    """Drafts live under `/v2/apps/{appId}/drafts`; create sends only the git branch."""
    draft = {'id': 'd-1', 'url': None, 'gitBranch': 'feat', 'runState': 'neverRun', 'createdAt': 't'}
    client = DataScienceClient.create('https://api.example.com', token=None)
    link = {'url': 'https://draft-d-1.hub.example.com/_proxy/preview#t=x', 'linkExpiresAt': 't'}
    client.post = AsyncMock(side_effect=[draft, link])  # type: ignore[assignment]
    client.get = AsyncMock(side_effect=[[draft], {**draft, 'url': 'https://draft-d-1.hub.example.com'}])  # type: ignore[assignment]
    client.delete = AsyncMock(return_value=None)  # type: ignore[assignment]

    created = await client.create_draft('app-1', 'feat')
    preview = await client.create_draft_preview_link('app-1', 'd-1')
    listed = await client.list_drafts('app-1')
    fetched = await client.get_draft('app-1', 'd-1')
    await client.delete_draft('app-1', 'd-1')

    assert client.post.await_args_list == [
        call(endpoint='v2/apps/app-1/drafts', data={'gitBranch': 'feat'}, retry=False),
        call(endpoint='v2/apps/app-1/drafts/d-1/preview-link'),
    ]
    assert client.get.await_args_list == [
        call(endpoint='v2/apps/app-1/drafts'),
        call(endpoint='v2/apps/app-1/drafts/d-1'),
    ]
    client.delete.assert_awaited_once_with(endpoint='v2/apps/app-1/drafts/d-1')
    assert (created.git_branch, created.run_state, created.url) == ('feat', 'neverRun', None)
    assert [d.id for d in listed] == ['d-1']
    assert fetched.url == 'https://draft-d-1.hub.example.com'
    assert preview.url == link['url']


@pytest.mark.asyncio
async def test_list_app_runs_filters_by_deployment() -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get = AsyncMock(return_value=[])  # type: ignore[assignment]

    await client.list_app_runs('app-1', limit=1, deployment_id='dep-2')

    client.get.assert_awaited_once_with(
        endpoint='v2/apps/app-1/runs', params={'limit': 1, 'offset': 0, 'deploymentId': 'dep-2'}
    )


_C1 = 'https://a.example.com/_proxy/callback'
_C2 = 'https://b.example.com/_proxy/callback'
_HUB = 'https://my-app-1.hub.test.keboola.com/_proxy/callback'


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('response', 'expected_primary', 'expected_urls'),
    [
        # primary first, then the others; the .hub entry never comes from the API
        (
            {
                'enabled': True,
                'primaryDomain': 'b.example.com',
                'items': [{'domain': 'a.example.com'}, {'domain': 'b.example.com'}],
                'authCallbackUrls': [_C1, _C2, _HUB],
            },
            _C2,
            [_C2, _C1],
        ),
        # a pending domain while .hub is primary
        (
            {
                'enabled': True,
                'primaryDomain': None,
                'items': [{'domain': 'a.example.com'}],
                'authCallbackUrls': [_C1, _HUB],
            },
            None,
            [_C1],
        ),
        # the .hub entry was dropped by the API
        (
            {
                'enabled': True,
                'primaryDomain': 'a.example.com',
                'items': [{'domain': 'a.example.com'}],
                'authCallbackUrls': [_C1],
            },
            _C1,
            [_C1],
        ),
        # callback path of the primary comes from the API
        (
            {
                'enabled': True,
                'primaryDomain': 'a.example.com',
                'items': [{'domain': 'a.example.com'}],
                'authCallbackUrls': ['https://a.example.com/other/callback'],
            },
            'https://a.example.com/other/callback',
            ['https://a.example.com/other/callback'],
        ),
        # primary without a listed URL
        ({'enabled': True, 'primaryDomain': 'a.example.com', 'items': [], 'authCallbackUrls': []}, _C1, [_C1]),
        # stack switched off: the rows exist but do not serve
        (
            {
                'enabled': False,
                'primaryDomain': 'a.example.com',
                'items': [{'domain': 'a.example.com'}],
                'authCallbackUrls': [_C1, _HUB],
            },
            None,
            [],
        ),
        ({'authCallbackUrls': [_C1]}, None, []),
        ({'enabled': True, 'authCallbackUrls': 'oops', 'items': 3}, None, []),
        ({'enabled': True, 'items': [{'domain': 'a.example.com'}, 5], 'authCallbackUrls': [_C1, 3, '']}, None, [_C1]),
        ([], None, []),
    ],
)
async def test_get_custom_domain_callbacks(response, expected_primary, expected_urls) -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get = AsyncMock(return_value=response)  # type: ignore[assignment]

    result = await client.get_custom_domain_callbacks('app-123')

    assert result.primary_url == expected_primary
    assert result.urls == expected_urls
    kwargs = client.get.await_args.kwargs
    assert kwargs['endpoint'] == 'v2/apps/app-123/custom-domains'
    assert kwargs['retry'] is False
    assert kwargs['soft_errors'] is True
    assert kwargs['timeout'].read == 5.0


@pytest.mark.parametrize(
    ('auth', 'branch', 'expected_body'),
    [
        ({'type': 'organization'}, None, {'repository': 'https://github.com/acme/app', 'authType': 'organization'}),
        (
            {'type': 'password', 'username': 'bot', 'password': 'pw'},
            'dev',
            {'repository': 'https://github.com/acme/app', 'branch': 'dev', 'username': 'bot', 'password': 'pw'},
        ),
        ({'type': 'sshKey', 'sshKey': 'KEY'}, None, {'repository': 'https://github.com/acme/app', 'sshKey': 'KEY'}),
        ({'type': 'none'}, None, {'repository': 'https://github.com/acme/app'}),
    ],
)
@pytest.mark.asyncio
async def test_check_git_repository_posts_the_probe_and_lists_branch_names(
    auth: dict, branch: str | None, expected_body: dict
) -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.post = AsyncMock(  # type: ignore[assignment]
        return_value={'repository': {'url': 'https://github.com/acme/app', 'branches': [{'branch': 'main'}]}}
    )

    result = await client.check_git_repository('https://github.com/acme/app', branch=branch, auth=auth)

    assert result == ['main']
    client.post.assert_awaited_once_with(endpoint='git/repository', data=expected_body)


@pytest.mark.parametrize(
    ('response', 'expected'),
    [
        ({'defaultBranch': 'main', 'branches': [{'name': 'main'}, {'name': 'dev'}]}, ['main', 'dev']),
        ({'defaultBranch': 'main', 'branches': []}, []),
    ],
)
@pytest.mark.asyncio
async def test_list_app_git_branches_reads_the_branch_names(response: dict, expected: list[str]) -> None:
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get = AsyncMock(return_value=response)  # type: ignore[assignment]

    result = await client.list_app_git_branches('app-1')

    assert result == expected
    client.get.assert_awaited_once_with(endpoint='v2/apps/app-1/git-repo/branches')


@pytest.mark.parametrize('response', [{}, {'defaultBranch': 'main'}, {'branches': None}, {'branches': {}}, [], 'oops'])
@pytest.mark.asyncio
async def test_list_app_git_branches_refuses_an_unexpected_response(response: object) -> None:
    """A response without a branch list must not read as an empty repository."""
    client = DataScienceClient.create('https://api.example.com', token=None)
    client.get = AsyncMock(return_value=response)  # type: ignore[assignment]

    with pytest.raises(ValueError, match='branches'):
        await client.list_app_git_branches('app-1')
