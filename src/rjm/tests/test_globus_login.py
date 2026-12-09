import json
import os
import stat
import sys
import time

import globus_sdk
import pytest
from globus_sdk.scopes import ComputeScopes

from rjm import globus_login


TRANSFER_SCOPE = "urn:globus:auth:scope:transfer.api.globus.org:all"


def make_group(rs, scope, expires_in=3600, refresh_token="rt"):
    return {
        "scope": scope,
        "access_token": f"at-{rs}",
        "refresh_token": refresh_token,
        "token_type": "Bearer",
        "expires_at_seconds": int(time.time()) + expires_in,
        "resource_server": rs,
    }


@pytest.fixture
def token_file(tmp_path):
    return str(tmp_path / "tokens.json")


@pytest.fixture
def cli(token_file):
    return globus_login.NativeClient(
        client_id="b7f9ff16-4094-4d2a-8183-6dfd9362096a",
        token_storage=globus_login.JSONTokenStorage(token_file),
    )


def write_tokens(token_file, groups):
    with open(token_file, "w") as fh:
        json.dump({g["resource_server"]: g for g in groups}, fh)


def test_scope_strings():
    assert globus_login.scope_strings(None) == []
    assert globus_login.scope_strings("openid email") == ["openid", "email"]
    assert globus_login.scope_strings([ComputeScopes.all, "openid"]) == [str(ComputeScopes.all), "openid"]


def test_storage_round_trip(token_file):
    storage = globus_login.JSONTokenStorage(token_file)
    assert storage.read_tokens() == {}
    storage.write_tokens({"a": 1})
    storage.update_tokens({"b": 2})
    assert storage.read_tokens() == {"a": 1, "b": 2}
    if sys.platform != "win32":
        assert stat.S_IMODE(os.stat(token_file).st_mode) == 0o600
    storage.clear_tokens()
    assert not os.path.exists(token_file)


def test_load_tokens_filters_by_scope(cli, token_file):
    write_tokens(token_file, [
        make_group("transfer.api.globus.org", TRANSFER_SCOPE),
        make_group("funcx_service", str(ComputeScopes.all)),
    ])

    tokens = cli.load_tokens([TRANSFER_SCOPE])

    assert list(tokens) == ["transfer.api.globus.org"]


def test_load_tokens_missing_scope(cli, token_file):
    write_tokens(token_file, [make_group("transfer.api.globus.org", TRANSFER_SCOPE)])

    with pytest.raises(globus_login.LoginError, match="missing scopes"):
        cli.load_tokens([TRANSFER_SCOPE, str(ComputeScopes.all)])


def test_load_tokens_no_file(cli):
    with pytest.raises(globus_login.LoginError, match="No saved tokens"):
        cli.load_tokens([TRANSFER_SCOPE])


def test_load_tokens_refreshes_expired(cli, token_file, mocker):
    write_tokens(token_file, [make_group("transfer.api.globus.org", TRANSFER_SCOPE, expires_in=-10)])
    new_group = make_group("transfer.api.globus.org", TRANSFER_SCOPE, refresh_token=None)
    new_group["access_token"] = "new-at"
    response = mocker.Mock(by_resource_server={"transfer.api.globus.org": new_group})
    refresh = mocker.patch.object(cli.client, "oauth2_refresh_token", return_value=response)

    tokens = cli.load_tokens([TRANSFER_SCOPE])

    refresh.assert_called_once_with("rt")
    assert tokens["transfer.api.globus.org"]["access_token"] == "new-at"
    saved = globus_login.JSONTokenStorage(token_file).read_tokens()["transfer.api.globus.org"]
    assert saved["access_token"] == "new-at"
    assert saved["refresh_token"] == "rt"


def test_load_tokens_expired_not_refreshable(cli, token_file):
    write_tokens(token_file, [make_group("transfer.api.globus.org", TRANSFER_SCOPE, expires_in=-10, refresh_token=None)])

    with pytest.raises(globus_login.LoginError, match="cannot be refreshed"):
        cli.load_tokens([TRANSFER_SCOPE])


def test_get_authorizers(cli, token_file):
    write_tokens(token_file, [
        make_group("transfer.api.globus.org", TRANSFER_SCOPE),
        make_group("funcx_service", str(ComputeScopes.all), refresh_token=None),
    ])

    by_rs = cli.get_authorizers([TRANSFER_SCOPE, ComputeScopes.all])
    by_scope = cli.get_authorizers_by_scope([TRANSFER_SCOPE, ComputeScopes.all])

    assert isinstance(by_rs["transfer.api.globus.org"], globus_sdk.RefreshTokenAuthorizer)
    assert isinstance(by_rs["funcx_service"], globus_sdk.AccessTokenAuthorizer)
    assert set(by_scope) == {TRANSFER_SCOPE, str(ComputeScopes.all)}


def test_login_uses_saved_tokens(cli, token_file, mocker):
    write_tokens(token_file, [make_group("transfer.api.globus.org", TRANSFER_SCOPE)])
    flow = mocker.patch("rjm.globus_login.LocalServerLoginFlowManager")

    tokens = cli.login(requested_scopes=[TRANSFER_SCOPE])

    flow.assert_not_called()
    assert "transfer.api.globus.org" in tokens


def test_login_runs_flow_and_saves(cli, token_file, mocker):
    write_tokens(token_file, [make_group("funcx_service", str(ComputeScopes.all))])
    group = make_group("transfer.api.globus.org", TRANSFER_SCOPE)
    flow = mocker.patch("rjm.globus_login.LocalServerLoginFlowManager")
    flow.return_value.run_login_flow.return_value = mocker.Mock(by_resource_server={"transfer.api.globus.org": group})

    cli.login(requested_scopes=[TRANSFER_SCOPE], query_params={"session_required_single_domain": "iam.nesi.org.nz"})

    params = flow.return_value.run_login_flow.call_args.args[0]
    assert params.required_scopes == [TRANSFER_SCOPE]
    assert params.session_required_single_domain == ["iam.nesi.org.nz"]
    saved = globus_login.JSONTokenStorage(token_file).read_tokens()
    assert set(saved) == {"funcx_service", "transfer.api.globus.org"}


def test_login_falls_back_to_command_line(cli, mocker):
    group = make_group("transfer.api.globus.org", TRANSFER_SCOPE)
    local = mocker.patch("rjm.globus_login.LocalServerLoginFlowManager")
    local.return_value.run_login_flow.side_effect = globus_login.LocalServerEnvironmentalLoginError("remote session")
    command_line = mocker.patch("rjm.globus_login.CommandLineLoginFlowManager")
    command_line.return_value.run_login_flow.return_value = mocker.Mock(by_resource_server={"transfer.api.globus.org": group})

    tokens = cli.login(requested_scopes=[TRANSFER_SCOPE])

    command_line.return_value.run_login_flow.assert_called_once()
    assert "transfer.api.globus.org" in tokens
