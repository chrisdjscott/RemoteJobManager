"""
Globus Auth login and token storage for RJM, built on globus-sdk.

Replaces the parts of fair-research-login that RJM used (which does not work
with globus-sdk 4). Tokens are stored in the same JSON format as
fair-research-login's JSONTokenStorage (a dict of token groups keyed by
resource server), so existing token files continue to work.

"""
import json
import logging
import os
import stat
import threading
import time

import globus_sdk
from globus_sdk.gare import GlobusAuthorizationParameters
from globus_sdk.login_flows import (
    CommandLineLoginFlowManager,
    LocalServerEnvironmentalLoginError,
    LocalServerLoginFlowManager,
)


logger = logging.getLogger(__name__)

# keys stored for each token group (same as fair-research-login)
TOKEN_GROUP_KEYS = ("scope", "access_token", "refresh_token", "token_type",
                    "expires_at_seconds", "resource_server")


class LoginError(Exception):
    """Raised when tokens cannot be loaded or obtained"""


def scope_strings(scopes):
    """Return a list of scope strings (accepts strings or globus_sdk Scope objects)"""
    if scopes is None:
        return []
    if isinstance(scopes, (str, globus_sdk.Scope)):
        scopes = [scopes]
    out = []
    for scope in scopes:
        out.extend(str(scope).split())
    return out


class JSONTokenStorage:
    """Store token groups (keyed by resource server) in a JSON file readable only by the user"""
    def __init__(self, filename):
        self.filename = filename
        self._lock = threading.Lock()

    def read_tokens(self):
        with self._lock:
            if not os.path.exists(self.filename):
                return {}
            with open(self.filename) as fh:
                content = fh.read()
            return json.loads(content) if content.strip() else {}

    def write_tokens(self, tokens):
        with self._lock:
            # create the file with user-only permissions before writing tokens to it
            fd = os.open(self.filename, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, stat.S_IRUSR | stat.S_IWUSR)
            with os.fdopen(fd, "w") as fh:
                json.dump(tokens, fh, indent=2)

    def update_tokens(self, new_tokens):
        """Merge token groups into the stored tokens"""
        tokens = self.read_tokens()
        tokens.update(new_tokens)
        self.write_tokens(tokens)

    def clear_tokens(self):
        with self._lock:
            if os.path.exists(self.filename):
                os.remove(self.filename)


def _clean_token_group(token_group):
    """Keep only the stored keys and normalise types"""
    group = {key: token_group.get(key) for key in TOKEN_GROUP_KEYS}
    group["token_type"] = group["token_type"] or "Bearer"
    group["refresh_token"] = group["refresh_token"] or None
    group["expires_at_seconds"] = int(group["expires_at_seconds"])
    return group


def _is_expired(token_group):
    return time.time() >= token_group["expires_at_seconds"]


class NativeClient:
    """
    Minimal Globus native app client with token storage.

    Provides the subset of fair_research_login.NativeClient used by RJM:
    login(), get_authorizers() and get_authorizers_by_scope().

    """
    def __init__(self, client_id, token_storage, app_name="RemoteJobManager"):
        self.app_name = app_name
        self.client = globus_sdk.NativeAppAuthClient(client_id=client_id, app_name=app_name)
        self.token_storage = token_storage

    def login(self, requested_scopes, refresh_tokens=True, query_params=None, force=False):
        """
        Return tokens covering the requested scopes, keyed by resource server.

        Saved tokens are used (and refreshed if expired) when they cover all
        the requested scopes. Otherwise an interactive login is run: in a
        browser with a local redirect server if possible, otherwise by pasting
        an authorisation code into the terminal.

        query_params are added to the Globus Auth authorise URL, for example
        {"session_required_single_domain": "example.org"}.

        """
        requested_scopes = scope_strings(requested_scopes)
        if not force:
            try:
                return self.load_tokens(requested_scopes)
            except LoginError as exc:
                logger.debug(f"Saved tokens not usable, logging in: {exc}")

        auth_params = self._auth_parameters(requested_scopes, query_params)
        grant_name = f"{self.app_name} Login"
        try:
            manager = LocalServerLoginFlowManager(
                self.client, request_refresh_tokens=refresh_tokens, native_prefill_named_grant=grant_name,
            )
            response = manager.run_login_flow(auth_params)
        except LocalServerEnvironmentalLoginError as exc:
            logger.debug(f"Local server login not available ({exc}), using command line login")
            manager = CommandLineLoginFlowManager(
                self.client, request_refresh_tokens=refresh_tokens, native_prefill_named_grant=grant_name,
            )
            response = manager.run_login_flow(auth_params)

        tokens = {rs: _clean_token_group(group) for rs, group in response.by_resource_server.items()}
        self.token_storage.update_tokens(tokens)

        return tokens

    @staticmethod
    def _auth_parameters(requested_scopes, query_params):
        """Build the authorisation parameters, including any extra query params for the authorise URL"""
        query_params = dict(query_params or {})
        domain = query_params.pop("session_required_single_domain", None)
        if isinstance(domain, str):
            domain = [domain]

        return GlobusAuthorizationParameters(
            required_scopes=requested_scopes,
            session_required_single_domain=domain,
            extra=query_params or None,
        )

    def load_tokens(self, requested_scopes=None):
        """
        Load saved tokens keyed by resource server, refreshing expired ones.

        If requested_scopes is given, only token groups containing one of those
        scopes are returned and all the requested scopes must be present.
        Raises LoginError if the tokens cannot be used.

        """
        try:
            tokens = {rs: _clean_token_group(group) for rs, group in self.token_storage.read_tokens().items()}
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise LoginError(f"Could not read saved tokens: {exc!r}")
        if not tokens:
            raise LoginError("No saved tokens")

        requested_scopes = set(scope_strings(requested_scopes))
        if requested_scopes:
            tokens = {rs: group for rs, group in tokens.items()
                      if requested_scopes.intersection(group["scope"].split())}
            loaded_scopes = {scope for group in tokens.values() for scope in group["scope"].split()}
            missing = requested_scopes - loaded_scopes
            if missing:
                raise LoginError(f"Saved tokens are missing scopes: {sorted(missing)}")

        expired = {rs: group for rs, group in tokens.items() if _is_expired(group)}
        if expired:
            not_refreshable = [rs for rs, group in expired.items() if not group["refresh_token"]]
            if not_refreshable:
                raise LoginError(f"Tokens expired and cannot be refreshed: {not_refreshable}")
            refreshed = self._refresh_tokens(expired)
            self.token_storage.update_tokens(refreshed)
            tokens.update(refreshed)

        return tokens

    def _refresh_tokens(self, tokens):
        """Refresh the given token groups using their refresh tokens"""
        refreshed = {}
        for rs, group in tokens.items():
            logger.debug(f"Refreshing tokens for {rs}")
            try:
                response = self.client.oauth2_refresh_token(group["refresh_token"])
            except globus_sdk.AuthAPIError as exc:
                raise LoginError(f"Refreshing tokens for {rs} failed: {exc}")
            for new_rs, new_group in response.by_resource_server.items():
                new_group = _clean_token_group(new_group)
                if not new_group["refresh_token"]:
                    new_group["refresh_token"] = group["refresh_token"]
                refreshed[new_rs] = new_group

        return refreshed

    def _on_refresh(self, token_response):
        """Save tokens refreshed by an authoriser"""
        self.token_storage.update_tokens(
            {rs: _clean_token_group(group) for rs, group in token_response.by_resource_server.items()}
        )

    def get_authorizer(self, token_group):
        """Return an authoriser for a token group"""
        if token_group.get("refresh_token"):
            return globus_sdk.RefreshTokenAuthorizer(
                token_group["refresh_token"],
                self.client,
                access_token=token_group["access_token"],
                expires_at=token_group["expires_at_seconds"],
                on_refresh=self._on_refresh,
            )
        return globus_sdk.AccessTokenAuthorizer(token_group["access_token"])

    def get_authorizers(self, requested_scopes=None):
        """Return authorisers keyed by resource server"""
        tokens = self.load_tokens(requested_scopes)
        return {rs: self.get_authorizer(group) for rs, group in tokens.items()}

    def get_authorizers_by_scope(self, requested_scopes=None):
        """Return authorisers keyed by scope string"""
        tokens = self.load_tokens(requested_scopes)
        authorisers = {}
        for group in tokens.values():
            authoriser = self.get_authorizer(group)
            for scope in group["scope"].split():
                authorisers[scope] = authoriser

        return authorisers
