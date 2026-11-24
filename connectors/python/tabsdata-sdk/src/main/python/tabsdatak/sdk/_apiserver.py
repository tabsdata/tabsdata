#
# Copyright 2026 Tabsdata Inc.
#

"""Low-level HTTP client + auth/refresh wrapper around the tabsdata
apiserver. The high-level user-facing SDK in
:mod:`tabsdatak.sdk.tabsdata_server` wraps this with friendlier method
names; consumers normally don't talk to ``APIServer`` directly."""

import logging
import math
import os
import time
from contextlib import contextmanager, nullcontext
from email.utils import parsedate_to_datetime
from functools import cache
from http import HTTPStatus
from importlib.metadata import PackageNotFoundError, version as package_version
from typing import List
from urllib.parse import quote, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3 import Retry

from tabsdatak.common._constants import tabsdata_directory
from tabsdatak.sdk import _credentials

DEFAULT_APISERVER_PORT = "2457"
HTTP_PROTOCOL = "http://"
HTTPS_PROTOCOL = "https://"
PORT_SEPARATOR = ":"

BASE_API_URL_V1 = "/api/v1"
BASE_API_URL = BASE_API_URL_V1

VERSION_HEADER = "X-Td-Version"


DEFAULT_TABSDATA_DIRECTORY = tabsdata_directory()
DEFAULT_TABSDATA_CERTIFICATE_FOLDER = os.path.join(
    DEFAULT_TABSDATA_DIRECTORY, "client", "https"
)


CONNECTION_TIMEOUT = 60 * 5
READ_TIMEOUT = 60 * 5
MIN_CONNECTIONS = 2
MAX_CONNECTIONS = 8
REFRESH_BUFFER_IN_SECONDS = 300  # 5 minutes
AUTH_RETRY_SECONDS = 30.0
REFRESH_LOCK_SECONDS = 30.0


DEFAULT_LIST_ENDPOINT_PARAMETERS = [
    "len",
    "filter",
    "order_by",
    "pagination_id",
    "next",
]

logger = logging.getLogger(__name__)


@cache
def client_version() -> str | None:
    try:
        return package_version("tabsdata-sdk")
    except PackageNotFoundError:
        return None


def _path_segment(value) -> str:
    """``value`` as one URL path segment: a name such as ``../users`` must
    not reach another route."""
    return quote(str(value), safe="")


HTTP_ATTEMPTS = 12


def configure_request_connection_pool(
    connect_attempts: int = HTTP_ATTEMPTS, retry_attempts: int | None = None
):
    """The sessions for requests: a refused connection is retried
    ``connect_attempts`` times, and a busy or failing server ``retry_attempts``
    times, without retrying a read that timed out; with no ``retry_attempts``,
    for minutes, as many concurrent clients need."""
    http_retries_delay = 5
    http_attempts = HTTP_ATTEMPTS if retry_attempts is None else retry_attempts
    read_attempts = HTTP_ATTEMPTS if retry_attempts is None else 0
    # A busy server stays busy while its writes keep conflicting, which under
    # many concurrent clients lasts minutes: five, at the same pace.
    http_busy_attempts = 60 if retry_attempts is None else retry_attempts

    honors_retry_after = retry_attempts is None

    class ConstantWaitRetry(Retry):
        """Retries at a steady pace, or after the server's ``Retry-After``
        when retries are not capped: a capped caller gets the ``Retry-After``
        of the last answer in its error instead."""

        def sleep(self, response=None):
            after = None
            if honors_retry_after and response is not None:
                after = self.get_retry_after(response)
            time.sleep(http_retries_delay if after is None else after)

    # A 503 means the server applied nothing: it was too busy to run the
    # request, so any request may be repeated after one.
    default_retry_strategy = ConstantWaitRetry(
        total=max(http_busy_attempts, connect_attempts),
        connect=connect_attempts,
        read=0,
        redirect=http_attempts,
        status=http_busy_attempts,
        other=0,
        allowed_methods=None,
        status_forcelist={503},
        raise_on_status=False,
        raise_on_redirect=False,
        respect_retry_after_header=False,
    )

    get_retry_strategy = ConstantWaitRetry(
        total=max(http_attempts, connect_attempts),
        connect=connect_attempts,
        read=read_attempts,
        redirect=http_attempts,
        status=http_attempts,
        other=http_attempts,
        allowed_methods={"GET"},
        status_forcelist=range(500, 600),
        raise_on_status=False,
        raise_on_redirect=False,
    )

    default_retry_adapter = HTTPAdapter(
        max_retries=default_retry_strategy,
        pool_connections=MIN_CONNECTIONS,
        pool_maxsize=MAX_CONNECTIONS,
        pool_block=True,
    )

    get_retry_adapter = HTTPAdapter(
        max_retries=get_retry_strategy,
        pool_connections=MIN_CONNECTIONS,
        pool_maxsize=MAX_CONNECTIONS,
        pool_block=True,
    )

    default_session = requests.Session()
    default_session.mount("http://", default_retry_adapter)
    default_session.mount("https://", default_retry_adapter)

    get_session = requests.Session()
    get_session.mount("http://", get_retry_adapter)
    get_session.mount("https://", get_retry_adapter)

    return default_session, get_session


@cache
def _http_sessions(
    connect_attempts: int, retry_attempts: int | None = None
) -> tuple[requests.Session, requests.Session]:
    return configure_request_connection_pool(connect_attempts, retry_attempts)


DEFAULT_HTTP_SESSION, GET_HTTP_SESSION = _http_sessions(HTTP_ATTEMPTS, None)


def _obtain_certificate_file_path(url: str) -> str:
    try:
        parsed_url = urlparse(url)
        if parsed_url.port is None:
            port = DEFAULT_APISERVER_PORT
        else:
            port = str(parsed_url.port)
        file_name = (
            f"{parsed_url.hostname.replace('.', '_')}_{port.replace('.', '_')}_cert.pem"
        )
        full_path = os.path.join(DEFAULT_TABSDATA_CERTIFICATE_FOLDER, file_name)
        return full_path
    except (AttributeError, TypeError, ValueError) as e:
        raise ValueError(
            f"Invalid URL '{url}' for obtaining certificate file path. Please ensure "
            f"that it is a valid URL, with a hostname and a port: {e}"
        )


# The id the server logs a request under, the failure's cause included.
REQUEST_ID_HEADER = "x-request-id"


class APIServerError(Exception):
    def __init__(
        self,
        dictionary,
        status: int | None = None,
        retry_after: float | None = None,
        server_version: str | None = None,
        request_id: str | None = None,
    ):
        if not isinstance(dictionary, dict):
            dictionary = {"error_description": str(dictionary)}
        self.code = dictionary.get("code")
        self.error = dictionary.get("error")
        self.error_description = dictionary.get("error_description")
        self.status = status
        self.retry_after = retry_after
        self.server_version = server_version
        self.request_id = request_id
        super().__init__(
            self.error_description if self.error_description else "Unknown error"
        )

    @classmethod
    def from_response(cls, response: requests.Response) -> "APIServerError":
        try:
            detail = response.json()
        except ValueError:
            detail = response.text
        return cls(
            detail,
            status=response.status_code,
            retry_after=_retry_after_seconds(response.headers.get("Retry-After")),
            server_version=response.headers.get(VERSION_HEADER),
            request_id=response.headers.get(REQUEST_ID_HEADER),
        )


def _retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        pass
    else:
        return max(0.0, seconds) if math.isfinite(seconds) else None
    try:
        return max(0.0, parsedate_to_datetime(value).timestamp() - time.time())
    except (TypeError, ValueError):
        return None


class NotFound(LookupError):
    """An object the call names does not exist."""


class NoProjectSelectedError(Exception):
    """Raised when a project-scoped call has no active project.

    Name-keyed resources (collections, functions, tables, groups, ...) live
    under ``/projects/{project}/...``. The active project rides on the
    connection, set from the pinned project or a command's ``--proj``
    override; when neither is present there is no project to target.
    """

    def __init__(self):
        super().__init__(
            "No project selected. Pass '--proj <name>' to the command, or pin "
            "one with 'tdk set --proj <name>'; 'tdk project list' shows the "
            "projects."
        )


def process_url(url: str) -> str:
    """
    A helper function to process the url string. It adds the protocol and the
        default port if missing
    """
    if not url.startswith(HTTP_PROTOCOL) and not url.startswith(HTTPS_PROTOCOL):
        url = HTTP_PROTOCOL + url
    parsed_url = urlparse(url)
    if not parsed_url.port:
        url = url + PORT_SEPARATOR + DEFAULT_APISERVER_PORT
    if not parsed_url.path.endswith(BASE_API_URL):
        url = url + BASE_API_URL
    return url


class APIServer:
    def __init__(
        self,
        url: str,
        credentials_file: str = None,
        timeout: tuple[float, float] = (CONNECTION_TIMEOUT, READ_TIMEOUT),
        connect_attempts: int = HTTP_ATTEMPTS,
        retry_attempts: int | None = None,
    ):
        url = process_url(url)
        self.url = url
        self.timeout = timeout
        self.connect_attempts = connect_attempts
        self.retry_attempts = retry_attempts
        self.bearer_token = None
        self.refresh_token = None
        self.token_type = None
        self.expires_in = None
        self.expiration_time = None
        self.credentials_file = credentials_file
        # Active project for project-scoped requests. Set once per CLI run
        # from the pinned project or a command's `--proj` override; `_scoped`
        # builds scoped paths from it and `_project_narrow` narrows
        # cross-project lists to it.
        self.project: str | None = None
        self._active_project_name_for: str | None = None
        self._resolved_active_project_name = None

    def _active_project_name(self) -> str:
        # `--proj`/pin may be an id; the list filter matches the project
        # name, so resolve id-or-name to the name (cached per active value).
        if self._active_project_name_for != self.project:
            data = self.project_get_by_name(self.project).json()["data"]
            self._resolved_active_project_name = data["name"]
            self._active_project_name_for = self.project
        return self._resolved_active_project_name

    def _scoped(self, path: str) -> str:
        """Build a project-scoped path under ``/projects/{project}``.

        Name-keyed resources (collections, functions, tables, groups,
        metrics) are addressed within the active project, which rides on the
        connection. Each endpoint method decides whether its path is scoped;
        paths not built through this helper go out verbatim. With no project
        selected a scoped call fails fast rather than guessing a default.
        """
        if not self.project:
            raise NoProjectSelectedError()
        return f"/projects/{_path_segment(self.project)}{path}"

    def _scoped_or_global(self, path: str) -> str:
        """``path`` under the active project, or the server's cross-project
        route of the same name (every project the requester may view) when
        none is selected."""
        return self._scoped(path) if self.project else path

    @contextmanager
    def spanning(self):
        """Suspend the active project for one call: by-id lookups resolve a
        globally unique id and must not be narrowed to the active project."""
        project = self.project
        self.project = None
        try:
            yield
        finally:
            self.project = project

    def _project_narrow(
        self, request_filter: List[str] | str = None
    ) -> List[str] | str | None:
        """Narrow a cross-project list to the active project, when one is set."""
        if not self.project:
            return request_filter
        narrowed = f"project:eq:{self._active_project_name()}"
        if request_filter is None:
            return [narrowed]
        if isinstance(request_filter, str):
            return [request_filter, narrowed]
        return [*request_filter, narrowed]

    @property
    def certificate_file(self) -> str | None:
        if not self.url.startswith(HTTPS_PROTOCOL):
            return None
        full_path = _obtain_certificate_file_path(self.url)
        if os.path.isfile(full_path):
            return full_path
        else:
            return None

    def _refresh_token_if_needed(self):
        if not self.refresh_near() and not self.expired():
            return
        lock = (
            _credentials.locked(self.credentials_file, REFRESH_LOCK_SECONDS)
            if self.credentials_file
            else nullcontext()
        )
        with lock:
            stored = self.stored_credentials()
            if stored and stored.get("refresh_token") != self.refresh_token:
                self.adopt(stored)
            if not self.refresh_near():
                return
            logger.debug("Refreshing authentication token")
            try:
                self.authentication_refresh()
            except APIServerError as e:
                logger.debug(f"Authentication token refresh failed: {e}")

    def expired(self) -> bool:
        return bool(
            self.refresh_token
            and self.expiration_time
            and self.expiration_time < time.time()
        )

    def refresh_near(self) -> bool:
        if not self.refresh_token or not self.expiration_time:
            return False
        current_time = time.time()
        already_expired = self.expiration_time < current_time
        near_expiration = (
            current_time > self.expiration_time - REFRESH_BUFFER_IN_SECONDS
        )
        return near_expiration and not already_expired

    def stored_credentials(self) -> dict | None:
        if not self.credentials_file:
            return None
        try:
            stored = _credentials.read(self.credentials_file)
        except (OSError, ValueError) as e:
            logger.debug(f"Could not read the credentials file: {e}")
            return None
        if not stored or stored.get("url") != self.url:
            return None
        return stored

    def credentials(self) -> dict:
        return {
            "url": self.url,
            "bearer_token": self.bearer_token,
            "refresh_token": self.refresh_token,
            "token_type": self.token_type,
            "expires_in": self.expires_in,
            "expiration_time": self.expiration_time,
        }

    def adopt(self, stored: dict):
        self.bearer_token = stored.get("bearer_token")
        self.refresh_token = stored.get("refresh_token")
        self.token_type = stored.get("token_type")
        self.expires_in = stored.get("expires_in")
        self.expiration_time = stored.get("expiration_time")

    def recoverable(self) -> bool:
        return bool(self.credentials_file and self.refresh_token)

    def await_new_token(self, rejected: str | None, deadline: float) -> bool:
        # A refresh holds the lock until it has stored the new session, so once
        # the lock is ours a session still holding the rejected token means no
        # refresh is coming.
        remaining = max(deadline - time.monotonic(), 0)
        with _credentials.locked(self.credentials_file, remaining):
            stored = self.stored_credentials()
        if stored and stored.get("bearer_token") not in (None, rejected):
            self.adopt(stored)
            return True
        return False

    @property
    def authentication_header(self):
        return (
            {"Authorization": f"Bearer {self.bearer_token}"}
            if self.bearer_token
            else {}
        )

    def send_request(
        self,
        method: str,
        path: str,
        refresh_if_needed: bool,
        content_type=None,
        retry_busy: bool = True,
        **kwargs,
    ):
        if refresh_if_needed:
            self._refresh_token_if_needed()
        response = self.request_once(
            method, path, content_type, retry_busy=retry_busy, **kwargs
        )
        deadline = None
        while (
            refresh_if_needed
            and response.status_code == HTTPStatus.UNAUTHORIZED
            and self.recoverable()
        ):
            if deadline is None:
                deadline = time.monotonic() + AUTH_RETRY_SECONDS
            if not self.await_new_token(self.bearer_token, deadline):
                break
            logger.debug("Retrying with the session another process refreshed")
            response = self.request_once(
                method, path, content_type, retry_busy=retry_busy, **kwargs
            )
        return response

    def request_once(
        self,
        method: str,
        path: str,
        content_type=None,
        retry_busy: bool = True,
        **kwargs,
    ):
        headers = dict(self.authentication_header)
        version = client_version()
        if version:
            headers[VERSION_HEADER] = version
            headers["User-Agent"] = f"tabsdata/{version}"
        if content_type:
            headers["Content-Type"] = content_type
        default_session, get_session = _http_sessions(
            self.connect_attempts, self.retry_attempts if retry_busy else 0
        )
        session = get_session if method == "get" else default_session
        return getattr(session, method)(
            self.url + path,
            headers=headers,
            timeout=self.timeout,
            verify=self.certificate_file,
            **kwargs,
        )

    def get(self, path, params=None, refresh_if_needed=True, stream=False):
        return self.send_request(
            "get", path, refresh_if_needed, params=params, stream=stream
        )

    def post(
        self,
        path,
        data=None,
        json=None,
        params=None,
        refresh_if_needed=True,
        content_type=None,
    ):
        return self.send_request(
            "post",
            path,
            refresh_if_needed,
            content_type,
            json=json,
            data=data,
            params=params,
        )

    def post_binary(self, path, data, refresh_if_needed=True):
        return self.send_request(
            "post", path, refresh_if_needed, "application/octet-stream", data=data
        )

    def put(self, path, json=None, refresh_if_needed=True):
        return self.send_request("put", path, refresh_if_needed, json=json)

    def delete(self, path, json=None, refresh_if_needed=True):
        return self.send_request("delete", path, refresh_if_needed, json=json)

    def _store_in_file(self, file_path: str):
        _credentials.write(file_path, self.credentials())

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({self.url!r})"

    def __str__(self):
        return self.url

    def __eq__(self, other):
        if not isinstance(other, APIServer):
            return False
        return self.url == other.url

    def raise_for_status_or_return(
        self, raise_for_status: bool, response: requests.Response
    ) -> requests.Response:
        if raise_for_status:
            return self.raise_for_status(response)
        else:
            return response

    def authentication_info(self, raise_for_status: bool = True):
        endpoint = "/auth/info"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def authentication_service_token(self, raise_for_status: bool = True):
        """The service token making this request.

        The one endpoint a token may call about itself; a session is refused
        with a 403.
        """
        endpoint = "/auth/service-token"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def authentication_service_token_login(self, token: str):
        """Authenticate with a service token instead of a password.

        A token neither expires into a refresh nor can be renewed, so there
        is nothing to store but the token itself; it is validated against
        `/auth/service-token` so a bad one is reported here rather than on the first
        real call.
        """
        self.bearer_token = token
        self.refresh_token = None
        self.token_type = "Bearer"
        self.expires_in = None
        self.expiration_time = None
        response = self.authentication_service_token(raise_for_status=True)
        if self.credentials_file:
            self._store_in_file(self.credentials_file)
        return response

    def service_token_create(
        self,
        slot: int,
        expires_in_days: int,
        comment: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = f"/auth/service-tokens/{_path_segment(slot)}"
        json = {"expires_in_days": expires_in_days, "comment": comment}
        response = self.post(endpoint, json=json)
        return self.raise_for_status_or_return(raise_for_status, response)

    def service_token_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/auth/service-tokens"
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params=params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def service_token_revoke(self, slot: int, raise_for_status: bool = True):
        endpoint = f"/auth/service-tokens/{_path_segment(slot)}"
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def authentication_login(self, name: str, password: str):
        endpoint = "/auth/login"
        data = self.get_params_dict(["name", "password"], [name, password])
        time_of_request = time.time()
        response = self.post(endpoint, json=data, refresh_if_needed=False)
        if HTTPStatus(response.status_code).is_success:
            response_data = response.json()
            self.bearer_token = response_data["access_token"]
            self.refresh_token = response_data["refresh_token"]
            self.token_type = response_data["token_type"]
            self.expires_in = response_data["expires_in"]
            self.expiration_time = time_of_request + self.expires_in
            if self.credentials_file:
                self._store_in_file(self.credentials_file)
            return response
        else:
            raise APIServerError.from_response(response)

    def authentication_logout(self, raise_for_status: bool = True):
        endpoint = "/auth/logout"
        response = self.post(endpoint, json={})
        if HTTPStatus(response.status_code).is_success:
            self.bearer_token = None
            self.refresh_token = None
            self.token_type = None
            self.expires_in = None
            self.expiration_time = None
        if self.credentials_file:
            _credentials.remove(self.credentials_file)
        return self.raise_for_status_or_return(raise_for_status, response)

    def authentication_password_change(
        self,
        name: str,
        old_password: str,
        new_password: str,
        raise_for_status: bool = True,
    ):
        endpoint = "/auth/password_change"
        json = {
            "name": name,
            "old_password": old_password,
            "new_password": new_password,
        }
        response = self.post(endpoint, json=json, refresh_if_needed=False)
        return self.raise_for_status_or_return(raise_for_status, response)

    def authentication_refresh(self):
        endpoint = "/auth/refresh"
        data = {"refresh_token": self.refresh_token, "grant_type": "refresh_token"}
        time_of_request = time.time()
        response = self.post(
            endpoint,
            data=data,
            refresh_if_needed=False,
            content_type="application/x-www-form-urlencoded",
        )
        if HTTPStatus(response.status_code).is_success:
            response_data = response.json()
            self.bearer_token = response_data["access_token"]
            self.refresh_token = response_data["refresh_token"]
            self.token_type = response_data["token_type"]
            self.expires_in = response_data["expires_in"]
            self.expiration_time = time_of_request + self.expires_in
            if self.credentials_file:
                self._store_in_file(self.credentials_file)
            return response
        else:
            raise APIServerError.from_response(response)

    def collection_create(
        self,
        name: str,
        description: str,
        group: str | None = None,
        base_path: str | None = None,
        connection: str | None = None,
        secrets: list | None = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped("/collections")
        data = {"name": name, "description": description}
        if group is not None:
            data["group"] = group
        if base_path is not None:
            data["base_path"] = base_path
        if connection is not None:
            # Source/destination collections are created WITH their
            # connection (1:1) — the pair rides on the create payload.
            data["connection"] = connection
            data["secrets"] = secrets or []
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def collection_delete(self, collection_name: str, raise_for_status: bool = True):
        endpoint = self._scoped(f"/collections/{_path_segment(collection_name)}")
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def collection_connection_upsert(
        self,
        collection_name: str,
        connection: str,
        secrets: list | None = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/connection"
        )
        data = {
            "connection": connection,
            "secrets": secrets or [],
        }
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def collection_connection_get(
        self, collection_name: str, raise_for_status: bool = True
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/connection"
        )
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def connection_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [
                request_len,
                self._project_narrow(request_filter),
                order_by,
                pagination_id,
                next_step,
            ],
        )
        response = self.get("/connections", params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def connection_catalog_get(
        self, collection_name: str, wait: int = None, raise_for_status: bool = True
    ):
        """Read the catalog; ``wait`` (at most 55 seconds) holds the request
        until the schema read asked for is stored."""
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/connection/catalog"
        )
        response = self.get(endpoint, self.get_params_dict(["wait"], [wait]))
        return self.raise_for_status_or_return(raise_for_status, response)

    def connection_entity_list(
        self,
        collection_name: str,
        fields: bool = False,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/connection/entities"
        )
        params = self.get_params_dict(
            [*DEFAULT_LIST_ENDPOINT_PARAMETERS, "fields"],
            [
                request_len,
                request_filter,
                order_by,
                pagination_id,
                next_step,
                "true" if fields else None,
            ],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def connection_check(self, collection_name: str, raise_for_status: bool = True):
        """Check the connection now; ``200`` with the check's outcome. A
        ``503`` is the check's own answer (no explorer, busy, unreachable or
        out of time), so it is not retried: retrying would reach the external
        system again."""
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/connection/check"
        )
        response = self.send_request("post", endpoint, True, retry_busy=False)
        return self.raise_for_status_or_return(raise_for_status, response)

    def connection_refresh(
        self, collection_name: str, wait: int = None, raise_for_status: bool = True
    ):
        """Ask for, or join, a schema read; ``200`` with the catalog, held up
        to ``wait`` seconds (at most 55) until the read is stored. A ``503``
        (no explorer configured) is not retried."""
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/connection/refresh"
        )
        response = self.send_request(
            "post",
            endpoint,
            True,
            retry_busy=False,
            params=self.get_params_dict(["wait"], [wait]),
        )
        return self.raise_for_status_or_return(raise_for_status, response)

    def connection_sample(
        self,
        collection_name: str,
        entity: str = None,
        entities: list[str] = None,
        limit: int = None,
        raise_for_status: bool = True,
    ):
        """Sample catalog entities; ``200`` with their rows. A ``503`` is the
        sample's own answer (no explorer, busy, unreachable or out of time),
        so it is not retried: retrying would read the external system again."""
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/connection/sample"
        )
        data = self.get_params_dict(
            ["entity", "entities", "limit"], [entity, entities, limit]
        )
        response = self.send_request(
            "post", endpoint, True, retry_busy=False, json=data
        )
        return self.raise_for_status_or_return(raise_for_status, response)

    def collection_get_by_name(
        self, collection_name: str, raise_for_status: bool = True
    ):
        endpoint = self._scoped(f"/collections/{_path_segment(collection_name)}")
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def collection_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/collections"

        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [
                request_len,
                self._project_narrow(request_filter),
                order_by,
                pagination_id,
                next_step,
            ],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def collection_update(
        self,
        collection_name: str,
        new_collection_name: str = None,
        description: str = None,
        base_path: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(f"/collections/{_path_segment(collection_name)}")
        data = self.get_params_dict(
            ["name", "description", "base_path"],
            [new_collection_name, description, base_path],
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def dataversion_list(
        self,
        collection_name: str,
        table_name: str,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
        at: int | None = None,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/tables/{_path_segment(table_name)}/data-versions"
        )

        params = self.get_params_dict(
            [*DEFAULT_LIST_ENDPOINT_PARAMETERS, "at"],
            [request_len, request_filter, order_by, pagination_id, next_step, at],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def execution_cancel(self, execution_id: str, raise_for_status: bool = True):
        endpoint = f"/executions/{_path_segment(execution_id)}/cancel"
        response = self.post(endpoint, json={})
        return self.raise_for_status_or_return(raise_for_status, response)

    def execution_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/executions"

        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [
                request_len,
                self._project_narrow(request_filter),
                order_by,
                pagination_id,
                next_step,
            ],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def execution_read(
        self,
        execution_id: str,
        raise_for_status: bool = True,
    ):
        endpoint = f"/executions/{_path_segment(execution_id)}"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def execution_read_function_run(
        self,
        collection_name: str,
        function_name_or_version_id: str,
        execution_id: str,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/"
            f"{_path_segment(function_name_or_version_id)}/executions/{_path_segment(execution_id)}"
        )
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def execution_recover(self, execution_id: str, raise_for_status: bool = True):
        endpoint = f"/executions/{_path_segment(execution_id)}/recover"
        response = self.post(endpoint, json={})
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_register(
        self,
        collection_name: str,
        function_name: str,
        description: str,
        tables: list[str],
        table_types: dict[str, str],
        dependencies: list[str],
        trigger_by: list[str],
        function_snippet: str,
        bundle_id: str,
        decorator: str,
        runtime_values: str,
        reuse_frozen_tables: bool,
        enabled: bool = None,
        connector: str = None,
        connection: str = None,
        workers: dict = None,
        base_path: str = None,
        child_functions: list[dict] = None,
        parent_tables: dict[str, str] = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions"
        )

        names = [
            "name",
            "description",
            "bundle_id",
            "snippet",
            "decorator",
            "dependencies",
            "triggers",
            "tables",
            "table_types",
            "parent_tables",
            "reuse_frozen_tables",
            "runtime_values",
            "enabled",
            "connector",
            "connection",
            "workers",
            "base_path",
            "child_functions",
        ]
        values = [
            function_name,
            description,
            bundle_id,
            function_snippet,
            decorator,
            dependencies,
            trigger_by,
            tables,
            table_types,
            parent_tables,
            reuse_frozen_tables,
            runtime_values,
            enabled,
            connector,
            connection,
            workers,
            base_path,
            child_functions,
        ]
        data = self.get_params_dict(names, values)
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_delete(
        self, collection_name: str, function_name: str, raise_for_status: bool = True
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/{_path_segment(function_name)}"
        )
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_execute(
        self,
        collection_name: str,
        function_name: str,
        execution_name=None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/{_path_segment(function_name)}/execute"
        )
        data = self.get_params_dict(["name"], [execution_name])
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_get(
        self, collection_name: str, function_name: str, raise_for_status: bool = True
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/{_path_segment(function_name)}"
        )
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_function_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped("/functions")
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_in_collection_list(
        self,
        collection_name: str,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions"
        )

        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_list_history(
        self,
        collection_name: str,
        function_name: str,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/{_path_segment(function_name)}/history"
        )

        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_list_runs(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/function-runs"

        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [
                request_len,
                self._project_narrow(request_filter),
                order_by,
                pagination_id,
                next_step,
            ],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_update(
        self,
        collection_name: str,
        function_name: str,
        new_function_name: str = None,
        description: str = None,
        bundle_id: str = None,
        tables: list[str] = None,
        table_types: dict[str, str] = None,
        dependencies: list[str] = None,
        trigger_by: list[str] = None,
        function_snippet: str = None,
        decorator: str = None,
        runtime_values: str = None,
        reuse_frozen_tables: bool = None,
        enabled: bool = None,
        connector: str = None,
        connection: str = None,
        workers: dict = None,
        base_path: str = None,
        reset_state: bool = None,
        reset_stage: bool = None,
        child_functions: list[dict] = None,
        parent_tables: dict[str, str] = None,
        derive_triggers: bool = False,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/{_path_segment(function_name)}"
        )

        data = self.get_params_dict(
            [
                "name",
                "description",
                "bundle_id",
                "tables",
                "table_types",
                "parent_tables",
                "dependencies",
                "triggers",
                "snippet",
                "decorator",
                "runtime_values",
                "reuse_frozen_tables",
                "enabled",
                "connector",
                "connection",
                "workers",
                "base_path",
                "reset_state",
                "reset_stage",
                "child_functions",
            ],
            [
                new_function_name,
                description,
                bundle_id,
                tables,
                table_types,
                parent_tables,
                dependencies,
                trigger_by,
                function_snippet,
                decorator,  # Either P, S or T
                runtime_values,
                reuse_frozen_tables,
                enabled,
                connector,
                connection,
                workers,
                base_path,
                reset_state,
                reset_stage,
                child_functions,
            ],
        )
        if derive_triggers and trigger_by is None:
            data["triggers"] = None
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_enable(
        self,
        collection_name: str,
        function_name: str,
        enabled: bool,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/{_path_segment(function_name)}/enable"
        )

        data = self.get_params_dict(["enabled"], [enabled])
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_upload_bundle(
        self,
        collection_name: str,
        bundle: bytes,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/function-bundle-upload"
        )
        response = self.post_binary(endpoint, data=bundle)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_patch(
        self,
        collection_name: str,
        function_name: str,
        patch_of: str,
        bundle_id: str,
        snippet: str,
        runtime_values: str = None,
        description: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/{_path_segment(function_name)}/patch"
        )
        data = self.get_params_dict(
            ["patch_of", "bundle_id", "snippet", "runtime_values", "description"],
            [patch_of, bundle_id, snippet, runtime_values, description],
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_list_patches(
        self,
        collection_name: str,
        function_name: str,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/functions/{_path_segment(function_name)}/patches"
        )
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_bundle_download(
        self, function_version_id: str, raise_for_status: bool = True
    ):
        endpoint = f"/function-versions/{_path_segment(function_version_id)}/bundle"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_run_landing_data(
        self,
        collection_name: str,
        function_run_id: str,
        input_idx: int,
        raise_for_status: bool = True,
    ):
        # A publisher run lands one file per table its source wrote; `input_idx`
        # selects among them. Returns the file as parquet bytes.
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/function-runs/{_path_segment(function_run_id)}"
            f"/inputs/{_path_segment(input_idx)}/landing-data"
        )
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def function_run_landing_metadata(
        self,
        collection_name: str,
        function_run_id: str,
        input_idx: int,
        raise_for_status: bool = True,
    ):
        # The metadata that says how the landing-data file at `input_idx` is
        # served, as parquet bytes. Files landed by 2.2.0 have none.
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/function-runs/{_path_segment(function_run_id)}"
            f"/inputs/{_path_segment(input_idx)}/landing-metadata"
        )
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def logical_function_run_replay(
        self,
        logical_function_run_id: str,
        raise_for_status: bool = True,
    ):
        endpoint = (
            f"/logical-function-runs/{_path_segment(logical_function_run_id)}/replay"
        )
        response = self.post(endpoint, json={})
        return self.raise_for_status_or_return(raise_for_status, response)

    def tag_list(self, entity: str, raise_for_status: bool = True):
        endpoint = self._scoped(f"{entity}/tags")
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def tags_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped("/tags")
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def tag_keys(
        self,
        entity_type: str = None,
        kind: str = None,
        prefix: str = None,
        request_len: int = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped("/tag-keys")
        params = self.get_params_dict(
            ["entity_type", "kind", "prefix", "len"],
            [entity_type, kind, prefix, request_len],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def tag_values(
        self,
        key: str,
        entity_type: str = None,
        kind: str = None,
        prefix: str = None,
        request_len: int = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(f"/tag-keys/{_path_segment(key)}/values")
        params = self.get_params_dict(
            ["entity_type", "kind", "prefix", "len"],
            [entity_type, kind, prefix, request_len],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def tag_set(self, entity: str, key: str, value: str, raise_for_status: bool = True):
        endpoint = self._scoped(f"{entity}/tags")
        response = self.post(endpoint, json={"key": key, "value": value})
        return self.raise_for_status_or_return(raise_for_status, response)

    def tag_delete(self, entity: str, key: str, raise_for_status: bool = True):
        endpoint = self._scoped(f"{entity}/tags/{_path_segment(key)}")
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def group_create(
        self, name: str, description: str = None, raise_for_status: bool = True
    ):
        endpoint = self._scoped("/groups")
        data = self.get_params_dict(["name", "description"], [name, description])
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def group_delete(self, name: str, raise_for_status: bool = True):
        endpoint = self._scoped(f"/groups/{_path_segment(name)}")
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def group_get_by_name(self, name: str, raise_for_status: bool = True):
        endpoint = self._scoped(f"/groups/{_path_segment(name)}")
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def group_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped("/groups")
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def group_update(
        self,
        name: str,
        new_name: str = None,
        new_description: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(f"/groups/{_path_segment(name)}")
        data = self.get_params_dict(
            ["name", "description"], [new_name, new_description]
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_create(
        self,
        name: str,
        description: str,
        secrets: list[dict] | None = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/projects"
        data = self.get_params_dict(
            ["name", "description", "secrets"], [name, description, secrets]
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_delete(self, name: str, raise_for_status: bool = True):
        endpoint = f"/projects/{_path_segment(name)}"
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_get_by_name(self, name: str, raise_for_status: bool = True):
        endpoint = f"/projects/{_path_segment(name)}"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_graph(
        self,
        topology_version: str = None,
        at: int = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped("/graph")
        params = self.get_params_dict(
            ["topology_version", "at"], [topology_version, at]
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/projects"
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def topology_version_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped("/topology-versions")
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_update(
        self,
        name: str,
        new_name: str = None,
        new_description: str = None,
        new_secrets: list[dict] | None = None,
        raise_for_status: bool = True,
    ):
        endpoint = f"/projects/{_path_segment(name)}"
        data = self.get_params_dict(
            ["name", "description", "secrets"],
            [new_name, new_description, new_secrets],
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_secrets(self, name: str, raise_for_status: bool = True):
        endpoint = f"/projects/{_path_segment(name)}/secrets"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def metrics_get(
        self,
        params: dict | None = None,
        raise_for_status: bool = True,
    ):
        """Consolidated `/metrics` endpoint — returns `(nodes, edges)`
        over a window, parameterised by `dim`; across projects when none is
        selected.

        `params` is a flat dict matching the URL query string (e.g.
        ``{"dim": "collection", "unit": "day", "status": ["C", "F"]}``).
        Repeated params (collection, group, status) accept lists.
        """
        response = self.get(self._scoped_or_global("/metrics"), params=params or {})
        return self.raise_for_status_or_return(raise_for_status, response)

    def inflight_get(
        self,
        params: dict | None = None,
        raise_for_status: bool = True,
    ):
        """Point-in-time `/inflight` — per-(collection, group, status)
        count of non-terminal runs; across projects when none is selected.
        """
        response = self.get(self._scoped_or_global("/inflight"), params=params or {})
        return self.raise_for_status_or_return(raise_for_status, response)

    def permission_grant(
        self,
        user: str,
        permission: str,
        project: str = None,
        raise_for_status: bool = True,
    ):
        """Grant a flat permission to a user (Simple Security Mode facade)."""
        endpoint = "/permission-grants"
        data = self.get_params_dict(
            ["user", "permission", "project"], [user, permission, project]
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def permission_revoke(
        self,
        user: str,
        permission: str,
        project: str = None,
        raise_for_status: bool = True,
    ):
        """Revoke a flat permission from a user (Simple Security Mode facade)."""
        endpoint = "/permission-grants"
        data = self.get_params_dict(
            ["user", "permission", "project"], [user, permission, project]
        )
        response = self.delete(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def permission_list_by_user(self, user: str, raise_for_status: bool = True):
        """List a user's effective flat permissions (Simple Security Mode
        facade)."""
        endpoint = "/permission-grants/by-user"
        response = self.get(endpoint, params={"user": user})
        return self.raise_for_status_or_return(raise_for_status, response)

    def permission_list_by_project(self, project: str, raise_for_status: bool = True):
        """List everyone with authority on a project (Simple Security Mode
        facade)."""
        endpoint = "/permission-grants/by-project"
        response = self.get(endpoint, params={"project": project})
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_create(
        self, name: str, description: str = None, raise_for_status: bool = True
    ):
        endpoint = "/roles"
        data = self.get_params_dict(["name", "description"], [name, description])
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_delete(self, name: str, raise_for_status: bool = True):
        endpoint = f"/roles/{_path_segment(name)}"
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_get_by_name(self, name: str, raise_for_status: bool = True):
        endpoint = f"/roles/{_path_segment(name)}"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/roles"
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_update(
        self,
        name: str,
        new_name: str = None,
        new_description: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = f"/roles/{_path_segment(name)}"
        data = self.get_params_dict(
            ["name", "description"], [new_name, new_description]
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_permission_create(
        self,
        role: str,
        permission_type: str,
        entity_name: str | None = None,
        raise_for_status: bool = True,
    ):
        endpoint = f"/roles/{_path_segment(role)}/permissions"

        data = self.get_params_dict(
            ["permission_type", "entity_name"], [permission_type, entity_name]
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_permission_delete(
        self,
        role: str,
        permission: str,
        raise_for_status: bool = True,
    ):
        endpoint = (
            f"/roles/{_path_segment(role)}/permissions/{_path_segment(permission)}"
        )

        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_permission_list(
        self,
        role: str,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = f"/roles/{_path_segment(role)}/permissions"
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_user_add(self, role: str, user: str, raise_for_status: bool = True):
        endpoint = f"/roles/{_path_segment(role)}/users"

        data = {"user": user}
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_user_delete(self, role: str, user: str, raise_for_status: bool = True):
        """
        Delete a user from a specific role.
        """
        endpoint = f"/roles/{_path_segment(role)}/users/{_path_segment(user)}"

        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_user_list(
        self,
        role: str,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        """
        List users associated with a specific role.
        """
        endpoint = f"/roles/{_path_segment(role)}/users"
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def role_user_read(self, role: str, user: str, raise_for_status: bool = True):
        endpoint = f"/roles/{_path_segment(role)}/users/{_path_segment(user)}"

        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def runtime_info_get(self, raise_for_status: bool = True):
        endpoint = "/runtime-info"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def status_get(self, raise_for_status: bool = True):
        endpoint = "/status"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def table_delete(
        self,
        collection_name: str,
        table_name: str,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/tables/{_path_segment(table_name)}"
        )
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def table_download(
        self,
        collection_name: str,
        table_name: str,
        at: int = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/tables/{_path_segment(table_name)}/download"
        )
        params = self.get_params_dict(
            ["at"],
            [at],
        )
        response = self.get(endpoint, params, stream=True)
        return self.raise_for_status_or_return(raise_for_status, response)

    def table_flow(
        self,
        collection_name: str,
        table_name: str,
        at: int = None,
        topology_version: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/tables/{_path_segment(table_name)}/flow"
        )
        params = self.get_params_dict(
            ["topology_version", "at"], [topology_version, at]
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def table_get_sample(
        self,
        collection_name: str,
        table_name: str,
        at: int = None,
        offset: int = None,
        len: int = None,
        sql: str = None,
        extra_cols: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/tables/{_path_segment(table_name)}/sample"
        )
        params = self.get_params_dict(
            [
                "at",
                "offset",
                "len",
                "sql",
                "extra-cols",
            ],
            [at, offset, len, sql, extra_cols],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def table_get_schema(
        self,
        collection_name: str,
        table_name: str,
        at: int = None,
        extra_cols: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(
            f"/collections/{_path_segment(collection_name)}/tables/{_path_segment(table_name)}/schema"
        )
        params = self.get_params_dict(
            ["at", "extra-cols"],
            [at, extra_cols],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def table_list(
        self,
        collection_name: str,
        at: int = None,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped(f"/collections/{_path_segment(collection_name)}/tables")
        names = ["at"] + DEFAULT_LIST_ENDPOINT_PARAMETERS
        values = [at, request_len, request_filter, order_by, pagination_id, next_step]
        params = self.get_params_dict(names, values)
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def project_table_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = self._scoped("/tables")
        names = DEFAULT_LIST_ENDPOINT_PARAMETERS
        values = [request_len, request_filter, order_by, pagination_id, next_step]
        params = self.get_params_dict(names, values)
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def transaction_cancel(self, transaction_id: str, raise_for_status: bool = True):
        endpoint = f"/transactions/{_path_segment(transaction_id)}/cancel"
        response = self.post(endpoint, json={})
        return self.raise_for_status_or_return(raise_for_status, response)

    def transaction_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/transactions"

        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [
                request_len,
                self._project_narrow(request_filter),
                order_by,
                pagination_id,
                next_step,
            ],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def transaction_recover(self, transaction_id: str, raise_for_status: bool = True):
        endpoint = f"/transactions/{_path_segment(transaction_id)}/recover"
        response = self.post(endpoint, json={})
        return self.raise_for_status_or_return(raise_for_status, response)

    def users_create(
        self,
        name: str,
        full_name: str,
        email: str,
        password: str,
        enabled: bool,
        raise_for_status: bool = True,
    ):
        endpoint = "/users"

        data = self.get_params_dict(
            ["name", "full_name", "email", "password", "enabled"],
            [name, full_name, email, password, enabled],
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def users_delete(self, name: str, raise_for_status: bool = True):
        endpoint = f"/users/{_path_segment(name)}"
        response = self.delete(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def users_get_by_name(self, name: str, raise_for_status: bool = True):
        endpoint = f"/users/{_path_segment(name)}"
        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def users_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/users"
        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [request_len, request_filter, order_by, pagination_id, next_step],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    def users_update(
        self,
        name: str,
        full_name: str = None,
        email: str = None,
        password: str = None,
        enabled: bool = None,
        raise_for_status: bool = True,
    ):
        endpoint = f"/users/{_path_segment(name)}"

        data = self.get_params_dict(
            ["full_name", "email", "enabled", "password"],
            [full_name, email, enabled, password],
        )
        response = self.post(endpoint, json=data)
        return self.raise_for_status_or_return(raise_for_status, response)

    def worker_log(self, message_id: str, raise_for_status: bool = True):
        endpoint = f"/workers/{_path_segment(message_id)}/logs"

        response = self.get(endpoint)
        return self.raise_for_status_or_return(raise_for_status, response)

    def workers_list(
        self,
        request_len: int = None,
        request_filter: List[str] | str = None,
        order_by: str = None,
        pagination_id: str = None,
        next_step: str = None,
        raise_for_status: bool = True,
    ):
        endpoint = "/workers"

        params = self.get_params_dict(
            DEFAULT_LIST_ENDPOINT_PARAMETERS,
            [
                request_len,
                self._project_narrow(request_filter),
                order_by,
                pagination_id,
                next_step,
            ],
        )
        response = self.get(endpoint, params)
        return self.raise_for_status_or_return(raise_for_status, response)

    @staticmethod
    def raise_for_status(response: requests.Response):
        try:
            response.raise_for_status()
        except requests.exceptions.HTTPError:
            raise APIServerError.from_response(response)
        else:
            return response

    @staticmethod
    def get_params_dict(names: list, values: list) -> dict:
        return {name: value for name, value in zip(names, values) if value is not None}


def obtain_connection(
    url: str,
    name: str = None,
    password: str = None,
    credentials_file: str = None,
    token: str = None,
    **limits,
) -> APIServer:
    """A logged-in connection; ``limits`` are :class:`APIServer`'s ``timeout``,
    ``connect_attempts`` and ``retry_attempts``."""
    connection = APIServer(url, credentials_file=credentials_file, **limits)
    if token:
        connection.authentication_service_token_login(token)
    elif name and password:
        connection.authentication_login(name, password)
    return connection
