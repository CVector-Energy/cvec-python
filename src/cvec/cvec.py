import gzip
import json
import logging
import os
import time
import zlib

import brotli  # type: ignore[import-untyped]
from typing import Any, Dict, Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin
from urllib.request import Request, urlopen

from cvec.http_cache import MAX_CACHE_ENTRIES, CacheEntry, parse_max_age

logger = logging.getLogger(__name__)


class CVec:
    """
    CVec API Client
    """

    host: Optional[str]
    timeout: Optional[float]
    # Supabase authentication
    _access_token: Optional[str]
    _refresh_token: Optional[str]
    _publishable_key: Optional[str]
    _api_key: Optional[str]
    _tenant_id: int

    def __init__(
        self,
        host: Optional[str] = None,
        api_key: Optional[str] = None,
        timeout: Optional[float] = 30,
    ) -> None:
        self.host = host or os.environ.get("CVEC_HOST")
        self.timeout = timeout

        # Supabase authentication
        self._access_token = None
        self._refresh_token = None
        self._publishable_key = None
        self._api_key = api_key or os.environ.get("CVEC_API_KEY")

        # HTTP cache for GET requests
        self._cache: Dict[str, CacheEntry] = {}

        if not self.host:
            raise ValueError(
                "CVEC_HOST must be set either as an argument or environment variable"
            )

        # Add https:// scheme if not provided
        if not self.host.startswith("http://") and not self.host.startswith("https://"):
            self.host = f"https://{self.host}"
        if not self._api_key:
            raise ValueError(
                "CVEC_API_KEY must be set either as an argument or environment variable"
            )

        # Fetch config (publishable key and tenant ID)
        self._publishable_key = self._fetch_config()

        # Handle authentication
        email = self._construct_email_from_api_key()
        self._login_with_supabase(email, self._api_key)

    def _construct_email_from_api_key(self) -> str:
        """
        Construct email from API key using the pattern cva+<keyId>@cvector.app

        Returns:
            The constructed email address

        Raises:
            ValueError: If the API key doesn't match the expected pattern
        """
        if not self._api_key:
            raise ValueError("API key is not set")

        if not self._api_key.startswith("cva_"):
            raise ValueError("API key must start with 'cva_'")

        if len(self._api_key) != 40:  # cva_ + 36 62-base encoded symbols
            raise ValueError("API key invalid length. Expected cva_ + 36 symbols.")

        # Extract 4 characters after "cva_"
        key_id = self._api_key[4:8]
        return f"cva+{key_id}@cvector.app"

    def _get_headers(self) -> Dict[str, str]:
        """Helper method to get request headers."""
        if not self._access_token:
            raise ValueError("No access token available. Please login first.")

        return {
            "Authorization": f"Bearer {self._access_token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Accept-Encoding": "br, gzip, deflate",
        }

    @staticmethod
    def _read_response(response: Any) -> bytes:
        """Read and decompress response body."""
        raw: bytes = response.read()
        encoding = response.headers.get("Content-Encoding", "")
        if encoding == "br":
            raw = brotli.decompress(raw)
        elif encoding == "gzip":
            raw = gzip.decompress(raw)
        elif encoding == "deflate":
            raw = zlib.decompress(raw)
        return raw

    def _process_response(self, response: Any, url: str, method: str) -> Any:
        """Read, decompress, parse, and optionally cache a response."""
        parsed = json.loads(self._read_response(response).decode("utf-8"))

        if method == "GET":
            cache_control = response.headers.get("Cache-Control", "")
            max_age = parse_max_age(cache_control)
            if max_age is not None:
                if url not in self._cache and len(self._cache) >= MAX_CACHE_ENTRIES:
                    worst_url = min(
                        self._cache, key=lambda u: self._cache[u].expires_at
                    )
                    del self._cache[worst_url]
                etag = response.headers.get("ETag", "") or None
                self._cache[url] = CacheEntry(
                    data=parsed,
                    etag=etag,
                    max_age=max_age,
                    stored_at=time.monotonic(),
                )

        return parsed

    def _make_request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        data: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Any:
        """Helper method to make HTTP requests."""
        url = urljoin(self.host or "", endpoint)

        if params:
            filtered_params = {k: v for k, v in params.items() if v is not None}
            if filtered_params:
                url = f"{url}?{urlencode(filtered_params)}"

        # Check cache for GET requests
        if method == "GET" and url in self._cache:
            entry = self._cache[url]
            if time.monotonic() - entry.stored_at < entry.max_age:
                return entry.data
            # Stale entry with ETag: use conditional request
            if entry.etag:
                if headers is None:
                    headers = {}
                headers["If-None-Match"] = entry.etag

        request_headers = self._get_headers()
        if headers:
            request_headers.update(headers)

        request_body = None
        if json_data is not None:
            request_body = json.dumps(json_data).encode("utf-8")
        elif data is not None:
            request_body = data

        def make_http_request() -> Any:
            """Inner function to make the actual HTTP request."""
            req = Request(
                url, data=request_body, headers=request_headers, method=method
            )
            with urlopen(req, timeout=self.timeout) as response:
                return self._process_response(response, url, method)

        try:
            return make_http_request()
        except HTTPError as e:
            # Handle 304 Not Modified
            if e.code == 304 and method == "GET" and url in self._cache:
                entry = self._cache[url]
                entry.stored_at = time.monotonic()
                return entry.data
            # Handle 401 Unauthorized with token refresh
            if e.code == 401 and self._access_token and self._refresh_token:
                try:
                    self._refresh_supabase_token()
                    # Update headers with new token
                    request_headers = self._get_headers()
                    if headers:
                        request_headers.update(headers)

                    # Retry the request
                    req = Request(
                        url, data=request_body, headers=request_headers, method=method
                    )
                    with urlopen(req, timeout=self.timeout) as response:
                        return self._process_response(response, url, method)
                except (HTTPError, URLError, ValueError, KeyError) as refresh_error:
                    logger.warning(
                        "Token refresh failed, continuing with original request: %s",
                        refresh_error,
                        exc_info=True,
                    )
                    # If refresh fails, re-raise the original 401 error
                    raise e
            raise

    def _login_with_supabase(self, email: str, password: str) -> None:
        """
        Login to Supabase and get access/refresh tokens.

        Args:
            email: User email
            password: User password
        """
        if not self._publishable_key:
            raise ValueError("Publishable key not available")

        supabase_url = f"{self.host}/supabase/auth/v1/token?grant_type=password"

        payload = {"email": email, "password": password}

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "apikey": self._publishable_key,
        }

        request_body = json.dumps(payload).encode("utf-8")
        req = Request(supabase_url, data=request_body, headers=headers, method="POST")

        with urlopen(req, timeout=self.timeout) as response:
            response_data = response.read()
            data = json.loads(response_data.decode("utf-8"))

        self._access_token = data["access_token"]
        self._refresh_token = data["refresh_token"]

    def _refresh_supabase_token(self) -> None:
        """
        Refresh the Supabase access token using the refresh token.
        """
        if not self._refresh_token:
            raise ValueError("No refresh token available")
        if not self._publishable_key:
            raise ValueError("Publishable key not available")

        supabase_url = f"{self.host}/supabase/auth/v1/token?grant_type=refresh_token"

        payload = {"refresh_token": self._refresh_token}

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "apikey": self._publishable_key,
        }

        request_body = json.dumps(payload).encode("utf-8")
        req = Request(supabase_url, data=request_body, headers=headers, method="POST")

        with urlopen(req, timeout=self.timeout) as response:
            response_data = response.read()
            data = json.loads(response_data.decode("utf-8"))

        self._access_token = data["access_token"]
        self._refresh_token = data["refresh_token"]

    def _fetch_config(self) -> str:
        """
        Fetch configuration from the host's config endpoint.

        Sets the tenant_id on the instance and returns the publishable key.

        Returns:
            The publishable key from the config response

        Raises:
            ValueError: If the config endpoint is not accessible or doesn't contain required fields
        """
        try:
            config_url = f"{self.host}/config"
            req = Request(config_url, method="GET")

            with urlopen(req, timeout=self.timeout) as response:
                response_data = response.read()
                config_data = json.loads(response_data.decode("utf-8"))

            publishable_key = config_data.get("supabasePublishableKey")
            tenant_id = config_data.get("tenantId")

            if not publishable_key:
                raise ValueError(f"Configuration fetched from {config_url} is invalid")
            if tenant_id is None:
                raise ValueError(f"tenantId not found in config from {config_url}")

            self._tenant_id = int(tenant_id)
            return str(publishable_key)

        except (HTTPError, URLError) as e:
            raise ValueError(f"Failed to fetch config from {self.host}/config: {e}")
        except (KeyError, ValueError) as e:
            raise ValueError(f"Invalid config response: {e}")

    def _call_rpc(
        self,
        function_name: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """
        Call a Supabase RPC function.

        Args:
            function_name: The name of the RPC function to call
            params: Optional dictionary of parameters to pass to the function

        Returns:
            The response data from the RPC call
        """
        if not self._access_token:
            raise ValueError("No access token available. Please login first.")
        if not self._publishable_key:
            raise ValueError("Publishable key not available")

        url = f"{self.host}/supabase/rest/v1/rpc/{function_name}"

        headers = {
            "Accept": "application/json",
            "Apikey": self._publishable_key,
            "Authorization": f"Bearer {self._access_token}",
            "Content-Profile": "app_data",
            "Content-Type": "application/json",
        }

        request_body = json.dumps(params or {}).encode("utf-8")

        def make_rpc_request() -> Any:
            """Inner function to make the actual RPC request."""
            req = Request(url, data=request_body, headers=headers, method="POST")
            with urlopen(req, timeout=self.timeout) as response:
                response_data = response.read()
                return json.loads(response_data.decode("utf-8"))

        try:
            return make_rpc_request()
        except HTTPError as e:
            # Handle 401 Unauthorized with token refresh
            if e.code == 401 and self._access_token and self._refresh_token:
                try:
                    self._refresh_supabase_token()
                    # Update headers with new token
                    headers["Authorization"] = f"Bearer {self._access_token}"

                    # Retry the request
                    req = Request(
                        url, data=request_body, headers=headers, method="POST"
                    )
                    with urlopen(req, timeout=self.timeout) as response:
                        response_data = response.read()
                        return json.loads(response_data.decode("utf-8"))
                except (HTTPError, URLError, ValueError, KeyError) as refresh_error:
                    logger.warning(
                        "Token refresh failed, continuing with original request: %s",
                        refresh_error,
                        exc_info=True,
                    )
                    # If refresh fails, re-raise the original 401 error
                    raise e
            raise

    def _query_table(
        self,
        table_name: str,
        query_params: Optional[Dict[str, str]] = None,
    ) -> Any:
        """
        Query a Supabase table via PostgREST.

        Args:
            table_name: The name of the table to query
            query_params: Optional dict of PostgREST query parameters
                         (e.g., {"name": "eq.foo", "order": "name"})

        Returns:
            The response data from the query
        """
        if not self._access_token:
            raise ValueError("No access token available. Please login first.")
        if not self._publishable_key:
            raise ValueError("Publishable key not available")

        url = f"{self.host}/supabase/rest/v1/{table_name}"
        if query_params:
            encoded_params = urlencode(query_params)
            url = f"{url}?{encoded_params}"

        headers = {
            "Accept": "application/json",
            "Accept-Profile": "app_data",
            "Apikey": self._publishable_key,
            "Authorization": f"Bearer {self._access_token}",
        }

        def make_query_request() -> Any:
            """Inner function to make the actual query request."""
            req = Request(url, headers=headers, method="GET")
            with urlopen(req, timeout=self.timeout) as response:
                response_data = response.read()
                return json.loads(response_data.decode("utf-8"))

        try:
            return make_query_request()
        except HTTPError as e:
            # Handle 401 Unauthorized with token refresh
            if e.code == 401 and self._access_token and self._refresh_token:
                try:
                    self._refresh_supabase_token()
                    # Update headers with new token
                    headers["Authorization"] = f"Bearer {self._access_token}"

                    # Retry the request
                    req = Request(url, headers=headers, method="GET")
                    with urlopen(req, timeout=self.timeout) as response:
                        response_data = response.read()
                        return json.loads(response_data.decode("utf-8"))
                except (HTTPError, URLError, ValueError, KeyError) as refresh_error:
                    logger.warning(
                        "Token refresh failed, continuing with original request: %s",
                        refresh_error,
                        exc_info=True,
                    )
                    # If refresh fails, re-raise the original 401 error
                    raise e
            raise
