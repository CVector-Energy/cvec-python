import gzip
import json
import logging
import os
import time
import zlib

import brotli  # type: ignore[import-untyped]
from datetime import datetime
from typing import Any, Dict, List, Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin
from urllib.request import Request, urlopen

from cvec.http_cache import MAX_CACHE_ENTRIES, CacheEntry, parse_max_age

from cvec.models.metric import Metric, MetricDataPoint
from cvec.models.span import Span
from cvec.utils.arrow_converter import (
    arrow_to_metric_data_points,
    metric_data_points_to_arrow,
)

logger = logging.getLogger(__name__)


class CVec:
    """
    CVec API Client
    """

    host: Optional[str]
    default_start_at: Optional[datetime]
    default_end_at: Optional[datetime]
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
        default_start_at: Optional[datetime] = None,
        default_end_at: Optional[datetime] = None,
        api_key: Optional[str] = None,
        timeout: Optional[float] = 30,
    ) -> None:
        self.host = host or os.environ.get("CVEC_HOST")
        self.default_start_at = default_start_at
        self.default_end_at = default_end_at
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
    def _read_response(response: Any) -> tuple[bytes, str]:
        """Read and decompress response body.

        Returns:
            Tuple of (decompressed data, content type)
        """
        raw = response.read()
        encoding = response.headers.get("Content-Encoding", "")
        if encoding == "br":
            raw = brotli.decompress(raw)
        elif encoding == "gzip":
            raw = gzip.decompress(raw)
        elif encoding == "deflate":
            raw = zlib.decompress(raw)
        content_type: str = response.headers.get("content-type", "")
        return raw, content_type

    @staticmethod
    def _parse_response_body(response_data: bytes, content_type: str) -> Any:
        """Parse response body based on content type."""
        if content_type == "application/vnd.apache.arrow.stream":
            return response_data
        return json.loads(response_data.decode("utf-8"))

    def _process_response(self, response: Any, url: str, method: str) -> Any:
        """Read, decompress, parse, and optionally cache a response."""
        response_data, content_type = self._read_response(response)
        parsed = self._parse_response_body(response_data, content_type)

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

    def get_spans(
        self,
        name: str,
        start_at: Optional[datetime] = None,
        end_at: Optional[datetime] = None,
        limit: Optional[int] = None,
    ) -> List[Span]:
        """
        Return time spans for a metric. Spans are generated from value changes
        that occur after `start_at` (if specified) and before `end_at` (if specified).
        If `start_at` is `None` (e.g., not provided via argument or class default),
        the query is unbounded at the start. If `end_at` is `None`, it's unbounded at the end.

        Each span represents a period where the metric's value is constant.
        - `value`: The metric's value during the span.
        - `name`: The name of the metric.
        - `raw_start_at`: The timestamp of the value change that initiated this span's value.
          This will be >= `_start_at` if `_start_at` was specified.
        - `raw_end_at`: The timestamp marking the end of this span's constant value.
          For the newest span, the value is `None`. For other spans, it's the raw_start_at of the immediately newer data point, which is next span in the list.
        - `id`: Currently `None`.
        - `metadata`: Currently `None`.

        Returns a list of Span objects, sorted in descending chronological order (newest span first).
        Each Span object has attributes corresponding to the fields listed above.
        If no relevant value changes are found, an empty list is returned.
        The `limit` parameter restricts the number of spans returned.
        """
        _start_at = start_at or self.default_start_at
        _end_at = end_at or self.default_end_at

        params: Dict[str, Any] = {
            "start_at": _start_at.isoformat() if _start_at else None,
            "end_at": _end_at.isoformat() if _end_at else None,
            "limit": limit,
        }

        response_data = self._make_request(
            "GET", f"/api/metrics/spans/{name}", params=params
        )
        return [Span.model_validate(span_data) for span_data in response_data]

    def get_metric_data(
        self,
        names: Optional[List[str]] = None,
        start_at: Optional[datetime] = None,
        end_at: Optional[datetime] = None,
        use_arrow: bool = False,
    ) -> List[MetricDataPoint]:
        """
        Return all data-points within a given [start_at, end_at) interval,
        optionally selecting a given list of metric names.
        Returns a list of MetricDataPoint objects, one for each metric value transition.

        Args:
            names: Optional list of metric names to filter by
            start_at: Optional start time for the query
            end_at: Optional end time for the query
            use_arrow: If True, uses Arrow format for data transfer (more efficient for large datasets)
        """
        _start_at = start_at or self.default_start_at
        _end_at = end_at or self.default_end_at

        params: Dict[str, Any] = {
            "start_at": _start_at.isoformat() if _start_at else None,
            "end_at": _end_at.isoformat() if _end_at else None,
            "names": ",".join(names) if names else None,
        }

        endpoint = "/api/metrics/data/arrow" if use_arrow else "/api/metrics/data"
        response_data = self._make_request("GET", endpoint, params=params)

        if use_arrow:
            return arrow_to_metric_data_points(response_data)
        return [
            MetricDataPoint.model_validate(point_data) for point_data in response_data
        ]

    def get_metric_arrow(
        self,
        names: Optional[List[str]] = None,
        start_at: Optional[datetime] = None,
        end_at: Optional[datetime] = None,
    ) -> bytes:
        """
        Return all data-points within a given [start_at, end_at) interval,
        optionally selecting a given list of metric names.
        Returns Arrow IPC format data that can be read using pyarrow.ipc.open_file.

        Args:
            names: Optional list of metric names to filter by
            start_at: Optional start time for the query
            end_at: Optional end time for the query
        """
        _start_at = start_at or self.default_start_at
        _end_at = end_at or self.default_end_at

        params: Dict[str, Any] = {
            "start_at": _start_at.isoformat() if _start_at else None,
            "end_at": _end_at.isoformat() if _end_at else None,
            "names": ",".join(names) if names else None,
        }

        endpoint = "/api/metrics/data/arrow"
        result = self._make_request("GET", endpoint, params=params)
        assert isinstance(result, bytes)
        return result

    def get_metrics(
        self,
        start_at: Optional[datetime] = None,
        end_at: Optional[datetime] = None,
    ) -> List[Metric]:
        """
        Return a list of metrics that had at least one transition in the given [start_at, end_at) interval.
        All metrics are returned if no start_at and end_at are given.
        """
        _start_at = start_at or self.default_start_at
        _end_at = end_at or self.default_end_at

        params: Dict[str, Any] = {
            "start_at": _start_at.isoformat() if _start_at else None,
            "end_at": _end_at.isoformat() if _end_at else None,
        }

        response_data = self._make_request("GET", "/api/metrics/", params=params)
        return [Metric.model_validate(metric_data) for metric_data in response_data]

    def add_metric_data(
        self,
        data_points: List[MetricDataPoint],
        use_arrow: bool = False,
    ) -> None:
        """
        Add multiple metric data points to the database.

        Args:
            data_points: List of MetricDataPoint objects to add
            use_arrow: If True, uses Arrow format for data transfer (more efficient for large datasets)
        """
        endpoint = "/api/metrics/data/arrow" if use_arrow else "/api/metrics/data"

        if use_arrow:
            arrow_data = metric_data_points_to_arrow(data_points)
            self._make_request(
                "POST",
                endpoint,
                data=arrow_data,
                headers={"Content-Type": "application/vnd.apache.arrow.stream"},
            )
        else:
            data_dicts: List[Dict[str, Any]] = [
                point.model_dump(mode="json") for point in data_points
            ]
            self._make_request("POST", endpoint, json_data=data_dicts)  # type: ignore[arg-type]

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
