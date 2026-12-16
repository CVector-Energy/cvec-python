"""Tests for token refresh functionality."""

import time
from typing import Any
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import pytest

from cvec import CVec
from cvec.http_cache import CacheEntry


def mock_fetch_config_side_effect(instance: CVec) -> str:
    """Side effect for _fetch_config mock that sets tenant_id."""
    instance._tenant_id = 1
    return "test_publishable_key"


class TestTokenRefresh:
    """Test cases for automatic token refresh functionality."""

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    @patch("cvec.cvec.urlopen")
    def test_token_refresh_on_401(
        self,
        mock_urlopen: Any,
        mock_fetch_key: Any,
        mock_login: Any,
    ) -> None:
        """Test that token refresh is triggered on 401 Unauthorized."""
        client = CVec(
            host="https://test.example.com",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        client._access_token = "expired_token"
        client._refresh_token = "valid_refresh_token"

        http_error_401 = HTTPError(
            url="https://test.example.com/api/items",
            code=401,
            msg="Unauthorized",
            hdrs={},  # type: ignore[arg-type]
            fp=None,
        )

        # Mock successful response after refresh
        mock_success_response = Mock()
        mock_success_response.read.return_value = b"[]"
        mock_success_response.headers = {"content-type": "application/json"}
        mock_success_response.__enter__ = Mock(return_value=mock_success_response)
        mock_success_response.__exit__ = Mock(return_value=False)

        mock_urlopen.side_effect = [
            http_error_401,
            mock_success_response,
        ]

        # Mock refresh method
        refresh_called: list[bool] = []

        def mock_refresh() -> None:
            refresh_called.append(True)
            client._access_token = "new_token"

        with patch.object(client, "_refresh_supabase_token", side_effect=mock_refresh):
            # Execute request
            result = client._make_request("GET", "/api/items")

        # Verify refresh was called
        assert len(refresh_called) == 1
        assert client._access_token == "new_token"
        assert result == []

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    @patch("cvec.cvec.urlopen")
    def test_token_refresh_handles_network_errors_gracefully(
        self,
        mock_urlopen: Any,
        mock_fetch_key: Any,
        mock_login: Any,
    ) -> None:
        """Test that network errors during refresh don't crash, returns original error."""
        from urllib.error import URLError

        client = CVec(
            host="https://test.example.com",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        client._access_token = "expired_token"
        client._refresh_token = "valid_refresh_token"

        # Mock 401 error response
        http_error_401 = HTTPError(
            url="https://test.example.com/api/items",
            code=401,
            msg="Unauthorized",
            hdrs={},  # type: ignore[arg-type]
            fp=None,
        )

        mock_urlopen.side_effect = http_error_401

        # Mock refresh to raise network error
        def mock_refresh_with_error() -> None:
            raise URLError("Network unreachable")

        with patch.object(
            client, "_refresh_supabase_token", side_effect=mock_refresh_with_error
        ):
            # Should not crash, should raise the original 401 error
            with pytest.raises(HTTPError) as exc_info:
                client._make_request("GET", "/api/items")
            assert exc_info.value.code == 401

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    @patch("cvec.cvec.urlopen")
    def test_token_refresh_handles_missing_refresh_token(
        self,
        mock_urlopen: Any,
        mock_fetch_key: Any,
        mock_login: Any,
    ) -> None:
        """Test that missing refresh token is handled gracefully."""
        client = CVec(
            host="https://test.example.com",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        client._access_token = "expired_token"
        client._refresh_token = "valid_refresh_token"

        http_error_401 = HTTPError(
            url="https://test.example.com/api/items",
            code=401,
            msg="Unauthorized",
            hdrs={},  # type: ignore[arg-type]
            fp=None,
        )

        mock_urlopen.side_effect = http_error_401

        # Mock refresh to raise ValueError (missing refresh token)
        def mock_refresh_with_error() -> None:
            raise ValueError("No refresh token available")

        with patch.object(
            client, "_refresh_supabase_token", side_effect=mock_refresh_with_error
        ):
            # Should not crash, should raise the original 401 error
            with pytest.raises(HTTPError) as exc_info:
                client._make_request("GET", "/api/items")
            assert exc_info.value.code == 401

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    @patch("cvec.cvec.urlopen")
    def test_token_refresh_retry_304_returns_cached_data(
        self,
        mock_urlopen: Any,
        mock_fetch_key: Any,
        mock_login: Any,
    ) -> None:
        """A 304 on the retry after token refresh serves the cached entry."""
        client = CVec(
            host="https://test.example.com",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        client._access_token = "expired_token"
        client._refresh_token = "valid_refresh_token"

        # Stale cache entry with an ETag
        url = "https://test.example.com/api/items"
        old_stored_at = time.monotonic() - 400
        client._cache[url] = CacheEntry(
            data=[{"id": 1}],
            etag='"etag1"',
            max_age=300,
            stored_at=old_stored_at,
        )

        http_error_401 = HTTPError(
            url=url,
            code=401,
            msg="Unauthorized",
            hdrs={},  # type: ignore[arg-type]
            fp=None,
        )
        http_error_304 = HTTPError(
            url=url,
            code=304,
            msg="Not Modified",
            hdrs={},  # type: ignore[arg-type]
            fp=None,
        )
        mock_urlopen.side_effect = [http_error_401, http_error_304]

        def mock_refresh() -> None:
            client._access_token = "new_token"

        with patch.object(client, "_refresh_supabase_token", side_effect=mock_refresh):
            result = client._make_request("GET", "/api/items")

        assert result == [{"id": 1}]
        assert client._cache[url].stored_at > old_stored_at
        # The retry carried the new token and the conditional header
        retry_req = mock_urlopen.call_args[0][0]
        assert retry_req.get_header("Authorization") == "Bearer new_token"
        assert retry_req.get_header("If-none-match") == '"etag1"'

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    @patch("cvec.cvec.urlopen")
    def test_token_refresh_retry_non_304_error_raises_original_401(
        self,
        mock_urlopen: Any,
        mock_fetch_key: Any,
        mock_login: Any,
    ) -> None:
        """A non-304 error on the retry still raises the original 401."""
        client = CVec(
            host="https://test.example.com",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        client._access_token = "expired_token"
        client._refresh_token = "valid_refresh_token"

        url = "https://test.example.com/api/items"
        old_stored_at = time.monotonic() - 400
        client._cache[url] = CacheEntry(
            data=[{"id": 1}],
            etag='"etag1"',
            max_age=300,
            stored_at=old_stored_at,
        )

        http_error_401 = HTTPError(
            url=url,
            code=401,
            msg="Unauthorized",
            hdrs={},  # type: ignore[arg-type]
            fp=None,
        )
        http_error_500 = HTTPError(
            url=url,
            code=500,
            msg="Internal Server Error",
            hdrs={},  # type: ignore[arg-type]
            fp=None,
        )
        mock_urlopen.side_effect = [http_error_401, http_error_500]

        with patch.object(client, "_refresh_supabase_token"):
            with pytest.raises(HTTPError) as exc_info:
                client._make_request("GET", "/api/items")

        assert exc_info.value is http_error_401
        # The cache entry is untouched
        assert client._cache[url].stored_at == old_stored_at
