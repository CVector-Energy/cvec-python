import os
import socket
import threading
import time
from typing import Any
from unittest.mock import patch

import pytest

from cvec import CVec


def mock_fetch_config_side_effect(instance: CVec) -> str:
    """Side effect for _fetch_config mock that sets tenant_id."""
    instance._tenant_id = 1
    return "test_publishable_key"


class TestCVecConstructor:
    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_constructor_with_arguments(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test CVec constructor with all arguments provided."""
        client = CVec(
            host="https://test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        assert client.host == "https://test_host"
        assert client._publishable_key == "test_publishable_key"
        assert client._api_key == "cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_constructor_adds_https_scheme(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test CVec constructor adds https:// scheme if not provided."""
        client = CVec(
            host="example.cvector.dev",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        assert client.host == "https://example.cvector.dev"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_constructor_preserves_https_scheme(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test CVec constructor preserves https:// scheme if already provided."""
        client = CVec(
            host="https://example.cvector.dev",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        assert client.host == "https://example.cvector.dev"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_constructor_preserves_http_scheme(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test CVec constructor preserves http:// scheme if provided."""
        client = CVec(
            host="http://localhost:3000",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        assert client.host == "http://localhost:3000"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    @patch.dict(
        os.environ,
        {
            "CVEC_HOST": "env_host",
            "CVEC_API_KEY": "cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        },
        clear=True,
    )
    def test_constructor_with_env_vars(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test CVec constructor with environment variables."""
        client = CVec()
        assert client.host == "https://env_host"
        assert client._publishable_key == "test_publishable_key"
        assert client._api_key == "cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    @patch.dict(os.environ, {}, clear=True)
    def test_constructor_missing_host_raises_value_error(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test CVec constructor raises ValueError if host is missing."""
        with pytest.raises(
            ValueError,
            match="CVEC_HOST must be set either as an argument or environment variable",
        ):
            CVec(api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O")

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    @patch.dict(os.environ, {}, clear=True)
    def test_constructor_missing_api_key_raises_value_error(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test CVec constructor raises ValueError if api_key is missing."""
        with pytest.raises(
            ValueError,
            match="CVEC_API_KEY must be set either as an argument or environment variable",
        ):
            CVec(host="test_host")

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_constructor_args_override_env_vars(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test CVec constructor arguments override environment variables."""
        with patch.dict(
            os.environ,
            {
                "CVEC_HOST": "env_host",
                "CVEC_API_KEY": "cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
            },
            clear=True,
        ):
            client = CVec(
                host="arg_host",
                api_key="cva_differentKeyKALxMnxUdI9hanF0TBPvvvr1",
            )
            assert client.host == "https://arg_host"
            assert client._api_key == "cva_differentKeyKALxMnxUdI9hanF0TBPvvvr1"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_construct_email_from_api_key(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test email construction from API key."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        email = client._construct_email_from_api_key()
        assert email == "cva+hHs0@cvector.app"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_construct_email_from_api_key_invalid_format(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test email construction with invalid API key format."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        client._api_key = "invalid_key"
        with pytest.raises(ValueError, match="API key must start with 'cva_'"):
            client._construct_email_from_api_key()

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_construct_email_from_api_key_invalid_length(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test email construction with invalid API key length."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        client._api_key = "cva_short"
        with pytest.raises(
            ValueError, match="API key invalid length. Expected cva_ \\+ 36 symbols."
        ):
            client._construct_email_from_api_key()


class TestCVecTimeout:
    """Test that HTTP requests respect the timeout parameter."""

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_default_timeout_is_set(self, mock_fetch_key: Any, mock_login: Any) -> None:
        """Test that the default timeout is 30 seconds."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        assert client.timeout == 30

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_custom_timeout_is_set(self, mock_fetch_key: Any, mock_login: Any) -> None:
        """Test that a custom timeout can be provided."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
            timeout=60,
        )
        assert client.timeout == 60

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_none_timeout_disables_timeout(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test that timeout=None disables the timeout."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
            timeout=None,
        )
        assert client.timeout is None

    def test_make_request_times_out_on_hung_server(self) -> None:
        """Test that _make_request raises when the server hangs."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = srv.getsockname()[1]

        def accept_and_hang() -> None:
            conn, _ = srv.accept()
            time.sleep(30)
            conn.close()
            srv.close()

        t = threading.Thread(target=accept_and_hang, daemon=True)
        t.start()

        with (
            patch.object(CVec, "_login_with_supabase", return_value=None),
            patch.object(
                CVec,
                "_fetch_config",
                autospec=True,
                side_effect=mock_fetch_config_side_effect,
            ),
        ):
            client = CVec(
                host=f"http://127.0.0.1:{port}",
                api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
                timeout=2,
            )
            client._access_token = "fake_token"

            start = time.time()
            with pytest.raises(OSError):
                client._make_request("GET", "/api/test")
            elapsed = time.time() - start

            assert elapsed < 5, f"Expected timeout around 2s, took {elapsed:.1f}s"

        srv.close()
