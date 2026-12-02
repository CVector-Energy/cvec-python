import os
import socket
import threading
import time
from typing import Any
from unittest.mock import patch

import pytest

from cvec import CVec, EAVFilter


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


class TestEAVFilter:
    def test_eav_filter_with_column_name(self) -> None:
        """Test EAVFilter with column_name."""
        filter_obj = EAVFilter(column_name="Date")
        assert filter_obj.column_name == "Date"
        assert filter_obj.column_id is None

    def test_eav_filter_with_column_id(self) -> None:
        """Test EAVFilter with column_id."""
        filter_obj = EAVFilter(column_id="MTnaC")
        assert filter_obj.column_id == "MTnaC"
        assert filter_obj.column_name is None

    def test_eav_filter_numeric_range(self) -> None:
        """Test EAVFilter with numeric range."""
        filter_obj = EAVFilter(column_name="Date", numeric_min=100, numeric_max=200)
        assert filter_obj.column_name == "Date"
        assert filter_obj.numeric_min == 100
        assert filter_obj.numeric_max == 200

    def test_eav_filter_string_value(self) -> None:
        """Test EAVFilter with string value."""
        filter_obj = EAVFilter(column_name="Status", string_value="failure")
        assert filter_obj.column_name == "Status"
        assert filter_obj.string_value == "failure"

    def test_eav_filter_boolean_value(self) -> None:
        """Test EAVFilter with boolean value."""
        filter_obj = EAVFilter(column_name="Is Active", boolean_value=False)
        assert filter_obj.column_name == "Is Active"
        assert filter_obj.boolean_value is False

    def test_eav_filter_requires_column_identifier(self) -> None:
        """Test EAVFilter raises error when neither column_name nor column_id."""
        with pytest.raises(ValueError, match="Either column_name or column_id"):
            EAVFilter(numeric_min=100)

    def test_eav_filter_rejects_both_identifiers(self) -> None:
        """Test EAVFilter raises error when both column_name and column_id."""
        with pytest.raises(ValueError, match="Only one of column_name or column_id"):
            EAVFilter(column_name="Date", column_id="MTnaC")


class TestCVecSelectFromEAV:
    """Tests for select_from_eav using table_name and column_names."""

    def _mock_query_table(
        self, table_id: str = "7a80f3a2-6fa1-43ce-8483-76bd00dc93c6"
    ) -> Any:
        """Create a mock for _query_table that returns table and column data."""

        def mock_query(
            table_name: str, query_params: dict[str, str] | None = None
        ) -> Any:
            if table_name == "eav_tables":
                return [{"id": table_id, "tenant_id": 1, "name": "Test Table"}]
            elif table_name == "eav_columns":
                return [
                    {
                        "eav_table_id": table_id,
                        "eav_column_id": "col1_id",
                        "name": "Column 1",
                        "type": "number",
                    },
                    {
                        "eav_table_id": table_id,
                        "eav_column_id": "col2_id",
                        "name": "Column 2",
                        "type": "string",
                    },
                    {
                        "eav_table_id": table_id,
                        "eav_column_id": "is_active_id",
                        "name": "Is Active",
                        "type": "boolean",
                    },
                ]
            return []

        return mock_query

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_basic(self, mock_fetch_key: Any, mock_login: Any) -> None:
        """Test select_from_eav with no filters."""
        # Response uses column IDs
        rpc_response = [
            {"id": "row1", "col1_id": 100.5, "col2_id": "value1"},
            {"id": "row2", "col1_id": 200.0, "col2_id": "value2"},
        ]
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        client._query_table = self._mock_query_table()  # type: ignore[method-assign]
        client._call_rpc = lambda *args, **kwargs: rpc_response  # type: ignore[method-assign]

        result = client.select_from_eav(
            table_name="Test Table",
        )

        # Result should have column names, not IDs
        assert len(result) == 2
        assert result[0]["id"] == "row1"
        assert result[0]["Column 1"] == 100.5
        assert result[1]["Column 2"] == "value2"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_with_column_names(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav with specific column_names."""
        rpc_response = [
            {"id": "row1", "col1_id": 100.5},
            {"id": "row2", "col1_id": 200.0},
        ]
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        captured_params: dict[str, Any] = {}

        def mock_call_rpc(name: str, params: Any) -> Any:
            captured_params.update(params)
            return rpc_response

        client._query_table = self._mock_query_table()  # type: ignore[method-assign]
        client._call_rpc = mock_call_rpc  # type: ignore[assignment, method-assign]

        result = client.select_from_eav(
            table_name="Test Table",
            column_names=["Column 1"],
        )

        assert len(result) == 2
        # Should translate column name to column ID for the RPC call
        assert captured_params["column_ids"] == ["col1_id"]

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_with_filters(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav with filters."""
        rpc_response = [
            {"id": "row1", "col1_id": 150.0, "col2_id": "ACTIVE"},
        ]
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        captured_params: dict[str, Any] = {}

        def mock_call_rpc(name: str, params: Any) -> Any:
            captured_params.update(params)
            return rpc_response

        client._query_table = self._mock_query_table()  # type: ignore[method-assign]
        client._call_rpc = mock_call_rpc  # type: ignore[assignment, method-assign]

        filters = [
            EAVFilter(column_name="Column 1", numeric_min=100, numeric_max=200),
            EAVFilter(column_name="Column 2", string_value="ACTIVE"),
        ]

        result = client.select_from_eav(
            table_name="Test Table",
            filters=filters,
        )

        assert len(result) == 1
        assert result[0]["Column 1"] == 150.0
        # Filters should use column IDs in RPC call
        assert captured_params["filters"] == [
            {"column_id": "col1_id", "numeric_min": 100, "numeric_max": 200},
            {"column_id": "col2_id", "string_value": "ACTIVE"},
        ]

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_with_boolean_filter(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav with boolean filter."""
        rpc_response = [
            {"id": "row1", "is_active_id": True},
        ]
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        captured_params: dict[str, Any] = {}

        def mock_call_rpc(name: str, params: Any) -> Any:
            captured_params.update(params)
            return rpc_response

        client._query_table = self._mock_query_table()  # type: ignore[method-assign]
        client._call_rpc = mock_call_rpc  # type: ignore[assignment, method-assign]

        filters = [EAVFilter(column_name="Is Active", boolean_value=True)]

        result = client.select_from_eav(
            table_name="Test Table",
            filters=filters,
        )

        assert len(result) == 1
        assert captured_params["filters"] == [
            {"column_id": "is_active_id", "boolean_value": True}
        ]

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_empty_result(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav with empty result."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        client._query_table = self._mock_query_table()  # type: ignore[method-assign]
        client._call_rpc = lambda *args, **kwargs: []  # type: ignore[method-assign]

        result = client.select_from_eav(
            table_name="Test Table",
        )

        assert result == []

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_table_not_found(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav raises error when table not found."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        client._query_table = lambda *args, **kwargs: []  # type: ignore[method-assign]

        with pytest.raises(ValueError, match="Table 'Unknown Table' not found"):
            client.select_from_eav(
                table_name="Unknown Table",
            )

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_column_not_found(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav raises error when column not found."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        client._query_table = self._mock_query_table()  # type: ignore[method-assign]

        with pytest.raises(
            ValueError, match="Column 'Unknown Column' not found in table 'Test Table'"
        ):
            client.select_from_eav(
                table_name="Test Table",
                column_names=["Unknown Column"],
            )


class TestCVecSelectFromEAVId:
    """Tests for select_from_eav_id using table_id and column_ids directly."""

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_id_basic(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav_id with no filters."""
        rpc_response = [
            {"id": "row1", "col1_id": 100.5, "col2_id": "value1"},
            {"id": "row2", "col1_id": 200.0, "col2_id": "value2"},
        ]
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        client._call_rpc = lambda *args, **kwargs: rpc_response  # type: ignore[method-assign]

        result = client.select_from_eav_id(
            table_id="7a80f3a2-6fa1-43ce-8483-76bd00dc93c6",
        )

        # Result keeps column IDs (no name translation)
        assert len(result) == 2
        assert result[0]["id"] == "row1"
        assert result[0]["col1_id"] == 100.5
        assert result[1]["col2_id"] == "value2"

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_id_with_column_ids(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav_id with specific column_ids."""
        rpc_response = [
            {"id": "row1", "col1_id": 100.5},
        ]
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        captured_params: dict[str, Any] = {}

        def mock_call_rpc(name: str, params: Any) -> Any:
            captured_params.update(params)
            return rpc_response

        client._call_rpc = mock_call_rpc  # type: ignore[assignment, method-assign]

        result = client.select_from_eav_id(
            table_id="7a80f3a2-6fa1-43ce-8483-76bd00dc93c6",
            column_ids=["col1_id"],
        )

        assert len(result) == 1
        assert captured_params["column_ids"] == ["col1_id"]

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_id_with_filters(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav_id with filters using column_id."""
        rpc_response = [
            {"id": "row1", "col1_id": 150.0, "col2_id": "ACTIVE"},
        ]
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        captured_params: dict[str, Any] = {}

        def mock_call_rpc(name: str, params: Any) -> Any:
            captured_params.update(params)
            return rpc_response

        client._call_rpc = mock_call_rpc  # type: ignore[assignment, method-assign]

        filters = [
            EAVFilter(column_id="col1_id", numeric_min=100, numeric_max=200),
            EAVFilter(column_id="col2_id", string_value="ACTIVE"),
        ]

        result = client.select_from_eav_id(
            table_id="7a80f3a2-6fa1-43ce-8483-76bd00dc93c6",
            filters=filters,
        )

        assert len(result) == 1
        assert captured_params["filters"] == [
            {"column_id": "col1_id", "numeric_min": 100, "numeric_max": 200},
            {"column_id": "col2_id", "string_value": "ACTIVE"},
        ]

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_id_rejects_column_name_filter(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav_id raises error when filter uses column_name."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )

        filters = [EAVFilter(column_name="Column 1", numeric_min=100)]

        with pytest.raises(
            ValueError, match="Filters for select_from_eav_id must use column_id"
        ):
            client.select_from_eav_id(
                table_id="7a80f3a2-6fa1-43ce-8483-76bd00dc93c6",
                filters=filters,
            )

    @patch.object(CVec, "_login_with_supabase", return_value=None)
    @patch.object(
        CVec, "_fetch_config", autospec=True, side_effect=mock_fetch_config_side_effect
    )
    def test_select_from_eav_id_empty_result(
        self, mock_fetch_key: Any, mock_login: Any
    ) -> None:
        """Test select_from_eav_id with empty result."""
        client = CVec(
            host="test_host",
            api_key="cva_hHs0CbkKALxMnxUdI9hanF0TBPvvvr1HjG6O",
        )
        client._call_rpc = lambda *args, **kwargs: []  # type: ignore[method-assign]

        result = client.select_from_eav_id(
            table_id="7a80f3a2-6fa1-43ce-8483-76bd00dc93c6",
        )

        assert result == []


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
