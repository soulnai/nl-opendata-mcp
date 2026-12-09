"""
Tests for input validation and security functions.
"""
import pytest
import sys
import os

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pydantic import ValidationError as PydanticValidationError

from nl_opendata_mcp.models import QueryDatasetInput, SaveDatasetInput
from nl_opendata_mcp.utils import (
    validate_dataset_id,
    validate_odata_identifier,
    sanitize_odata_filter,
    sanitize_select_columns,
    safe_join_path,
    ValidationError,
)


class TestDatasetIdValidation:
    """Tests for dataset ID validation."""

    def test_valid_cbs_id(self):
        """Test valid CBS dataset ID."""
        result = validate_dataset_id("85313NED")
        assert result == "85313NED"

    def test_valid_id_with_underscores(self):
        """Test valid ID with underscores."""
        result = validate_dataset_id("test_dataset_123")
        assert result == "test_dataset_123"

    def test_valid_id_with_hyphens(self):
        """Test valid ID with hyphens."""
        result = validate_dataset_id("groningen-parkeervakken")
        assert result == "groningen-parkeervakken"

    def test_strips_whitespace(self):
        """Test that whitespace is stripped."""
        result = validate_dataset_id("  85313NED  ")
        assert result == "85313NED"

    def test_empty_id_raises(self):
        """Test that empty ID raises error."""
        with pytest.raises(ValidationError):
            validate_dataset_id("")

    def test_whitespace_only_raises(self):
        """Test that whitespace-only raises error."""
        with pytest.raises(ValidationError):
            validate_dataset_id("   ")

    def test_invalid_characters_raises(self):
        """Test that invalid characters raise error."""
        with pytest.raises(ValidationError):
            validate_dataset_id("test/path")

    def test_semicolon_raises(self):
        """Test that semicolons raise error."""
        with pytest.raises(ValidationError):
            validate_dataset_id("test;injection")


class TestODataFilterSanitization:
    """Tests for OData filter sanitization."""

    def test_none_returns_none(self):
        """Test that None input returns None."""
        assert sanitize_odata_filter(None) is None

    def test_empty_returns_none(self):
        """Test that empty string returns None."""
        assert sanitize_odata_filter("") is None

    def test_valid_eq_filter(self):
        """Test valid eq filter."""
        result = sanitize_odata_filter("Perioden eq '2023JJ00'")
        assert result == "Perioden eq '2023JJ00'"

    def test_valid_substringof(self):
        """Test valid substringof filter."""
        result = sanitize_odata_filter("substringof('Amsterdam', RegioS)")
        assert "substringof" in result

    def test_valid_and_or(self):
        """Test valid and/or filter."""
        result = sanitize_odata_filter("Field1 eq 'a' and Field2 eq 'b'")
        assert result is not None

    def test_dangerous_characters_raise(self):
        """Test that dangerous characters raise error."""
        with pytest.raises(ValidationError):
            sanitize_odata_filter("Field eq 'value'; DROP TABLE users")

    def test_unbalanced_parens_raise(self):
        """Test that unbalanced parentheses raise error."""
        with pytest.raises(ValidationError):
            sanitize_odata_filter("substringof('test', Field")

    def test_unbalanced_quotes_raise(self):
        """Test that unbalanced quotes raise error."""
        with pytest.raises(ValidationError):
            sanitize_odata_filter("Field eq 'unclosed")

    def test_too_long_filter_raises(self):
        """Test that very long filter raises error."""
        long_filter = "Field eq '" + "x" * 3000 + "'"
        with pytest.raises(ValidationError):
            sanitize_odata_filter(long_filter)


class TestColumnNameSanitization:
    """Tests for column name sanitization."""

    def test_valid_column_name(self):
        """Test valid column name."""
        result = sanitize_select_columns(["Column1", "Column2"])
        assert result == ["Column1", "Column2"]

    def test_none_returns_none(self):
        """Test that None returns None."""
        assert sanitize_select_columns(None) is None

    def test_strips_whitespace(self):
        """Test that whitespace is stripped."""
        result = sanitize_select_columns(["  Column1  "])
        assert result == ["Column1"]

    def test_underscore_allowed(self):
        """Test that underscores are allowed."""
        result = sanitize_select_columns(["my_column"])
        assert result == ["my_column"]

    def test_empty_name_raises(self):
        """Test that empty column name raises error."""
        with pytest.raises(ValidationError):
            sanitize_select_columns([""])

    def test_invalid_characters_raise(self):
        """Test that invalid characters raise error."""
        with pytest.raises(ValidationError):
            sanitize_select_columns(["column; DROP TABLE"])


class TestPathTraversalProtection:
    """Tests for path traversal protection."""

    def test_simple_filename(self):
        """Test simple filename."""
        result = safe_join_path("/base/dir", "file.csv")
        assert result.endswith("file.csv")
        assert "/base/dir" in result or "\\base\\dir" in result

    def test_path_traversal_blocked(self):
        """Test that path traversal is blocked."""
        # Should strip path components
        result = safe_join_path("/base/dir", "../../../etc/passwd")
        assert "passwd" in result
        assert result.startswith("/base/dir") or "base" in result

    def test_absolute_path_blocked(self):
        """Test that absolute paths are blocked."""
        result = safe_join_path("/base/dir", "/etc/passwd")
        assert "passwd" in result
        # Should only keep basename
        assert not result.startswith("/etc")

    def test_empty_filename_raises(self):
        """Test that empty filename raises error."""
        with pytest.raises(ValidationError):
            safe_join_path("/base/dir", "")

    def test_dotfile_blocked(self):
        """Test that dotfiles are blocked."""
        with pytest.raises(ValidationError):
            safe_join_path("/base/dir", ".hidden")

    def test_null_byte_blocked(self):
        """Test that null bytes are blocked."""
        with pytest.raises(ValidationError):
            safe_join_path("/base/dir", "file\x00.csv")


class TestODataIdentifierValidation:
    """Tests for OData endpoint/dimension name validation."""

    def test_valid_identifier(self):
        """Test valid dimension name."""
        assert validate_odata_identifier("Geslacht") == "Geslacht"

    def test_valid_identifier_with_digits_and_underscore(self):
        """Test valid name with digits and underscore."""
        assert validate_odata_identifier("SoortRegio_2") == "SoortRegio_2"

    def test_strips_whitespace(self):
        """Test that whitespace is stripped."""
        assert validate_odata_identifier("  Perioden  ") == "Perioden"

    def test_query_injection_raises(self):
        """Test that a query-string injection raises."""
        with pytest.raises(ValidationError):
            validate_odata_identifier("Geslacht?$top=999999")

    def test_path_traversal_raises(self):
        """Test that path traversal raises."""
        with pytest.raises(ValidationError):
            validate_odata_identifier("../x")

    def test_empty_raises(self):
        """Test that an empty name raises."""
        with pytest.raises(ValidationError):
            validate_odata_identifier("")

    def test_space_raises(self):
        """Test that a name with a space raises."""
        with pytest.raises(ValidationError):
            validate_odata_identifier("My Dimension")


class TestSaveDatasetTopBound:
    """SaveDatasetInput.top must be bounded, like QueryDatasetInput.top."""

    def test_top_above_max_raises(self):
        """Test that top above 10000 raises."""
        with pytest.raises(PydanticValidationError):
            SaveDatasetInput(dataset_id="85313NED", file_name="x.csv", top=10001)

    def test_top_at_max_ok(self):
        """Test that top at the maximum is accepted."""
        params = SaveDatasetInput(dataset_id="85313NED", file_name="x.csv", top=10000)
        assert params.top == 10000


class TestFilterQueryParamInjection:
    """A filter containing '&' must not inject extra query parameters."""

    @pytest.mark.asyncio
    async def test_injected_filter_stays_in_filter_value(self, monkeypatch):
        """The injected filter must travel as a single encoded $filter value."""
        import httpx

        from nl_opendata_mcp.tools import query as query_module

        captured = {}

        async def fake_fetch(url, params=None, **kwargs):
            captured["url"] = url
            captured["params"] = params

            class FakeResponse:
                def json(self):
                    return {"value": []}

            return FakeResponse()

        monkeypatch.setattr(query_module, "fetch_with_retry", fake_fetch)

        params = QueryDatasetInput(
            dataset_id="85313NED",
            top=5,
            filter="Geslacht eq 'T001038'&$top=999999",
        )
        result = await query_module.cbs_query_dataset(params)

        # Empty result short-circuits before translation, so no network is used.
        assert result == "No records found."

        sent = captured["params"]
        # Exactly the intended options - nothing was injected.
        assert set(sent) == {"$format", "$top", "$skip", "$filter"}
        assert sent["$top"] == 5
        # The injection is intact inside the filter value...
        assert sent["$filter"] == "Geslacht eq 'T001038'&$top=999999"
        # ...and URL-encoding keeps it there: the final query string has
        # exactly four parameters and the filter value round-trips.
        final_url = httpx.URL(captured["url"], params=sent)
        assert len(final_url.params) == 4
        assert final_url.params["$filter"] == "Geslacht eq 'T001038'&$top=999999"
