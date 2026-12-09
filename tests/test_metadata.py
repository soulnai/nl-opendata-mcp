"""
Tests for dataset metadata tools.
"""
import pytest
import json
import sys
import os

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mcp.server.mcpserver.exceptions import ToolError
from nl_opendata_mcp import server
from nl_opendata_mcp.models import (
    GetMetadataInput,
    MetadataType,
)

# Every test in this module makes live HTTP calls to the CBS OData API.
pytestmark = pytest.mark.live


def get_fn(tool):
    """Extract callable from FunctionTool wrapper."""
    return tool.fn if hasattr(tool, 'fn') else tool


TEST_DATASET_ID = "85313NED"


@pytest.mark.asyncio
async def test_unified_metadata_info():
    """Test unified metadata tool - info type."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(dataset_id=TEST_DATASET_ID, metadata_type=MetadataType.INFO)
    result = await fn(params)

    assert result is not None
    assert len(result) > 0


@pytest.mark.asyncio
async def test_unified_metadata_structure():
    """Test unified metadata tool - structure type."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(dataset_id=TEST_DATASET_ID, metadata_type=MetadataType.STRUCTURE)
    result = await fn(params)

    assert result is not None
    # Should be CSV format with column info
    assert "Key" in result or "Type" in result or "No metadata" in result


@pytest.mark.asyncio
async def test_unified_metadata_endpoints():
    """Test unified metadata tool - endpoints type."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(dataset_id=TEST_DATASET_ID, metadata_type=MetadataType.ENDPOINTS)
    result = await fn(params)

    assert result is not None
    # Should be JSON
    try:
        data = json.loads(result)
        assert isinstance(data, dict)
    except json.JSONDecodeError:
        pytest.fail("Expected JSON output for endpoints")


@pytest.mark.asyncio
async def test_unified_metadata_dimensions():
    """Test unified metadata tool - dimensions type."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(
        dataset_id=TEST_DATASET_ID,
        metadata_type=MetadataType.DIMENSIONS,
        endpoint_name="Geslacht"
    )
    result = await fn(params)

    assert result is not None
    # Should contain dimension info with codes
    assert "DIMENSION" in result or "Code" in result or "not found" in result.lower()


@pytest.mark.asyncio
async def test_unified_metadata_dimensions_missing_endpoint():
    """Test unified metadata tool - dimensions without endpoint_name raises ToolError."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(
        dataset_id=TEST_DATASET_ID,
        metadata_type=MetadataType.DIMENSIONS
    )
    with pytest.raises(ToolError) as exc_info:
        await fn(params)

    message = str(exc_info.value)
    assert "endpoint_name" in message.lower()
    assert "required" in message.lower()


@pytest.mark.asyncio
async def test_unified_metadata_custom():
    """Test unified metadata tool - custom endpoint."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(
        dataset_id=TEST_DATASET_ID,
        metadata_type=MetadataType.CUSTOM,
        endpoint_name="DataProperties"
    )
    result = await fn(params)

    assert result is not None


@pytest.mark.asyncio
async def test_unified_metadata_custom_missing_endpoint():
    """Test unified metadata tool - custom without endpoint_name raises ToolError."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(
        dataset_id=TEST_DATASET_ID,
        metadata_type=MetadataType.CUSTOM
    )
    with pytest.raises(ToolError) as exc_info:
        await fn(params)

    message = str(exc_info.value)
    assert "endpoint_name" in message.lower()
    assert "required" in message.lower()


@pytest.mark.asyncio
async def test_unified_metadata_dimensions_injection_blocked():
    """A query-string injection in endpoint_name must raise ToolError, not reach the API."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(
        dataset_id=TEST_DATASET_ID,
        metadata_type=MetadataType.DIMENSIONS,
        endpoint_name="Geslacht?$top=999999"
    )
    with pytest.raises(ToolError) as exc_info:
        await fn(params)

    message = str(exc_info.value)
    assert "invalid" in message.lower()
    assert "identifier" in message.lower()


@pytest.mark.asyncio
async def test_unified_metadata_custom_traversal_blocked():
    """Path traversal in endpoint_name must raise ToolError."""
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(
        dataset_id=TEST_DATASET_ID,
        metadata_type=MetadataType.CUSTOM,
        endpoint_name="../x"
    )
    with pytest.raises(ToolError) as exc_info:
        await fn(params)

    message = str(exc_info.value)
    assert "invalid" in message.lower()
    assert "identifier" in message.lower()