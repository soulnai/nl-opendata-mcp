"""
Tests for dataset export tools (save to CSV).

The live tests below make real HTTP calls to the CBS OData API and use the
real downloads folder (cleaned up afterwards). The failure test is hermetic:
it monkeypatches the HTTP client and points downloads_path at tmp_path.
No test touches the per-user cache folder.
"""
import os
import sys

import pytest

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mcp.server.mcpserver.exceptions import ToolError

from nl_opendata_mcp import server
from nl_opendata_mcp.models import SaveDatasetInput
from nl_opendata_mcp.config import get_settings
from nl_opendata_mcp.services.http_client import HTTPClientManager

TEST_DATASET_ID = "85313NED"
OTHER_DATASET_ID = "37230ned"


def get_fn(tool):
    """Extract callable from FunctionTool wrapper."""
    return tool.fn if hasattr(tool, 'fn') else tool


@pytest.fixture
def settings():
    return get_settings()


def _first_line(path):
    with open(path, "r", encoding="utf-8") as f:
        return f.readline().strip()


@pytest.mark.live
@pytest.mark.asyncio
async def test_save_dataset_basic(settings):
    """Test saving dataset to CSV."""
    fn = get_fn(server.cbs_save_dataset)
    path = "test_save_basic.csv"
    full_path = os.path.abspath(os.path.join(settings.downloads_path, path))

    # Ensure clean state
    if os.path.exists(full_path):
        os.remove(full_path)

    try:
        params = SaveDatasetInput(dataset_id=TEST_DATASET_ID, file_name=path, top=10)
        result = await fn(params)

        assert "saved" in result.lower() or "error" in result.lower()
        if "saved" in result.lower():
            assert os.path.exists(full_path)
    finally:
        # Cleanup
        if os.path.exists(full_path):
            os.remove(full_path)


@pytest.mark.live
@pytest.mark.asyncio
async def test_save_dataset_replaces_existing_file(settings):
    """Saving to an existing file name always fetches fresh data and replaces
    the file (there is no dataset cache anymore)."""
    fn = get_fn(server.cbs_save_dataset)
    path = "test_replace_check.csv"
    full_path = os.path.abspath(os.path.join(settings.downloads_path, path))

    # Ensure clean state
    if os.path.exists(full_path):
        os.remove(full_path)

    try:
        # First save: dataset A
        params_a = SaveDatasetInput(dataset_id=TEST_DATASET_ID, file_name=path, top=10)
        result1 = await fn(params_a)
        assert "saved" in result1.lower()
        assert "cached" not in result1.lower()
        assert "replaced" not in result1.lower()  # nothing existed yet
        first_line_a = _first_line(full_path)

        # Second save: different dataset, same file name -> must replace
        params_b = SaveDatasetInput(dataset_id=OTHER_DATASET_ID, file_name=path, top=5)
        result2 = await fn(params_b)
        assert "cached" not in result2.lower()
        assert "replaced" in result2.lower()
        first_line_b = _first_line(full_path)
        assert first_line_b != first_line_a  # different dataset -> different columns

        # Third save: same dataset and name again -> still fresh, still replaces
        result3 = await fn(params_a)
        assert "cached" not in result3.lower()
        assert "replaced" in result3.lower()
        assert _first_line(full_path) == first_line_a
    finally:
        # Cleanup
        if os.path.exists(full_path):
            os.remove(full_path)


@pytest.mark.live
@pytest.mark.asyncio
async def test_save_dataset_path_traversal_blocked(settings):
    """Test that path traversal is blocked."""
    fn = get_fn(server.cbs_save_dataset)

    # Expected safe path after sanitization (basename only)
    safe_path = os.path.abspath(os.path.join(settings.downloads_path, "passwd"))

    # Cleanup before test
    if os.path.exists(safe_path):
        os.remove(safe_path)

    try:
        # Try path traversal
        params = SaveDatasetInput(dataset_id=TEST_DATASET_ID, file_name="../../../etc/passwd", top=10)
        result = await fn(params)

        # Path traversal should be blocked - file saved safely in downloads dir
        # The ../../../etc/ part should be stripped, leaving just "passwd"
        if "saved" in result.lower():
            # Verify file was saved in downloads directory, not /etc/
            assert settings.downloads_path in result or "downloads" in result.lower()
            assert "/etc/" not in result
            # The file should exist in the safe location
            assert os.path.exists(safe_path)
        else:
            # Alternatively, an error is acceptable
            assert "error" in result.lower()
    finally:
        # Cleanup
        if os.path.exists(safe_path):
            os.remove(safe_path)


@pytest.mark.asyncio
async def test_save_dataset_failure_keeps_previous_file(settings, tmp_path, monkeypatch):
    """A failed fetch must leave the previous file untouched and leave no
    partial file behind (hermetic: no HTTP calls, no real downloads folder)."""
    downloads = tmp_path / "downloads"
    downloads.mkdir()
    monkeypatch.setattr(settings, "downloads_path", str(downloads))

    full_path = downloads / "keep.csv"
    previous_content = "previous,content\n1,2\n"
    full_path.write_text(previous_content, encoding="utf-8")

    async def network_down(*args, **kwargs):
        raise RuntimeError("network down")

    monkeypatch.setattr(HTTPClientManager, "get_client", network_down)

    fn = get_fn(server.cbs_save_dataset)
    params = SaveDatasetInput(dataset_id=TEST_DATASET_ID, file_name="keep.csv", top=5)
    with pytest.raises(ToolError):
        await fn(params)

    # The previous file is untouched and no temp/partial file was left behind.
    assert full_path.read_text(encoding="utf-8") == previous_content
    assert [p.name for p in downloads.iterdir()] == ["keep.csv"]
