"""
Test suite for the nl-opendata-mcp server.
Tests all tools and full dataset features.
Updated to work with async tools and Pydantic input models.
"""
import asyncio
import os
import pytest

# Import the server module to access tools and input models
from nl_opendata_mcp import server
from nl_opendata_mcp.models import (
    ListDatasetsInput,
    SearchDatasetsInput,
    SearchField,
    DatasetIdInput,
    SaveDatasetInput,
    QueryDatasetInput,
    GetMetadataInput,
    MetadataType,
)
from nl_opendata_mcp.config import get_settings

# Every test in this module makes live HTTP calls to the CBS OData API.
pytestmark = pytest.mark.live


def get_fn(tool):
    """Extract the callable function from a FunctionTool wrapper"""
    if hasattr(tool, 'fn'):
        return tool.fn
    return tool


async def test_list_datasets():
    print("Testing cbs_list_datasets...")
    fn = get_fn(server.cbs_list_datasets)
    params = ListDatasetsInput(top=2)
    result = await fn(params)
    print("Success! Result length:", len(result))
    print("Preview:", result[:100].replace('\n', ' '))


async def test_search_datasets():
    print("\nTesting cbs_search_datasets...")
    fn = get_fn(server.cbs_search_datasets)
    params = SearchDatasetsInput(query="Bevolking", top=2)
    result = await fn(params)
    print(f"Success! Result length:", len(result))
    print("Preview:", result[:100].replace('\n', ' '))


async def test_search_datasets_with_field():
    print("\nTesting cbs_search_datasets with search_field parameter...")
    fn = get_fn(server.cbs_search_datasets)
    params = SearchDatasetsInput(query="Bevolking", top=2, search_field=SearchField.SUMMARY)
    result = await fn(params)
    print(f"Success! Result length:", len(result))
    print("Preview:", result[:100].replace('\n', ' '))


async def test_estimate_dataset_size():
    print("\nTesting cbs_estimate_dataset_size...")
    fn = get_fn(server.cbs_estimate_dataset_size)
    params = DatasetIdInput(dataset_id="85313NED")
    result = await fn(params)
    print("Success! Result:")
    print(result)


async def test_get_metadata():
    print("\nTesting cbs_get_metadata (unified)...")
    fn = get_fn(server.cbs_get_metadata)
    params = GetMetadataInput(dataset_id="85313NED", metadata_type=MetadataType.INFO)
    result = await fn(params)
    print("Success! Result length:", len(result))
    print("Preview:", result[:100].replace('\n', ' '))


async def test_save_dataset():
    print("\nTesting cbs_save_dataset...")
    fn = get_fn(server.cbs_save_dataset)
    path = "test_dataset.csv"
    params = SaveDatasetInput(dataset_id="85313NED", file_name=path, top=50)
    result = await fn(params)
    print("Success!", result)
    full_path = os.path.join(server.settings.downloads_path, path)
    if os.path.exists(full_path):
        os.remove(full_path)
        print("Cleaned up test file")


async def test_save_dataset_replaces_file():
    print("\nTesting cbs_save_dataset always fetches fresh data and replaces...")
    fn = get_fn(server.cbs_save_dataset)
    settings = get_settings()
    path = "test_replace_dataset.csv"

    # Ensure clean state
    full_path = os.path.abspath(os.path.join(settings.downloads_path, path))
    if os.path.exists(full_path):
        os.remove(full_path)

    try:
        # First Call - dataset 85313NED, top 5
        print("  1. First save (85313NED, top=5)...")
        params = SaveDatasetInput(dataset_id="85313NED", file_name=path, top=5)
        result1 = await fn(params)
        print("  Result 1:", result1)
        assert "saved" in result1.lower()
        assert "cached" not in result1.lower()

        # Second Call - different dataset, same file name: must replace, never
        # return the old file as "already saved (cached)".
        print("  2. Second save (37230ned, top=3) - must replace the file...")
        params2 = SaveDatasetInput(dataset_id="37230ned", file_name=path, top=3)
        result2 = await fn(params2)
        print("  Result 2:", result2)
        assert "cached" not in result2.lower()
        assert "replaced" in result2.lower()

        # The file now holds the second dataset's data.
        with open(full_path, "r", encoding="utf-8") as f:
            rows = sum(1 for _ in f) - 1  # minus header
        print(f"  Rows after second save: {rows}")
        assert rows == 3
    finally:
        # Clean up
        if os.path.exists(full_path):
            os.remove(full_path)
        print("  Cleaned up test file")


async def test_query_dataset():
    print("\nTesting cbs_query_dataset...")
    fn = get_fn(server.cbs_query_dataset)
    params = QueryDatasetInput(dataset_id="85313NED", top=2)
    result = await fn(params)
    print("Success!", result[:200] if len(result) > 200 else result)


async def run_all_tests():
    print("=" * 60)
    print("RUNNING ALL TESTS")
    print("=" * 60)

    # Core functionality tests
    await test_list_datasets()
    await test_search_datasets()

    print("\n--- Re-running search to test cache ---")
    await test_search_datasets()

    await test_search_datasets_with_field()
    await test_estimate_dataset_size()
    await test_get_metadata()
    await test_query_dataset()

    # New tests for save functionality
    await test_save_dataset()
    await test_save_dataset_replaces_file()

    print("\n" + "=" * 60)
    print("ALL TESTS COMPLETED")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(run_all_tests())
