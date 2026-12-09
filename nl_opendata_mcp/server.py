"""
NL OpenData MCP Server - Main entry point.

This module provides the MCP server that exposes CBS and data.overheid.nl
tools for accessing Dutch government open data.
"""
from contextlib import asynccontextmanager
from collections.abc import AsyncIterator, Callable
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp_types import Tool as MCPTool, ToolAnnotations
import inspect
import logging
import os

from nl_opendata_mcp import __version__
from nl_opendata_mcp.config import get_settings
from nl_opendata_mcp.services.http_client import HTTPClientManager
from nl_opendata_mcp.utils import ensure_directory_exists

# Import all models
from nl_opendata_mcp.models import (
    ListDatasetsInput,
    SearchDatasetsInput,
    DatasetIdInput,
    SaveDatasetInput,
    QueryDatasetInput,
    GetMetadataInput,
)

# Import all tool implementations
from nl_opendata_mcp.tools.discovery import (
    cbs_list_datasets as _cbs_list_datasets,
    cbs_search_datasets as _cbs_search_datasets,
    cbs_check_dataset_availability as _cbs_check_dataset_availability,
)
from nl_opendata_mcp.tools.metadata import (
    cbs_get_metadata as _cbs_get_metadata,
)
from nl_opendata_mcp.tools.query import (
    cbs_query_dataset as _cbs_query_dataset,
    cbs_estimate_dataset_size as _cbs_estimate_dataset_size,
    cbs_inspect_dataset_details as _cbs_inspect_dataset_details,
)
from nl_opendata_mcp.tools.export import (
    cbs_save_dataset as _cbs_save_dataset,
    cbs_list_local_datasets as _cbs_list_local_datasets,
)

# Configure logging
logger = logging.getLogger(__name__)

# Get settings
settings = get_settings()

# Instructions advertised to MCP clients
SERVER_INSTRUCTIONS = """NL OpenData MCP server for Dutch government open data: CBS
statistics via OData and datasets from data.overheid.nl.

Workflow: find a dataset with cbs_search_datasets or cbs_list_datasets, then
inspect it with cbs_inspect_dataset_details. CBS filters use coded values, so
look up dimension codes with cbs_get_metadata (metadata_type='dimensions')
before filtering. Fetch rows with cbs_query_dataset, or save a CSV with
cbs_save_dataset. Use cbs_estimate_dataset_size before large fetches and
cbs_check_dataset_availability to see whether a dataset is queryable via CBS
OData or download-only on data.overheid.nl. Dataset IDs look like '85313NED'.
"""


# ============================================================================
# Lifecycle Management
# ============================================================================

@asynccontextmanager
async def lifespan(server: MCPServer) -> AsyncIterator[None]:
    """Prepare resources on startup and release them on shutdown.

    Runs inside the server's own event loop, for every transport.
    """
    logger.info("Initializing nl-opendata-mcp server...")
    ensure_directory_exists(settings.downloads_path)
    logger.info(f"Downloads directory: {os.path.abspath(settings.downloads_path)}")
    logger.info("Server initialization complete")
    try:
        yield
    finally:
        logger.info("Cleaning up nl-opendata-mcp server...")
        await HTTPClientManager.close()
        logger.info("Server cleanup complete")


def _inline_schema_refs(schema: dict[str, Any]) -> dict[str, Any]:
    """Replace every local `$ref` with its definition and drop `$defs`.

    The SDK publishes input schemas straight from pydantic, which factors
    shared models into `$defs` and references them with `$ref`. Some MCP
    clients and local models handle `$ref` poorly, so inline everything
    before publishing.
    """
    defs = schema.get("$defs") or {}

    def resolve(node: Any, resolving: frozenset[str]) -> Any:
        if isinstance(node, dict):
            ref = node.get("$ref")
            if isinstance(ref, str) and ref.startswith("#/$defs/"):
                name = ref.removeprefix("#/$defs/")
                target = defs.get(name)
                if not isinstance(target, dict) or name in resolving:
                    return node  # unknown or cyclic reference: keep as-is
                siblings = {k: v for k, v in node.items() if k != "$ref"}
                return {**resolve(target, resolving | {name}), **siblings}
            return {k: resolve(v, resolving) for k, v in node.items()}
        if isinstance(node, list):
            return [resolve(v, resolving) for v in node]
        return node

    result = resolve(schema, frozenset())
    result.pop("$defs", None)
    # FastMCP published this; pydantic does not add it, so restore it.
    result["additionalProperties"] = False
    return result


class NLOpenDataServer(MCPServer):
    """MCPServer with cleaned tool descriptions and inlined input schemas.

    Both hooks use only public SDK API: `add_tool` and `list_tools` are public
    methods, and the schema transformation happens on the objects `list_tools`
    returns (built fresh per call), never on the server's internals.
    """

    def add_tool(self, fn: Callable[..., Any], **kwargs: Any) -> None:
        """Register a tool, cleaning its docstring before it becomes the description.

        Tool descriptions would otherwise start with a newline and carry the
        docstring's source indentation.
        """
        if kwargs.get("description") is None and fn.__doc__:
            kwargs["description"] = inspect.cleandoc(fn.__doc__)
        super().add_tool(fn, **kwargs)

    async def list_tools(self) -> list[MCPTool]:
        """List tools with input schemas free of `$ref`/`$defs`."""
        tools = await super().list_tools()
        for tool in tools:
            if tool.input_schema:
                tool.input_schema = _inline_schema_refs(tool.input_schema)
        return tools


# Initialize MCP server
mcp = NLOpenDataServer(
    name="nl-opendata-mcp",
    version=__version__,
    instructions=SERVER_INSTRUCTIONS,
    log_level=settings.log_level,
    lifespan=lifespan,
)


# ============================================================================
# Tool Registrations - DISCOVERY
# ============================================================================

@mcp.tool(
    name="cbs_list_datasets",
    annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True)
)
async def cbs_list_datasets(params: ListDatasetsInput) -> str:
    """
    Lists available datasets from the CBS OData Catalog.

    Args:
        params: ListDatasetsInput containing:
            - top (int): Number of records to return (default: 10, max: 1000)
            - skip (int): Number of records to skip (default: 0)

    Returns:
        str: CSV string containing dataset list with columns: Identifier, Title, Summary
    """
    return await _cbs_list_datasets(params)


@mcp.tool(
    name="cbs_search_datasets",
    annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True)
)
async def cbs_search_datasets(params: SearchDatasetsInput) -> str:
    """
    Searches for datasets in the CBS OData Catalog by keyword.

    Args:
        params: SearchDatasetsInput containing:
            - query (str): Search term (e.g., "Bevolking", "Inflation")
            - top (int): Number of records to return (default: 10)
            - skip (int): Number of records to skip (default: 0)
            - search_field (str): Where to search - "all", "title", or "summary"

    Returns:
        str: CSV string containing matching datasets
    """
    return await _cbs_search_datasets(params)


@mcp.tool(
    name="cbs_check_dataset_availability",
    annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True)
)
async def cbs_check_dataset_availability(params: DatasetIdInput) -> str:
    """
    Checks if a dataset is available via CBS OData (queryable) or data.overheid.nl (download-only).

    Args:
        params: DatasetIdInput containing:
            - dataset_id (str): Dataset ID (e.g., '83583NED')

    Returns:
        str: Availability status and source information
    """
    return await _cbs_check_dataset_availability(params)


# ============================================================================
# Tool Registrations - METADATA (Consolidated)
# ============================================================================

@mcp.tool(
    name="cbs_inspect_dataset_details",
    annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True)
)
async def cbs_inspect_dataset_details(params: DatasetIdInput) -> str:
    """
    Compact dataset overview: title, dimensions, measures, and sample data.
    Use this first to understand a dataset's structure.

    Args:
        params: DatasetIdInput containing:
            - dataset_id (str): Dataset ID (e.g., '85313NED')

    Returns:
        str: Compact report with title, column list, and 3-row sample
    """
    return await _cbs_inspect_dataset_details(params)


@mcp.tool(
    name="cbs_get_metadata",
    annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True)
)
async def cbs_get_metadata(params: GetMetadataInput) -> str:
    """
    Unified metadata tool for detailed info, structure, dimension values, or custom endpoints.

    Args:
        params: GetMetadataInput containing:
            - dataset_id (str): Dataset ID (e.g., '85313NED')
            - metadata_type (str): Type of metadata:
                - 'info': Dataset description (TableInfos)
                - 'structure': Column definitions (DataProperties)
                - 'endpoints': Available metadata endpoints
                - 'dimensions': Dimension values with codes for filtering (requires endpoint_name)
                - 'custom': Custom endpoint query (requires endpoint_name)
            - endpoint_name (str, optional): Required for 'dimensions' and 'custom' types
              (e.g., 'Geslacht', 'Perioden', 'Luchthavens')

    Returns:
        str: CSV for info/structure/dimensions, JSON for endpoints/custom

    Examples:
        - Get columns: metadata_type="structure"
        - Get dimension codes: metadata_type="dimensions", endpoint_name="Geslacht"
        - Get raw endpoint: metadata_type="custom", endpoint_name="CategoryGroups"

    IMPORTANT - Finding Dimension Codes:
        Use metadata_type="dimensions" to find codes for OData filtering.
        CBS uses coded values (e.g., 'A043591') that map to names (e.g., 'Eindhoven Airport').

        Workflow:
        1. Get dimension codes: metadata_type="dimensions", endpoint_name="Luchthavens"
        2. Use code in query: filter="Luchthavens eq 'A043591'"
    """
    return await _cbs_get_metadata(params)


# ============================================================================
# Tool Registrations - QUERY
# ============================================================================

@mcp.tool(
    name="cbs_query_dataset",
    annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True)
)
async def cbs_query_dataset(params: QueryDatasetInput) -> str:
    """
    Queries data from a dataset with optional filtering and column selection.

    Args:
        params: QueryDatasetInput containing:
            - dataset_id (str): Dataset ID (e.g., '85313NED')
            - top (int): Number of records (default: 10)
            - skip (int): Records to skip (default: 0)
            - filter (str, optional): OData filter (e.g., "Perioden eq '2023JJ00'")
            - select (List[str], optional): Column names to return
            - compact (bool): Return summary for large results (default: True)
            - translate (bool): Translate coded dimension values to text (default: True)

    Returns:
        str: CSV data with human-readable dimension values

    Note: Use cbs_get_metadata with metadata_type="dimensions" to find filter codes.
    """
    return await _cbs_query_dataset(params)


@mcp.tool(
    name="cbs_estimate_dataset_size",
    annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True)
)
async def cbs_estimate_dataset_size(params: DatasetIdInput) -> str:
    """
    Estimates the size of a dataset before fetching.

    Args:
        params: DatasetIdInput containing:
            - dataset_id (str): Dataset ID (e.g., '85313NED')

    Returns:
        str: Size estimation with row count, column count, and recommended fetch strategy
    """
    return await _cbs_estimate_dataset_size(params)


# ============================================================================
# Tool Registrations - EXPORT
# ============================================================================

@mcp.tool(
    name="cbs_save_dataset",
    annotations=ToolAnnotations(read_only_hint=False, destructive_hint=False, idempotent_hint=True, open_world_hint=True)
)
async def cbs_save_dataset(params: SaveDatasetInput) -> str:
    """
    Saves a dataset to a CSV file.

    Always fetches fresh data from CBS; an existing file with the same name
    is replaced. In http/sse mode the file is written on the machine running
    the server.

    Args:
        params: SaveDatasetInput containing:
            - dataset_id (str): Dataset ID (e.g., '85313NED')
            - file_name (str): File name to save the dataset
            - top (int): Records per request (default: 1000)
            - skip (int): Records to skip (default: 0)
            - fetch_all (bool): Fetch all records with pagination (default: False)
            - translate (bool): Translate coded values to text (default: True)

    Returns:
        str: Success message with file path and record count
    """
    return await _cbs_save_dataset(params)


@mcp.tool(
    name="cbs_list_local_datasets",
    annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False)
)
async def cbs_list_local_datasets() -> str:
    """
    Lists all locally saved CSV datasets in the downloads directory.

    Returns:
        str: List of CSV files with sizes and row counts.
    """
    return await _cbs_list_local_datasets()


# ============================================================================
# Main
# ============================================================================

def main():
    """Main entry point for the MCP server."""
    transport = settings.transport
    log_level = settings.log_level

    logging.getLogger().setLevel(log_level)
    logger.info(f"Starting server with transport={transport}, log_level={log_level}")
    
    if transport == "http":
        mcp.run(transport="streamable-http", host=settings.host, port=settings.port)
    elif transport == "sse":
        mcp.run(transport="sse", host=settings.host, port=settings.port)
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        import sys
        print("\nServer stopped by user.", file=sys.stderr)
        sys.exit(0)
