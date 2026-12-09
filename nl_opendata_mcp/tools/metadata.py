"""
Metadata tools for retrieving CBS dataset information and structure.
"""
import json
import logging
from typing import Any, Optional

import pandas as pd
from mcp.server.mcpserver.exceptions import ToolError

from ..config import get_settings
from ..models import GetMetadataInput, MetadataType
from ..services.http_client import fetch_with_retry
from ..utils import handle_http_error, validate_dataset_id, validate_odata_identifier, ValidationError

logger = logging.getLogger(__name__)
settings = get_settings()


async def cbs_get_metadata(params: GetMetadataInput) -> str:
    """Retrieve dataset metadata: info, structure, dimension codes, endpoints, or a custom endpoint."""
    try:
        dataset_id = validate_dataset_id(params.dataset_id)
    except ValidationError as e:
        raise ToolError(e.to_error_string()) from e

    logger.info(f"Getting metadata: dataset={dataset_id}, type={params.metadata_type}")

    # Build URL and determine output format based on metadata type
    if params.metadata_type == MetadataType.INFO:
        url = f"{settings.data_base_url}/{dataset_id}/TableInfos"
        return await _fetch_csv_metadata(url, "info", {"$format": "json"})

    elif params.metadata_type == MetadataType.STRUCTURE:
        url = f"{settings.data_base_url}/{dataset_id}/DataProperties"
        return await _fetch_csv_metadata(url, "structure", {"$format": "json"})

    elif params.metadata_type == MetadataType.ENDPOINTS:
        # $format=json is required: the ODataFeed root returns Atom XML by default.
        url = f"{settings.data_base_url}/{dataset_id}"
        return await _fetch_json_metadata(url, {"$format": "json"})

    elif params.metadata_type == MetadataType.DIMENSIONS:
        if not params.endpoint_name:
            raise ToolError("endpoint_name is required when metadata_type='dimensions' (e.g., 'Geslacht', 'Perioden')")
        return await _fetch_dimension_values(dataset_id, params.endpoint_name)

    elif params.metadata_type == MetadataType.CUSTOM:
        if not params.endpoint_name:
            raise ToolError("endpoint_name is required when metadata_type='custom'")
        try:
            endpoint_name = validate_odata_identifier(params.endpoint_name)
        except ValidationError as e:
            raise ToolError(e.to_error_string()) from e
        # $format=json is required: ODataFeed endpoints return Atom XML by default.
        url = f"{settings.data_base_url}/{dataset_id}/{endpoint_name}"
        return await _fetch_json_metadata(url, {"$format": "json"})

    else:
        raise ToolError(f"Unknown metadata type: {params.metadata_type}")


async def _fetch_csv_metadata(url: str, metadata_type: str, params: Optional[dict[str, Any]] = None) -> str:
    """Fetch metadata and return as CSV."""
    logger.info(f"Fetching {metadata_type} metadata from: {url}")
    try:
        response = await fetch_with_retry(url, params=params)
        data = response.json()
        records = data.get('value', [])
        if not records:
            return f"No {metadata_type} metadata found."
        df = pd.DataFrame(records)
        return df.to_csv(index=False)
    except Exception as e:
        raise ToolError(handle_http_error(e, "cbs_get_metadata")) from e


async def _fetch_json_metadata(url: str, params: Optional[dict[str, Any]] = None) -> str:
    """Fetch metadata and return as JSON."""
    logger.info(f"Fetching metadata from: {url}")
    try:
        response = await fetch_with_retry(url, params=params)
        data = response.json()
        return json.dumps(data, indent=2)
    except Exception as e:
        raise ToolError(handle_http_error(e, "cbs_get_metadata")) from e


async def _fetch_dimension_values(dataset_id: str, dimension_name: str) -> str:
    """
    Fetch dimension values with codes for OData filtering.
    Returns a formatted table with Code, Title, Description.
    """
    dimension_name = dimension_name.strip()
    try:
        dimension_name = validate_odata_identifier(dimension_name)
    except ValidationError as e:
        raise ToolError(e.to_error_string()) from e

    url = f"{settings.data_base_url}/{dataset_id}/{dimension_name}"
    logger.info(f"Getting dimension values for {dataset_id}/{dimension_name}")

    try:
        response = await fetch_with_retry(url, params={"$format": "json"})
        data = response.json()

        # Handle both direct array and 'value' wrapper
        if isinstance(data, dict):
            records = data.get('value', [])
        else:
            records = data

        if not records:
            return f"No values found for dimension '{dimension_name}'.\n\nTIP: Use metadata_type='structure' to see available dimensions (look for Type='Dimension')."

        # Extract relevant columns
        output_records = []
        for r in records:
            output_records.append({
                'Code': r.get('Key', r.get('Identifier', '')),
                'Title': r.get('Title', ''),
                'Description': (r.get('Description', '') or '')[:80]
            })

        df = pd.DataFrame(output_records)

        # Compact format output
        header = [
            f"DIMENSION: {dimension_name} ({len(df)} values)",
            f"Use Code in filter: {dimension_name} eq '<Code>'",
            "-" * 50,
        ]

        return "\n".join(header) + "\n" + df.to_string(index=False)

    except Exception as e:
        error_msg = str(e)
        if "404" in error_msg or "Not Found" in error_msg:
            return f"Dimension '{dimension_name}' not found.\n\nTIP: Use metadata_type='structure' to see available dimensions."
        raise ToolError(handle_http_error(e, "cbs_get_metadata")) from e