"""
Discovery tools for finding and listing CBS datasets.
"""
import logging
import pandas as pd
from mcp.server.mcpserver.exceptions import ToolError

from ..config import get_settings
from ..models import ListDatasetsInput, SearchDatasetsInput, SearchField, DatasetIdInput
from ..services.cache import catalog_cache
from ..services.http_client import HTTPClientManager, fetch_with_retry
from ..utils import handle_http_error, validate_dataset_id, ValidationError
from .base import load_catalog_cache

logger = logging.getLogger(__name__)
settings = get_settings()


async def cbs_list_datasets(params: ListDatasetsInput) -> str:
    """List datasets from the CBS OData Catalog as CSV."""
    if not catalog_cache.is_loaded:
        await load_catalog_cache()

    if catalog_cache.data:
        logger.info(f"Listing datasets from cache (skip={params.skip}, top={params.top})")
        data = catalog_cache.data[params.skip : params.skip + params.top]
        if not data:
            return "No datasets found."
        df = pd.DataFrame(data)
        return df.to_csv(index=False)

    # Fallback to API if cache failed
    url = f"{settings.catalog_base_url}/Tables"
    query_params = {"$format": "json", "$top": params.top, "$skip": params.skip}
    logger.info(f"Fetching datasets from API: {url}")
    try:
        response = await fetch_with_retry(url, params=query_params)
        data = response.json().get('value', [])
        if not data:
            return "No datasets found."
        df = pd.DataFrame(data)
        return df.to_csv(index=False)
    except Exception as e:
        raise ToolError(handle_http_error(e, "cbs_list_datasets")) from e


async def cbs_search_datasets(params: SearchDatasetsInput) -> str:
    """Search CBS datasets in the OData Catalog by keyword."""
    if not catalog_cache.is_loaded:
        await load_catalog_cache()

    logger.info(f"Searching datasets: query='{params.query}', field={params.search_field}")

    if catalog_cache.data:
        logger.info(f"Searching datasets in cache for '{params.query}' in {params.search_field}")
        query_lower = params.query.lower()
        matches = []
        for item in catalog_cache.data:
            title = item.get('Title', '').lower()
            summary = item.get('Summary', '').lower() if item.get('Summary') else ''

            if params.search_field == SearchField.TITLE:
                match = query_lower in title
            elif params.search_field == SearchField.SUMMARY:
                match = query_lower in summary
            else:
                match = query_lower in title or query_lower in summary

            if match:
                matches.append(item)

        data = matches[params.skip : params.skip + params.top]
        if not data:
            return "No matching datasets found."
        df = pd.DataFrame(data)
        return df.to_csv(index=False)

    # Fallback to API
    # Single quotes are doubled so the query cannot break out of the OData
    # string literal; httpx URL-encodes the whole filter value, so it cannot
    # inject extra query parameters either.
    escaped_query = params.query.replace("'", "''")
    if params.search_field == SearchField.TITLE:
        filter_query = f"substringof('{escaped_query}', Title)"
    elif params.search_field == SearchField.SUMMARY:
        filter_query = f"substringof('{escaped_query}', Summary)"
    else:
        filter_query = f"substringof('{escaped_query}', Title) or substringof('{escaped_query}', Summary)"

    url = f"{settings.catalog_base_url}/Tables"
    query_params = {"$format": "json", "$filter": filter_query, "$top": params.top, "$skip": params.skip}
    logger.info(f"Searching datasets with query '{params.query}': {url}")
    try:
        response = await fetch_with_retry(url, params=query_params)
        data = response.json().get('value', [])
        if not data:
            return "No matching datasets found."
        df = pd.DataFrame(data)
        return df.to_csv(index=False)
    except Exception as e:
        raise ToolError(handle_http_error(e, "cbs_search_datasets")) from e


async def cbs_check_dataset_availability(params: DatasetIdInput) -> str:
    """Check whether a dataset is queryable via CBS OData or download-only on data.overheid.nl."""
    try:
        dataset_id = validate_dataset_id(params.dataset_id)
    except ValidationError as e:
        raise ToolError(e.to_error_string()) from e

    logger.info(f"Checking dataset availability: {dataset_id}")

    if not catalog_cache.is_loaded:
        await load_catalog_cache()

    cbs_match = next((item for item in catalog_cache.data if item.get('Identifier') == dataset_id), None)
    if cbs_match:
        return f"Dataset '{dataset_id}' ({cbs_match.get('Title')}) is available and queryable via CBS OData."

    try:
        client = await HTTPClientManager.get_client()
        url = f"{settings.data_base_url}/{dataset_id}"
        response = await client.get(url)
        if response.status_code == 200:
            return f"Dataset '{dataset_id}' is available and queryable via CBS OData (found via direct API check)."
    except Exception as e:
        logger.warning(f"CBS direct check failed for {dataset_id}: {e}")

    # Check data.overheid.nl (CKAN API)
    ckan_url = f"{settings.ckan_base_url}/package_show"
    logger.info(f"Checking data.overheid.nl for {dataset_id}...")

    try:
        client = await HTTPClientManager.get_client()
        response = await client.get(ckan_url, params={"id": dataset_id})
        if response.status_code == 200:
            data = response.json()
            if data.get('success'):
                resources = data['result'].get('resources', [])
                # Some CKAN resources have no format; skip those instead of
                # crashing on ', '.join() with a None entry.
                res_formats = [r.get('format') for r in resources if r.get('format')]
                formats_text = ', '.join(res_formats) if res_formats else 'none listed'
                return f"Dataset '{dataset_id}' found on data.overheid.nl. This source is typically download-only and NOT directly queryable. Available formats: {formats_text}."
    except Exception as e:
        logger.error(f"Error checking data.overheid.nl: {e}")

    return f"Dataset '{dataset_id}' was not found in CBS OData catalog or data.overheid.nl."