"""
Query tools for fetching and inspecting CBS dataset data.
"""
import logging
from typing import Any

import pandas as pd
from mcp.server.mcpserver.exceptions import ToolError

from ..config import get_settings
from ..models import DatasetIdInput, QueryDatasetInput
from ..services.cache import catalog_cache
from ..services.http_client import HTTPClientManager, fetch_with_retry
from ..services.translator import translator
from ..utils import (
    handle_http_error,
    validate_dataset_id,
    sanitize_odata_filter,
    sanitize_select_columns,
    ValidationError,
)
from .base import load_catalog_cache

logger = logging.getLogger(__name__)
settings = get_settings()


async def cbs_estimate_dataset_size(params: DatasetIdInput) -> str:
    """Estimate the size (rows and columns) of a dataset before fetching."""
    try:
        dataset_id = validate_dataset_id(params.dataset_id)
    except ValidationError as e:
        raise ToolError(e.to_error_string()) from e

    logger.info(f"Estimating size for dataset {dataset_id}...")

    output = [f"DATASET SIZE ESTIMATE: {dataset_id}", "=" * 40]

    try:
        client = await HTTPClientManager.get_client()
        base_url = f"{settings.data_base_url}/{dataset_id}/TypedDataSet"

        # Get sample for column info
        sample_resp = await client.get(base_url, params={"$format": "json", "$top": 1})
        sample_resp.raise_for_status()
        sample_data = sample_resp.json().get('value', [])

        if sample_data:
            columns = list(sample_data[0].keys())
            col_count = len(columns)
            output.append(f"Columns: {col_count}")
            output.append(f"Column names: {', '.join(columns[:10])}{'...' if col_count > 10 else ''}")
        else:
            output.append("No data available in dataset.")
            return "\n".join(output)

        # Estimate rows
        test_resp = await client.get(base_url, params={"$format": "json", "$top": 1, "$skip": 100000})
        test_data = test_resp.json().get('value', [])

        if test_data:
            row_estimate = ">100,000 rows"
            strategy = "LARGE: Use cbs_save_dataset(fetch_all=True) with select parameter"
        else:
            test_resp = await client.get(base_url, params={"$format": "json", "$top": 1, "$skip": 10000})
            test_data = test_resp.json().get('value', [])

            if test_data:
                row_estimate = "10,000 - 100,000 rows"
                strategy = "MEDIUM: Consider using select parameter to reduce columns"
            else:
                test_resp = await client.get(base_url, params={"$format": "json", "$top": 1, "$skip": 1000})
                test_data = test_resp.json().get('value', [])

                if test_data:
                    row_estimate = "1,000 - 10,000 rows"
                    strategy = "MEDIUM: Safe to query with compact=True"
                else:
                    row_estimate = "<1,000 rows"
                    strategy = "SMALL: Safe to return full CSV directly"

        output.append(f"Estimated rows: {row_estimate}")
        output.append("-" * 40)
        output.append(f"Recommended: {strategy}")

        if col_count > 10:
            output.append(f"TIP: Use select=[...] to fetch only needed columns (current: {col_count})")

        return "\n".join(output)

    except Exception as e:
        raise ToolError(handle_http_error(e, "cbs_estimate_dataset_size")) from e


async def cbs_query_dataset(params: QueryDatasetInput) -> str:
    """Query dataset rows with optional OData filtering and column selection."""
    try:
        dataset_id = validate_dataset_id(params.dataset_id)
        sanitized_filter = sanitize_odata_filter(params.filter)
        sanitized_select = sanitize_select_columns(params.select)
    except ValidationError as e:
        raise ToolError(e.to_error_string()) from e

    # Query options go to httpx as params: values are URL-encoded, so a filter
    # containing '&' or '#' cannot inject extra query parameters.
    url = f"{settings.data_base_url}/{dataset_id}/TypedDataSet"
    query_params: dict[str, Any] = {"$format": "json", "$top": params.top, "$skip": params.skip}
    if sanitized_filter:
        query_params["$filter"] = sanitized_filter
    if sanitized_select:
        query_params["$select"] = ",".join(sanitized_select)

    logger.info(f"Querying dataset: {dataset_id}, top={params.top}, skip={params.skip}, has_filter={sanitized_filter is not None}, translate={params.translate}")

    try:
        response = await fetch_with_retry(url, params=query_params)
        data = response.json().get('value', [])

        if not data:
            return "No records found."

        df = pd.DataFrame(data)

        # Auto-translate coded dimension values to human-readable text
        if params.translate:
            try:
                logger.info(f"Translating dimension values for {dataset_id}...")
                df = await translator.translate_dataframe(df, dataset_id)
            except Exception as e:
                logger.warning(f"Translation failed for {dataset_id}: {e}")
                # Continue with untranslated data

        if params.compact and (len(df) > 100 or len(df.columns) > 10):
            summary = [
                f"QUERY RESULT: {dataset_id}",
                f"Rows: {len(df)}, Columns: {len(df.columns)}",
                f"Columns: {', '.join(df.columns.tolist())}",
                "---",
                "SAMPLE (first 5 rows):",
                df.head(5).to_csv(index=False)
            ]
            return "\n".join(summary)

        return df.to_csv(index=False)

    except Exception as e:
        raise ToolError(handle_http_error(e, "cbs_query_dataset")) from e


async def cbs_inspect_dataset_details(params: DatasetIdInput) -> str:
    """Compact dataset overview: title, dimensions, measures, and sample data."""
    try:
        dataset_id = validate_dataset_id(params.dataset_id)
    except ValidationError as e:
        raise ToolError(e.to_error_string()) from e

    logger.info(f"Inspecting dataset: {dataset_id}")
    output = []

    # Get a client up front: if this fails we cannot check either source, and
    # reporting "not found" would hide the real problem.
    try:
        client = await HTTPClientManager.get_client()
    except Exception as e:
        raise ToolError(handle_http_error(e, "cbs_inspect_dataset_details")) from e

    # Check if CBS dataset exists
    try:
        odata_url = f"{settings.data_base_url}/{dataset_id}"
        response = await client.get(odata_url)
        is_cbs = response.status_code == 200
    except Exception as e:
        logger.warning(f"CBS check failed for {dataset_id}: {e}")
        is_cbs = False

    if not is_cbs:
        # Check data.overheid.nl
        ckan_url = f"{settings.ckan_base_url}/package_show"
        try:
            response = await client.get(ckan_url, params={"id": dataset_id})
            if response.status_code == 200 and response.json().get('success'):
                pkg = response.json()['result']
                output.append(f"DATASET: {dataset_id} (data.overheid.nl - Download only)")
                output.append(f"Title: {pkg.get('title')}")
                desc = (pkg.get('notes') or '')[:200]
                output.append(f"Description: {desc}...")
                output.append(f"Resources: {len(pkg.get('resources', []))} files")
                return "\n".join(output)
        except Exception as e:
            logger.warning(f"data.overheid.nl check failed for {dataset_id}: {e}")
        return f"Dataset '{dataset_id}' not found in CBS or data.overheid.nl"

    # Get title from catalog
    if not catalog_cache.is_loaded:
        await load_catalog_cache()
    cbs_match = next((item for item in catalog_cache.data if item.get('Identifier') == dataset_id), None)
    title = cbs_match.get('Title', 'Unknown') if cbs_match else 'Unknown'

    output.append(f"DATASET: {dataset_id}")
    output.append(f"Title: {title}")
    output.append("-" * 50)

    # Fetch structure (DataProperties) - compact format
    try:
        prop_url = f"{settings.data_base_url}/{dataset_id}/DataProperties"
        resp = await client.get(prop_url, params={"$format": "json"})
        if resp.status_code == 200:
            props = resp.json().get('value', [])
            dimensions = [p for p in props if p.get('Type') == 'Dimension']
            topics = [p for p in props if p.get('Type') == 'Topic']

            output.append(f"DIMENSIONS ({len(dimensions)}):")
            for d in dimensions[:10]:  # Limit to 10
                output.append(f"  {d.get('Key')}: {d.get('Title')}")
            if len(dimensions) > 10:
                output.append(f"  ... and {len(dimensions) - 10} more")

            output.append(f"MEASURES ({len(topics)}):")
            for t in topics[:8]:  # Limit to 8
                output.append(f"  {t.get('Key')}: {t.get('Title')}")
            if len(topics) > 8:
                output.append(f"  ... and {len(topics) - 8} more")
    except Exception as e:
        output.append(f"STRUCTURE: Error - {str(e)[:50]}")

    output.append("-" * 50)

    # Fetch sample data (3 rows only)
    try:
        data_url = f"{settings.data_base_url}/{dataset_id}/TypedDataSet"
        resp = await client.get(data_url, params={"$format": "json", "$top": 3})
        if resp.status_code == 200:
            records = resp.json().get('value', [])
            if records:
                df = pd.DataFrame(records)
                # Translate dimension values
                try:
                    df = await translator.translate_dataframe(df, dataset_id)
                except Exception as e:
                    logger.warning(f"Translation failed for {dataset_id}: {e}")
                # Limit columns shown
                cols = df.columns.tolist()[:8]
                output.append(f"SAMPLE ({len(records)} rows, showing {len(cols)}/{len(df.columns)} cols):")
                output.append(df[cols].to_csv(index=False))
            else:
                output.append("SAMPLE: No data")
    except Exception as e:
        output.append(f"SAMPLE: Error - {str(e)[:50]}")

    return "\n".join(output)