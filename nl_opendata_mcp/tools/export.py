"""
Export tools for saving CBS datasets to files and listing saved files.

Saves always fetch fresh data from CBS: there is no dataset cache, so
saving to an existing file name replaces that file (atomically).
"""
import logging
import os
import tempfile
import pandas as pd
from mcp.server.mcpserver.exceptions import ToolError

from ..config import get_settings
from ..models import SaveDatasetInput
from ..services.http_client import HTTPClientManager
from ..services.translator import translator
from ..utils import (
    handle_http_error,
    validate_dataset_id,
    safe_join_path,
    ensure_directory_exists,
    ValidationError,
    MCPError,
)

logger = logging.getLogger(__name__)
settings = get_settings()


def _write_csv_atomic(df: pd.DataFrame, full_path: str) -> None:
    """Write a DataFrame to a CSV file atomically.

    Writes to a temp file in the same folder, then os.replace()s it into
    place. If the write fails, the previous file (if any) stays untouched
    and no partial temp file is left behind.
    """
    folder = os.path.dirname(full_path) or "."
    fd, tmp_path = tempfile.mkstemp(dir=folder, prefix=".part-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            df.to_csv(f, index=False)
        os.replace(tmp_path, full_path)
    except BaseException:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise


async def cbs_save_dataset(params: SaveDatasetInput) -> str:
    """Save a dataset to a CSV file in the downloads directory.

    Always fetches fresh data from CBS; an existing file with the same name
    is replaced.
    """
    try:
        dataset_id = validate_dataset_id(params.dataset_id)
        # Use safe path joining to prevent path traversal
        ensure_directory_exists(settings.downloads_path)
        full_path = safe_join_path(settings.downloads_path, params.file_name)
    except (ValidationError, MCPError) as e:
        raise ToolError(e.to_error_string()) from e

    logger.info(f"Saving dataset {dataset_id} to {full_path}")

    try:
        client = await HTTPClientManager.get_client()

        if params.fetch_all:
            logger.info(f"Fetching full dataset {dataset_id} with pagination...")
            all_records = []
            batch_size = settings.batch_size
            current_skip = 0

            while True:
                url = f"{settings.data_base_url}/{dataset_id}/TypedDataSet"
                logger.info(f"Fetching batch: skip={current_skip}, top={batch_size}")

                response = await client.get(url, params={"$format": "json", "$top": batch_size, "$skip": current_skip})
                response.raise_for_status()
                records = response.json().get('value', [])

                if not records:
                    break

                all_records.extend(records)
                current_skip += batch_size

                if current_skip > settings.max_records_per_fetch:
                    logger.warning(f"Reached maximum record limit ({settings.max_records_per_fetch:,}). Stopping pagination.")
                    break

            if not all_records:
                return "No data found in dataset."

            df = pd.DataFrame(all_records)

            # Apply translation if requested (values only, column names stay as valid identifiers)
            if params.translate:
                try:
                    logger.info(f"Translating dimension values for {dataset_id}...")
                    df = await translator.translate_dataframe(df, dataset_id)
                except Exception as e:
                    logger.warning(f"Translation failed for {dataset_id}: {e}")
                    # Continue with untranslated data

            replaced = os.path.exists(full_path)
            _write_csv_atomic(df, full_path)

            translated_msg = " (translated)" if params.translate else ""
            replaced_msg = " (replaced existing file)" if replaced else ""
            logger.info(f"Dataset saved: {full_path} ({len(all_records)} records){translated_msg}")
            return f"Full dataset saved to {full_path} ({len(all_records)} records){translated_msg}{replaced_msg}"
        else:
            url = f"{settings.data_base_url}/{dataset_id}/TypedDataSet"
            logger.info(f"Fetching data for dataset: {url}")

            response = await client.get(url, params={"$format": "json", "$top": params.top, "$skip": params.skip})
            response.raise_for_status()
            records = response.json().get('value', [])

            if not records:
                return "No data found in dataset."

            df = pd.DataFrame(records)

            # Apply translation if requested (values only, column names stay as valid identifiers)
            if params.translate:
                try:
                    logger.info(f"Translating dimension values for {dataset_id}...")
                    df = await translator.translate_dataframe(df, dataset_id)
                except Exception as e:
                    logger.warning(f"Translation failed for {dataset_id}: {e}")
                    # Continue with untranslated data

            replaced = os.path.exists(full_path)
            _write_csv_atomic(df, full_path)

            translated_msg = " (translated)" if params.translate else ""
            replaced_msg = " (replaced existing file)" if replaced else ""
            logger.info(f"Dataset saved: {full_path} ({len(records)} records){translated_msg}")
            return f"Dataset saved to {full_path} ({len(records)} records){translated_msg}{replaced_msg}"

    except Exception as e:
        raise ToolError(handle_http_error(e, "cbs_save_dataset")) from e


async def cbs_list_local_datasets() -> str:
    """List CSV files saved locally in the downloads directory."""
    downloads_path = settings.downloads_path

    if not os.path.exists(downloads_path):
        return f"Downloads directory does not exist: {downloads_path}"

    files = []
    for f in os.listdir(downloads_path):
        if f.endswith('.csv'):
            full_path = os.path.join(downloads_path, f)
            stat = os.stat(full_path)
            size_kb = stat.st_size / 1024
            files.append({
                'filename': f,
                'full_path': os.path.abspath(full_path),
                'size_kb': round(size_kb, 1),
                'rows': _count_csv_rows(full_path)
            })

    if not files:
        return "No CSV files found in downloads directory. Use cbs_save_dataset first to download data."

    output = []
    for f in sorted(files, key=lambda x: x['filename']):
        output.append(f"{f['filename']} ({f['size_kb']} KB, ~{f['rows']} rows)")

    return "\n".join(output)


def _count_csv_rows(path: str) -> str:
    """Count rows in CSV file (approximate for large files)."""
    try:
        with open(path, 'r', encoding='utf-8') as f:
            # Count first 1000 lines to estimate
            count = sum(1 for _ in f) - 1  # -1 for header
            return str(count) if count < 1000 else f"{count}+"
    except Exception as e:
        logger.warning(f"Could not count rows in {path}: {e}")
        return "?"