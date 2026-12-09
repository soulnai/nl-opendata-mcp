"""
Base utilities shared across tool modules.
"""
import logging

from ..config import get_settings
from ..services.cache import catalog_cache
from ..services.http_client import fetch_with_retry

logger = logging.getLogger(__name__)
settings = get_settings()

# Tables per request when fetching the catalog.
_CATALOG_PAGE_SIZE = 10000


async def load_catalog_cache():
    """Loads the catalog cache from disk or fetches it from the API."""
    # Check if cache is already loaded and not expired
    if catalog_cache.is_loaded and not catalog_cache.is_expired:
        logger.info(f"Using cached catalog ({len(catalog_cache.data)} datasets, age: {catalog_cache.age_hours:.1f}h)")
        return

    # Try loading from disk
    if not catalog_cache.is_expired and catalog_cache.data:
        logger.info(f"Loaded {len(catalog_cache.data)} datasets from cache.")
        return

    # Fetch from API, page by page: the catalog endpoint supports $skip.
    logger.info("Fetching full catalog from API (this may take a moment)...")
    url = f"{settings.catalog_base_url}/Tables"
    base_params = {"$format": "json", "$select": "Identifier,Title,Summary"}
    try:
        records = []
        skip = 0
        while True:
            response = await fetch_with_retry(
                url, params={**base_params, "$top": _CATALOG_PAGE_SIZE, "$skip": skip}
            )
            page = response.json().get('value', [])
            records.extend(page)
            if len(page) < _CATALOG_PAGE_SIZE:
                break
            skip += _CATALOG_PAGE_SIZE
            if skip >= settings.max_records_per_fetch:
                logger.warning(
                    f"Catalog paging stopped at the maximum record limit "
                    f"({settings.max_records_per_fetch:,}); the catalog may be truncated."
                )
                break
        catalog_cache.data = records
        logger.info(f"Cached {len(catalog_cache.data)} datasets (TTL: {catalog_cache.ttl_hours}h).")
    except Exception as e:
        logger.error(f"Error fetching catalog: {e}")