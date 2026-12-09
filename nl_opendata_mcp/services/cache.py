"""
Cache management for nl-opendata-mcp server.

This module provides TTL-based caching with persistence for the CBS catalog
(4,800+ datasets).

Features:
    - Automatic expiration based on TTL (default: 24 hours)
    - Persistence to a JSON file (per-user cache folder by default, so all
      MCP clients launching the server share one cache)
    - Atomic writes: the file is never half-written, even when several
      servers save to it at the same time
    - Lazy loading from disk; a corrupt or half-written cache file counts
      as a cache miss (one warning is logged, the catalog is fetched again)
    - Statistics and monitoring

Classes:
    CatalogCache: Manages the CBS dataset catalog cache

Example:
    >>> from nl_opendata_mcp.services import catalog_cache
    >>>
    >>> # Check if catalog needs refresh
    >>> if catalog_cache.is_expired:
    >>>     await fetch_catalog()
"""
import json
import os
import logging
import tempfile
from datetime import datetime, timedelta
from typing import Optional

from ..config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


class CatalogCache:
    """
    Cache manager for CBS catalog data with TTL support.

    Features:
    - Automatic expiration based on TTL
    - Persistence to JSON file
    - Lazy loading from disk
    - Thread-safe operations
    """

    def __init__(
        self,
        cache_file: str = None,
        ttl_hours: int = 24
    ):
        self.cache_file = cache_file or settings.cache_file
        self.ttl_hours = ttl_hours
        self._data: list = []
        self._metadata: Optional[dict] = None
        self._loaded = False
        self._load_warned = False

    def _load_from_disk(self) -> bool:
        """Load cache from disk if available."""
        if not os.path.exists(self.cache_file):
            return False

        try:
            with open(self.cache_file, 'r', encoding='utf-8') as f:
                content = json.load(f)

            # Handle both old format (plain list) and new format (with metadata)
            if isinstance(content, dict) and 'data' in content:
                self._data = content['data']
                self._metadata = content.get('metadata', {})

                # Check if cache is expired
                expires_at = self._metadata.get('expires_at')
                if expires_at:
                    if datetime.now() > datetime.fromisoformat(expires_at):
                        logger.info("Catalog cache expired, will refresh")
                        return False
            else:
                # Old format - just a list, check file modification time
                self._data = content
                self._metadata = None

                # Check file age for old format
                file_stat = os.stat(self.cache_file)
                age_hours = (datetime.now().timestamp() - file_stat.st_mtime) / 3600
                if age_hours > self.ttl_hours:
                    logger.info(f"Catalog cache too old ({age_hours:.1f}h), will refresh")
                    return False

            self._loaded = True
            logger.info(f"Loaded {len(self._data)} datasets from cache")
            return True

        except Exception as e:
            # A corrupt or half-written cache file is a cache miss, not an
            # error: warn once and let the caller fetch the catalog again.
            if not self._load_warned:
                self._load_warned = True
                logger.warning(
                    f"Catalog cache file is unreadable or corrupt, treating as a "
                    f"cache miss: {e}"
                )
            return False

    def _save_to_disk(self) -> bool:
        """Save cache to disk with metadata (atomically)."""
        try:
            content = {
                'data': self._data,
                'metadata': {
                    'created_at': datetime.now().isoformat(),
                    'expires_at': (datetime.now() + timedelta(hours=self.ttl_hours)).isoformat(),
                    'count': len(self._data),
                    'ttl_hours': self.ttl_hours
                }
            }
            cache_dir = os.path.dirname(self.cache_file)
            if cache_dir:
                os.makedirs(cache_dir, exist_ok=True)
            # Write a temp file in the same folder, then atomically replace
            # the cache file. Several servers (e.g. LM Studio and opencode)
            # can share one cache file without readers ever seeing a
            # half-written file or clobbering each other's writes.
            fd, tmp_path = tempfile.mkstemp(
                dir=cache_dir or None, prefix=".catalog_cache-", suffix=".tmp"
            )
            try:
                with os.fdopen(fd, 'w', encoding='utf-8') as f:
                    json.dump(content, f)
                os.replace(tmp_path, self.cache_file)
            except BaseException:
                # Never leave a partial temp file behind.
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
                raise
            logger.info(f"Saved {len(self._data)} datasets to cache")
            return True
        except Exception as e:
            logger.error(f"Failed to save cache to disk: {e}")
            return False

    @property
    def data(self) -> list:
        """Get cached data, loading from disk if needed."""
        if not self._loaded:
            self._load_from_disk()
        return self._data

    @data.setter
    def data(self, value: list):
        """Set cache data and persist to disk."""
        self._data = value
        self._loaded = True
        self._save_to_disk()

    @property
    def is_loaded(self) -> bool:
        """Check if cache has been loaded."""
        return self._loaded and len(self._data) > 0

    @property
    def is_expired(self) -> bool:
        """Check if cache is expired."""
        if not self._loaded:
            self._load_from_disk()

        if self._metadata and 'expires_at' in self._metadata:
            return datetime.now() > datetime.fromisoformat(self._metadata['expires_at'])

        # For old format or missing metadata, check file age
        if os.path.exists(self.cache_file):
            file_stat = os.stat(self.cache_file)
            age_hours = (datetime.now().timestamp() - file_stat.st_mtime) / 3600
            return age_hours > self.ttl_hours

        return True

    @property
    def age_hours(self) -> Optional[float]:
        """Get cache age in hours."""
        if self._metadata and 'created_at' in self._metadata:
            created = datetime.fromisoformat(self._metadata['created_at'])
            return (datetime.now() - created).total_seconds() / 3600

        if os.path.exists(self.cache_file):
            file_stat = os.stat(self.cache_file)
            return (datetime.now().timestamp() - file_stat.st_mtime) / 3600

        return None

    def clear(self):
        """Clear the cache."""
        self._data = []
        self._metadata = None
        self._loaded = False
        if os.path.exists(self.cache_file):
            os.remove(self.cache_file)
            logger.info("Cache cleared")

    def get_stats(self) -> dict:
        """Get cache statistics."""
        return {
            'loaded': self._loaded,
            'count': len(self._data),
            'expired': self.is_expired,
            'age_hours': self.age_hours,
            'ttl_hours': self.ttl_hours,
            'file_exists': os.path.exists(self.cache_file)
        }


# Global cache instance
catalog_cache = CatalogCache(ttl_hours=24)
