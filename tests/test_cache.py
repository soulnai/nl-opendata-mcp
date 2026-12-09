
"""
Tests for cache functionality.

All tests use pytest's tmp_path for cache files: they must never read,
write, or delete the real per-user cache folder.
"""
import json
import logging
import os
import sys

import pytest

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import platformdirs

from nl_opendata_mcp.config import Settings
from nl_opendata_mcp.services.cache import CatalogCache


class TestCatalogCache:
    """Tests for CatalogCache class."""

    def test_initial_state(self, tmp_path):
        """Test initial cache state."""
        cache_file = str(tmp_path / "catalog_cache.json")
        cache = CatalogCache(cache_file=cache_file, ttl_hours=24)
        assert not cache.is_loaded
        assert cache.data == []
        assert not os.path.exists(cache_file)

    def test_save_and_load(self, tmp_path):
        """Test saving and loading cache."""
        cache_file = str(tmp_path / "catalog_cache.json")

        # Create and save
        cache1 = CatalogCache(cache_file=cache_file, ttl_hours=24)
        cache1.data = [{"id": "1"}, {"id": "2"}]

        # Load in new instance
        cache2 = CatalogCache(cache_file=cache_file, ttl_hours=24)
        assert len(cache2.data) == 2
        assert cache2.data[0]["id"] == "1"

    def test_save_creates_parent_directory(self, tmp_path):
        """Saving creates missing parent folders and leaves no temp files behind."""
        cache_file = tmp_path / "nested" / "cache" / "catalog_cache.json"
        cache = CatalogCache(cache_file=str(cache_file), ttl_hours=24)
        cache.data = [{"id": "1"}]

        assert cache_file.exists()
        # Only the cache file itself: no leftover temp files from the
        # atomic write.
        assert [p.name for p in cache_file.parent.iterdir()] == ["catalog_cache.json"]

    def test_corrupt_cache_is_miss_with_one_warning(self, tmp_path, caplog):
        """A corrupt cache file counts as a cache miss: one warning, no error."""
        cache_file = tmp_path / "catalog_cache.json"
        cache_file.write_text("{not json", encoding="utf-8")

        cache = CatalogCache(cache_file=str(cache_file), ttl_hours=24)
        with caplog.at_level(logging.DEBUG, logger="nl_opendata_mcp.services.cache"):
            # Simulate what load_catalog_cache() touches on a cache miss.
            assert cache.data == []
            assert not cache.is_loaded
            cache.is_expired
            assert cache.data == []

        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
        assert len(warnings) == 1
        assert "corrupt" in warnings[0].message.lower()
        assert errors == []

    def test_corrupt_cache_is_rewritten_as_valid_json(self, tmp_path):
        """After a corrupt-file miss, saving replaces it with valid JSON."""
        cache_file = tmp_path / "catalog_cache.json"
        cache_file.write_text("{not json", encoding="utf-8")

        cache = CatalogCache(cache_file=str(cache_file), ttl_hours=24)
        assert cache.data == []  # miss
        cache.data = [{"id": "1"}]  # refetched catalog is saved

        with open(cache_file, "r", encoding="utf-8") as f:
            content = json.load(f)  # raises if still invalid
        assert content["data"] == [{"id": "1"}]

    def test_clear_cache(self, tmp_path):
        """Test clearing cache."""
        cache_file = str(tmp_path / "catalog_cache.json")
        cache = CatalogCache(cache_file=cache_file, ttl_hours=24)
        cache.data = [{"id": "1"}]
        cache.clear()

        assert cache.data == []
        assert not os.path.exists(cache_file)

    def test_stats(self, tmp_path):
        """Test cache statistics."""
        cache_file = str(tmp_path / "catalog_cache.json")
        cache = CatalogCache(cache_file=cache_file, ttl_hours=24)
        cache.data = [{"id": "1"}, {"id": "2"}]

        stats = cache.get_stats()
        assert stats["count"] == 2
        assert stats["ttl_hours"] == 24
        assert stats["loaded"] == True


class TestCacheFileSetting:
    """Tests for the cache_file setting (default and overrides)."""

    def test_default_is_per_user_cache_folder(self, monkeypatch):
        """Default cache_file lives in the per-user cache folder, not the CWD."""
        monkeypatch.delenv("NL_OPENDATA_MCP_CACHE_FILE", raising=False)
        settings = Settings()
        expected = os.path.join(
            platformdirs.user_cache_dir("nl-opendata-mcp", appauthor=False),
            "catalog_cache.json",
        )
        assert settings.cache_file == expected

    def test_env_override(self, monkeypatch, tmp_path):
        """NL_OPENDATA_MCP_CACHE_FILE overrides the default."""
        override = str(tmp_path / "custom_cache.json")
        monkeypatch.setenv("NL_OPENDATA_MCP_CACHE_FILE", override)
        settings = Settings()
        assert settings.cache_file == override

    def test_legacy_cache_file_env_setting_is_ignored(self, monkeypatch, tmp_path):
        """The removed dataset-cache file setting stays harmless: Settings uses
        extra="ignore", so an old NL_OPENDATA_MCP_DATASET_CACHE_FILE in someone's
        environment or .env does not break startup."""
        legacy_file = tmp_path / "legacy.json"
        monkeypatch.setenv("NL_OPENDATA_MCP_DATASET_CACHE_FILE", str(legacy_file))
        settings = Settings()  # must not raise
        # The removed field must not be part of the model anymore.
        assert "DATASET_CACHE_FILE".lower() not in Settings.model_fields
        assert not legacy_file.exists()
