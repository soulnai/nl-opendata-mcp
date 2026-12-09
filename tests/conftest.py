"""
Pytest configuration for nl-opendata-mcp tests.
"""
import atexit
import os
import shutil
import sys
import tempfile

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Tests must never read from or write to the real per-user cache folder:
# point the catalog cache at a session temp file before nl_opendata_mcp is
# imported anywhere (the global catalog_cache binds its path at import time).
# Individual tests use tmp_path/monkeypatch for any cache path they touch.
_TEST_CACHE_DIR = tempfile.mkdtemp(prefix="nl-opendata-mcp-test-cache-")
os.environ["NL_OPENDATA_MCP_CACHE_FILE"] = os.path.join(_TEST_CACHE_DIR, "catalog_cache.json")
atexit.register(shutil.rmtree, _TEST_CACHE_DIR, ignore_errors=True)
