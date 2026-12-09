"""
Configuration management for nl-opendata-mcp server.

This module provides centralized configuration using pydantic-settings,
allowing configuration via environment variables or .env files.

Environment Variables:
    All settings can be overridden with NL_OPENDATA_MCP_ prefix:
    - NL_OPENDATA_MCP_CATALOG_BASE_URL: CBS catalog API URL
    - NL_OPENDATA_MCP_DATA_BASE_URL: CBS data API URL
    - NL_OPENDATA_MCP_HTTP_TIMEOUT: Request timeout in seconds
    - NL_OPENDATA_MCP_DOWNLOADS_PATH: Directory for downloaded files
    - NL_OPENDATA_MCP_CACHE_FILE: Catalog cache file (default: per-user
      cache folder, e.g. %LOCALAPPDATA%\\nl-opendata-mcp\\Cache\\catalog_cache.json
      on Windows)
    - NL_OPENDATA_MCP_TRANSPORT: Server transport (stdio/http/sse)
    - NL_OPENDATA_MCP_LOG_LEVEL: Logging level (DEBUG/INFO/WARNING/ERROR/CRITICAL)
    - NL_OPENDATA_MCP_HOST: Bind host for http/sse transport (default 127.0.0.1)
    - NL_OPENDATA_MCP_PORT: Bind port for http/sse transport (default 8000)

    TRANSPORT and LOG_LEVEL are also accepted without the prefix for
    compatibility; if both are set, the prefixed name wins.

Example:
    >>> from nl_opendata_mcp.config import get_settings
    >>> settings = get_settings()
    >>> print(settings.data_base_url)
    'https://opendata.cbs.nl/ODataFeed/OData'
"""
from pydantic_settings import BaseSettings
from pydantic import AliasChoices, Field, field_validator
from functools import lru_cache
import logging
import os

import platformdirs

# Valid log levels (matches the MCPServer log_level Literal, upper case)
_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})


def _default_cache_file() -> str:
    """Default catalog cache file in the per-user cache folder.

    Computed at runtime (not at import time) so it always resolves to the
    current user's cache folder, no matter which folder the MCP client
    launches the server from. On Windows that is
    %LOCALAPPDATA%\\nl-opendata-mcp\\Cache\\catalog_cache.json.
    """
    return os.path.join(
        platformdirs.user_cache_dir("nl-opendata-mcp", appauthor=False),
        "catalog_cache.json",
    )


class Settings(BaseSettings):
    """Server configuration with environment variable support."""

    # API Configuration
    catalog_base_url: str = Field(
        default="https://opendata.cbs.nl/ODataCatalog",
        description="CBS OData Catalog base URL"
    )
    data_base_url: str = Field(
        # ODataFeed (not ODataApi): CBS only supports the $skip query option on
        # the ODataFeed endpoint. ODataApi returns HTTP 500 for any request with
        # $skip ("The 'Skip' query option is not supported on the ODataApi").
        # ODataFeed is a superset of ODataApi for our usage (same JSON shapes
        # with $format=json) and additionally supports skip-based pagination.
        default="https://opendata.cbs.nl/ODataFeed/OData",
        description="CBS OData data base URL (ODataFeed; supports $skip pagination)"
    )
    ckan_base_url: str = Field(
        default="https://data.overheid.nl/data/api/3/action",
        description="data.overheid.nl CKAN API base URL"
    )

    # Timeouts
    http_timeout: float = Field(
        default=30.0,
        description="HTTP request timeout in seconds"
    )
    connect_timeout: float = Field(
        default=10.0,
        description="HTTP connection timeout in seconds"
    )

    # Paths
    downloads_path: str = Field(
        default="./downloads",
        description="Directory for downloaded datasets"
    )
    cache_file: str = Field(
        default_factory=_default_cache_file,
        description="Path to catalog cache file (per-user cache folder by default; "
                    "resolved at runtime, not at import time)"
    )

    # Limits
    max_records_per_fetch: int = Field(
        default=1_000_000,
        description="Maximum records to fetch in a single operation"
    )
    batch_size: int = Field(
        default=1000,
        description="Batch size for paginated fetches"
    )

    # Server
    transport: str = Field(
        default="stdio",
        description="Transport mode: stdio, http, or sse",
        validation_alias=AliasChoices("NL_OPENDATA_MCP_TRANSPORT", "TRANSPORT"),
    )
    host: str = Field(
        default="127.0.0.1",
        description="Server host for http/sse transport (0.0.0.0 listens on all interfaces)"
    )
    port: int = Field(
        default=8000,
        description="Server port for http/sse transport"
    )
    log_level: str = Field(
        default="ERROR",
        description="Logging level",
        validation_alias=AliasChoices("NL_OPENDATA_MCP_LOG_LEVEL", "LOG_LEVEL"),
    )

    # HTTP Client
    max_connections: int = Field(
        default=100,
        description="Maximum HTTP connections"
    )
    max_keepalive_connections: int = Field(
        default=20,
        description="Maximum keepalive connections"
    )

    # Retry settings
    max_retries: int = Field(
        default=3,
        description="Maximum retry attempts for failed requests"
    )
    retry_min_wait: float = Field(
        default=1.0,
        description="Minimum wait time between retries (seconds)"
    )
    retry_max_wait: float = Field(
        default=10.0,
        description="Maximum wait time between retries (seconds)"
    )

    model_config = {
        "env_prefix": "NL_OPENDATA_MCP_",
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "extra": "ignore"
    }

    @field_validator("log_level")
    @classmethod
    def _normalize_log_level(cls, value: str) -> str:
        """Uppercase the level; fall back to ERROR for invalid values."""
        candidate = value.strip().upper()
        if candidate not in _VALID_LOG_LEVELS:
            logging.getLogger(__name__).warning(
                f"Invalid log level {value!r}; falling back to ERROR"
            )
            return "ERROR"
        return candidate


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()