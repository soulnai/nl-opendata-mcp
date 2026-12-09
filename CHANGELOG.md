# CHANGELOG

<!-- version list -->

## v2.0.1 (2026-12-09)

### Bug Fixes

- Per-user catalog cache and always-fresh dataset saves
  ([`c6a21f7`](https://github.com/soulnai/nl-opendata-mcp/commit/c6a21f7e667f3d5d37bb88f09703e2fbc8543e48))


## v2.0.0 (2026-12-09)

### Build System

- **deps**: Upgrade locked packages that lack Python 3.15 wheels
  ([`483b047`](https://github.com/soulnai/nl-opendata-mcp/commit/483b047d06f1d7ef041e4622f629e53449de7eb6))

### Features

- Move to the official MCP SDK, drop the Python sandbox and prompts
  ([`82c6985`](https://github.com/soulnai/nl-opendata-mcp/commit/82c698501ca3cd6e571bd204fd8e268a013c3781))

### Breaking Changes

- The two analysis tools and the three MCP prompts are removed, NL_OPENDATA_MCP_USE_PYTHON_ANALYSIS
  no longer exists, and the HTTP/SSE default host is now 127.0.0.1 instead of 0.0.0.0.


## v1.1.2 (2026-06-26)

### Bug Fixes

- Correct get_metadata call in analyst prompt
  ([`6d6e7ad`](https://github.com/soulnai/nl-opendata-mcp/commit/6d6e7ad0ec2ddab08e22be4d97b1076903bce3f6))


## v1.1.1 (2026-06-26)

### Bug Fixes

- Use CBS ODataFeed endpoint so $skip pagination works
  ([`4f1d084`](https://github.com/soulnai/nl-opendata-mcp/commit/4f1d08468cf089dce7370de44ca9deb79cd24118))

### Refactoring

- Remove unused DuckDB export and split live API tests in CI
  ([`b932626`](https://github.com/soulnai/nl-opendata-mcp/commit/b9326268a13b2054a15bf7a68d3965486dbe89b5))


## v1.1.0 (2026-02-27)

### Features

- Fix missing parameter
  ([`f6d1d18`](https://github.com/soulnai/nl-opendata-mcp/commit/f6d1d182a0ac47ddb61e45384235607373801f1f))


## v1.0.4 (2026-01-01)

### Bug Fixes

- Correct variable name
  ([`a918b27`](https://github.com/soulnai/nl-opendata-mcp/commit/a918b27a9da162e6752d8a6d8bed64d076b05f4c))


## v1.0.3 (2025-12-20)

### Bug Fixes

- Missing abspath
  ([`2434f1a`](https://github.com/soulnai/nl-opendata-mcp/commit/2434f1ad48976db81ab0101d9b4a383ac3b54124))


## v1.0.2 (2025-12-17)


## v1.0.1 (2025-12-17)

### Bug Fixes

- Release to pypi
  ([`abfb839`](https://github.com/soulnai/nl-opendata-mcp/commit/abfb839ac98e12b8aabeda39c8ec1a9ecc498385))


## v1.0.0 (2025-12-17)

- Initial Release
