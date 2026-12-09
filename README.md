# NL OpenData MCP Server

A comprehensive **Model Context Protocol (MCP)** server for accessing Dutch government open data from [CBS (Centraal Bureau voor de Statistiek)](https://www.cbs.nl/) and [data.overheid.nl](https://data.overheid.nl/).

This is a small side project to experiment with MCP and see if it can be useful for accessing Dutch government open data. **It is not production ready and should not be used for production.**

I have tested it with Claude Desktop and LM Studio and it works wreasonably well. It should work with the most MCP clients.
The results are always dependent on the quality of the model you use. Frontier models understand data and mcp tools well and produce good results. Local models may not understand the tools calling and produce unexpected results.

For local models I got the best results using the Devstral2 small model with gpt-oss 20b close second. Context length is a very limiting factor for local models. Yo will need at least 30k tokens context length for basic analysis to work.

---

## ✨ Features

- **📊 Access 4800+ CBS Datasets** - Browse and query statistical data on population, economy, health, environment, and more
- **🔍 Smart Search** - Search datasets by title, summary, or both with local caching for fast results
- **📥 Flexible Data Fetching** - Query, filter, and download datasets in CSV format
- **📈 Client-Side Analysis** - Fetch or save data as CSV; analysis and charts are left to your MCP client
- **🗂️ Dual Source Support** - Check availability across CBS OData and data.overheid.nl

---

## 📦 Installation

### Using uvx (Recommended)

```bash
# Run directly from PyPI
uvx nl-opendata-mcp

# Or run directly from GitHub
uvx --from git+https://github.com/soulnai/nl-opendata-mcp.git nl-opendata-mcp
```

### Install with pip/uv

```bash
# Install from PyPI
uv pip install nl-opendata-mcp

# Install from GitHub
uv pip install git+https://github.com/soulnai/nl-opendata-mcp.git
```

### From Source (Development)

```bash
# Clone the repository
git clone https://github.com/soulnai/nl-opendata-mcp.git
cd nl-opendata-mcp

# Install dependencies and package in editable mode
uv sync
uv pip install -e .

# Run the server
uv run nl-opendata-mcp
```

---

## 🔧 Configuration

### Claude Desktop

Add to your Claude Desktop configuration (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "nl-opendata-mcp": {
      "command": "uvx",
      "args": ["nl-opendata-mcp"]
    }
  }
}
```

### LM Studio

Add to your LM Studio configuration (`mcp.json`):

```json
{
  "mcpServers": {
    "nl-opendata-mcp": {
      "command": "uvx",
      "args": ["nl-opendata-mcp"]
    }
  }
}
```

### With Environment Variables

The server supports different transport modes:

```bash
# Default: stdio transport
uvx nl-opendata-mcp

# HTTP transport (streamable HTTP on 127.0.0.1:8000)
TRANSPORT=http uvx nl-opendata-mcp

# SSE transport (port 8000)
TRANSPORT=sse uvx nl-opendata-mcp
```

All settings use the `NL_OPENDATA_MCP_` prefix. The bare `TRANSPORT` and
`LOG_LEVEL` names are also accepted for compatibility; if both are set, the
prefixed name wins.

| Variable | Default | Description |
|----------|---------|-------------|
| `NL_OPENDATA_MCP_TRANSPORT` | `stdio` | Transport mode: `stdio`, `http` (streamable HTTP), or `sse` |
| `NL_OPENDATA_MCP_HOST` | `127.0.0.1` | Bind address for the `http`/`sse` transports |
| `NL_OPENDATA_MCP_PORT` | `8000` | Bind port for the `http`/`sse` transports |
| `NL_OPENDATA_MCP_LOG_LEVEL` | `ERROR` | Logging level: `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` (invalid values fall back to `ERROR`) |
| `NL_OPENDATA_MCP_DOWNLOADS_PATH` | `./downloads` | Directory for downloaded CSV files |
| `NL_OPENDATA_MCP_CACHE_FILE` | `catalog_cache.json` in the per-user cache folder (Windows: `%LOCALAPPDATA%\nl-opendata-mcp\Cache\`) | Path to the catalog cache file; resolved at runtime so all MCP clients share one cache |
| `NL_OPENDATA_MCP_HTTP_TIMEOUT` | `30.0` | HTTP request timeout in seconds |

Earlier versions of the server wrote `catalog_cache.json` and `dataset_cache.json`
into the folder it was launched from (under `uvx`, whatever
folder the MCP client started it in). Those leftover files are no longer
used and can be deleted.

To listen on all interfaces instead of localhost only:

```bash
NL_OPENDATA_MCP_HOST=0.0.0.0 TRANSPORT=http uvx nl-opendata-mcp
```

> **Warning:** the `http` and `sse` transports have **no authentication**.
> Keep the default `127.0.0.1` binding unless you are exposing the server on a
> trusted network and understand the consequences.

---

## 🛠️ Available Tools

### Discovery Tools

| Tool | Description |
|------|-------------|
| `cbs_list_datasets` | List available datasets from the CBS catalog |
| `cbs_search_datasets` | Search datasets by keyword (in title, summary, or both) |
| `cbs_check_dataset_availability` | Check if a dataset is available via CBS OData or data.overheid.nl |
| `cbs_estimate_dataset_size` | Estimate dataset size before fetching (rows, columns, recommended strategy) |
| `cbs_inspect_dataset_details` | Get comprehensive dataset summary (metadata, structure, sample data) |

### Metadata Tools

| Tool | Description |
|------|-------------|
| `cbs_get_metadata` | Unified metadata tool - get info, structure, dimension values, or custom endpoints |

**`cbs_get_metadata` types:**
- `metadata_type="info"` - Dataset description (TableInfos)
- `metadata_type="structure"` - Column definitions and data types (DataProperties)
- `metadata_type="endpoints"` - Available metadata endpoints
- `metadata_type="dimensions"` - Dimension values with codes for filtering (requires `endpoint_name`)
- `metadata_type="custom"` - Query custom endpoint (requires `endpoint_name`)

### Data Fetching Tools

| Tool | Description |
|------|-------------|
| `cbs_query_dataset` | Query data with filtering and column selection |
| `cbs_save_dataset` | Save dataset to CSV (use `fetch_all=True` for complete dataset) |
| `cbs_list_local_datasets` | List CSV files saved in the downloads directory |

> **Note:** `cbs_save_dataset` always fetches fresh data from CBS and always
> writes the file — saving to a file name that already exists replaces that
> file. There is no dataset cache. In `http`/`sse` mode, saved files are
> written on the machine running the server (in its downloads folder), not on
> the machine running the MCP client.

---

## 📖 Usage Examples

### 1. Discovering Datasets

**List available datasets:**
```
Use cbs_list_datasets with top=20 to see the first 20 datasets
```

**Search for population data:**
```
Use cbs_search_datasets with query="bevolking" to find population datasets
```

**Search only in titles:**
```
Use cbs_search_datasets with query="inflatie" and search_field="title"
```

---

### 2. Exploring a Dataset

**Get a comprehensive overview (recommended first step):**
```
Use cbs_inspect_dataset_details with dataset_id="85313NED"

# Returns:
# - Source confirmation (CBS OData or data.overheid.nl)
# - Title and description
# - Column definitions with types
# - Sample data (first 5 rows)
```

**Check dataset size before fetching:**
```
Use cbs_estimate_dataset_size with dataset_id="85313NED"

# Returns:
# - Estimated row count
# - Column count
# - Recommended fetch strategy
```

**Get detailed column structure:**
```
Use cbs_get_metadata with dataset_id="85313NED" and metadata_type="structure"

# Returns CSV with: Key, Type, Title, Description for each column
```

---

### 3. Querying Data

**Basic query with pagination:**
```
Use cbs_query_dataset with:
  - dataset_id="85313NED"
  - top=100
  - skip=0
```

**Query with OData filter:**
```
Use cbs_query_dataset with:
  - dataset_id="85313NED"
  - filter="Perioden eq '2023JJ00'"
  - top=50
```

**Select specific columns:**
```
Use cbs_query_dataset with:
  - dataset_id="85313NED"
  - select=["Perioden", "TotaleBevolking_1", "Mannen_2", "Vrouwen_3"]
  - top=100
```

**Query with multiple conditions:**
```
Use cbs_query_dataset with:
  - dataset_id="85313NED"
  - filter="Perioden eq '2023JJ00' and Leeftijd eq '10000'"
```

---

### 4. Downloading Full Datasets

**Save complete dataset to CSV:**
```
Use cbs_save_dataset with:
  - dataset_id="85313NED"
  - file_name="population_data.csv"
  - fetch_all=true
```

---

### 5. Analyzing Data

This server does not execute analysis code itself - analysis and charts are left to your MCP client. It fetches and exports data; your client does the rest.

**Query a slice of data for analysis:**
```
Use cbs_query_dataset with:
  - dataset_id="85313NED"
  - filter="Perioden eq '2023JJ00'"
  - top=100
```

**Or save a CSV and analyze it with your client's own tools:**
```
Use cbs_save_dataset with:
  - dataset_id="85313NED"
  - file_name="population_data.csv"
  - fetch_all=true
```

For example, a CLI coding agent can read the saved CSV and write pandas/matplotlib scripts to compute statistics and charts. Use `cbs_list_local_datasets` to see which CSV files are already in the downloads directory.

---

### 6. Working with Metadata

**Get classification codes (e.g., gender categories):**
```
Use cbs_get_metadata with:
  - dataset_id="85313NED"
  - metadata_type="dimensions"
  - endpoint_name="Geslacht"
```

**Get time period definitions:**
```
Use cbs_get_metadata with:
  - dataset_id="85313NED"
  - metadata_type="dimensions"
  - endpoint_name="Perioden"
```

---

## 🎯 Common Workflows

### Workflow 1: Quick Data Exploration

```plaintext
1. cbs_search_datasets(query="unemployment")              # Find relevant datasets
2. cbs_inspect_dataset_details(dataset_id="82809NED")     # Get overview
3. cbs_query_dataset(dataset_id="82809NED", top=10)       # Preview data
```

### Workflow 2: Full Dataset Analysis

```plaintext
1. cbs_estimate_dataset_size(dataset_id="85313NED")           # Check size
2. cbs_save_dataset(dataset_id="85313NED", fetch_all=True)    # Save full dataset to CSV
3. Analyze the CSV with your client's own tools (e.g. pandas/matplotlib scripts)
```

### Workflow 3: Filtered Data Export

```plaintext
1. cbs_get_metadata(dataset_id="85313NED", metadata_type="structure")  # Get column names
2. cbs_get_metadata(dataset_id="85313NED", metadata_type="dimensions", endpoint_name="Perioden")  # Get period codes
3. cbs_query_dataset(dataset_id="85313NED", filter="Perioden eq '2023JJ00'", select=["..."])  # Query
4. cbs_save_dataset(dataset_id="85313NED", file_name="filtered_data.csv")  # Export
```

---

## 📁 Output Formats

| Format | Use Case |
|--------|----------|
| **CSV** | Universal compatibility, works with Excel, Pandas, etc. |

---

## 🔗 OData Filter Examples

The CBS OData API uses OData v3 syntax for filtering:

```plaintext
# Exact match
Perioden eq '2023JJ00'

# Substring match
substringof('Amsterdam', RegioS)

# Multiple conditions
Perioden eq '2023JJ00' and Leeftijd eq '10000'

# OR conditions
Geslacht eq '1100' or Geslacht eq '2000'

# Numeric comparisons
TotaleBevolking_1 gt 100000
```

---

## 📚 Resources

- [CBS Open Data Portal](https://opendata.cbs.nl/)
- [CBS OData Documentation](https://www.cbs.nl/en-gb/our-services/open-data/statline-as-open-data)
- [data.overheid.nl](https://data.overheid.nl/)
- [MCP Protocol Specification](https://modelcontextprotocol.io/)

---
