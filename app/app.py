from fastapi import FastAPI, HTTPException, Query
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from databricks.sdk import WorkspaceClient

app = FastAPI()


def get_workspace_client():
    return WorkspaceClient()


@app.get("/api/catalogs")
def list_catalogs():
    w = get_workspace_client()
    catalogs = list(w.catalogs.list())
    return sorted(
        [c.name for c in catalogs if c.name not in ("__databricks_internal", "system")]
    )


@app.get("/api/schemas")
def list_schemas(catalog: str = Query(...)):
    w = get_workspace_client()
    schemas = list(w.schemas.list(catalog_name=catalog))
    return sorted([s.name for s in schemas])


@app.get("/api/tables")
def list_tables(catalog: str = Query(...), schema: str = Query(...)):
    w = get_workspace_client()
    tables = list(w.tables.list(catalog_name=catalog, schema_name=schema))
    return sorted([t.name for t in tables])


@app.get("/api/columns")
def list_columns(catalog: str = Query(...), schema: str = Query(...), table: str = Query(...)):
    w = get_workspace_client()
    full_name = f"{catalog}.{schema}.{table}"
    table_info = w.tables.get(full_name)
    if table_info.columns:
        return sorted([col.name for col in table_info.columns])
    return []


@app.get("/api/lineage/table/debug")
def debug_table_lineage(catalog: str = Query(...), schema: str = Query(...), table: str = Query(...)):
    w = get_workspace_client()
    full_name = f"{catalog}.{schema}.{table}"
    lineage = w.api_client.do(
        "GET",
        "/api/2.0/lineage-tracking/table-lineage",
        query={"table_name": full_name},
    )
    return lineage


def _build_full_name(info):
    """Build catalog.schema.name from an info dict. Returns full name or empty string."""
    # If "name" looks like a short name (no dots), construct from parts
    name = info.get("name", "")
    catalog = info.get("catalog_name", "")
    schema = info.get("schema_name", "")
    if name and "." in name:
        return name
    if catalog and schema and name:
        return f"{catalog}.{schema}.{name}"
    return name


def extract_lineage_item(item):
    """Extract (name, type, metadata) from a lineage item."""
    meta = {}
    # tableInfo: downstream/upstream tables
    if "tableInfo" in item:
        info = item["tableInfo"]
        full_name = _build_full_name(info)
        table_type = info.get("table_type", "TABLE") or "TABLE"
        meta["catalog"] = info.get("catalog_name", "")
        meta["schema"] = info.get("schema_name", "")
        meta["table_type"] = table_type
        return full_name, table_type, meta
    if "table_info" in item:
        info = item["table_info"]
        full_name = _build_full_name(info)
        table_type = info.get("table_type", "TABLE") or "TABLE"
        meta["catalog"] = info.get("catalog_name", "")
        meta["schema"] = info.get("schema_name", "")
        meta["table_type"] = table_type
        return full_name, table_type, meta
    # fileInfo: upstream files/volumes
    if "fileInfo" in item:
        info = item["fileInfo"]
        path = info.get("path", "")
        securable = info.get("securable_name", "")
        securable_type = info.get("securable_type", "FILE") or "FILE"
        label = securable if securable else path
        meta["path"] = path
        meta["securable_name"] = securable
        meta["securable_type"] = securable_type
        meta["storage_location"] = info.get("storage_location", "")
        if securable and "." in securable:
            parts = securable.split(".")
            meta["catalog"] = parts[0] if len(parts) > 0 else ""
            meta["schema"] = parts[1] if len(parts) > 1 else ""
            meta["volume"] = parts[2] if len(parts) > 2 else ""
        return label, securable_type, meta
    # notebookInfo
    if "notebookInfo" in item:
        info = item["notebookInfo"]
        path = info.get("path", info.get("notebook_id", ""))
        meta["path"] = path
        return path, "NOTEBOOK", meta
    # Fallback
    name = item.get("name", "") or item.get("table_name", "")
    if not name:
        catalog = item.get("catalog_name", "")
        schema = item.get("schema_name", "")
        table = item.get("table_name", "")
        if catalog and schema and table:
            name = f"{catalog}.{schema}.{table}"
    return name, item.get("table_type", "TABLE") or "TABLE", meta


def _fetch_table_columns(w, full_name):
    """Fetch column names for a table/view. Returns list of strings."""
    try:
        tbl = w.tables.get(full_name)
        if tbl.columns:
            return [col.name for col in tbl.columns]
    except Exception:
        pass
    return []


@app.get("/api/lineage/table")
def get_table_lineage(catalog: str = Query(...), schema: str = Query(...), table: str = Query(...)):
    w = get_workspace_client()
    full_name = f"{catalog}.{schema}.{table}"
    try:
        lineage = w.api_client.do(
            "GET",
            "/api/2.0/lineage-tracking/table-lineage",
            query={"table_name": full_name},
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    nodes = []
    edges = []
    seen_nodes = set()

    def add_node(name, node_type="TABLE", direction="center", metadata=None):
        if name not in seen_nodes:
            seen_nodes.add(name)
            parts = name.split(".")
            label = parts[-1] if parts else name
            node = {
                "id": name,
                "label": label,
                "fullName": name,
                "type": node_type,
                "direction": direction,
                "metadata": metadata or {},
            }
            # Fetch columns for TABLE/VIEW/MANAGED/EXTERNAL nodes
            if node_type not in ("VOLUME", "FILE", "NOTEBOOK") and "." in name:
                node["columns"] = _fetch_table_columns(w, name)
                if not node["metadata"].get("catalog") and len(parts) >= 3:
                    node["metadata"]["catalog"] = parts[0]
                    node["metadata"]["schema"] = parts[1]
                    node["metadata"]["table_type"] = node_type
            nodes.append(node)

    # Get the selected table's type
    selected_type = "TABLE"
    try:
        tbl_info = w.tables.get(full_name)
        if tbl_info.table_type:
            raw_type = tbl_info.table_type.value
            # Normalize: MANAGED/EXTERNAL -> TABLE, VIEW stays VIEW
            selected_type = "VIEW" if raw_type == "VIEW" else "TABLE"
    except Exception:
        pass
    add_node(full_name, selected_type, "center", {"catalog": catalog, "schema": schema, "table_type": selected_type})

    upstream_keys = ["upstream_tables", "upstreams"]
    for key in upstream_keys:
        for item in lineage.get(key, []):
            upstream_name, node_type, meta = extract_lineage_item(item)
            if upstream_name and upstream_name != full_name:
                add_node(upstream_name, node_type, "upstream", meta)
                edges.append({"from": upstream_name, "to": full_name})

    downstream_keys = ["downstream_tables", "downstreams"]
    for key in downstream_keys:
        for item in lineage.get(key, []):
            downstream_name, node_type, meta = extract_lineage_item(item)
            if downstream_name and downstream_name != full_name:
                add_node(downstream_name, node_type, "downstream", meta)
                edges.append({"from": full_name, "to": downstream_name})

    return {"nodes": nodes, "edges": edges, "center": full_name}


@app.get("/api/lineage/column/debug")
def debug_column_lineage(
    catalog: str = Query(...),
    schema: str = Query(...),
    table: str = Query(...),
    column: str = Query(...),
):
    w = get_workspace_client()
    full_name = f"{catalog}.{schema}.{table}"
    lineage = w.api_client.do(
        "GET",
        "/api/2.0/lineage-tracking/column-lineage",
        query={"table_name": full_name, "column_name": column},
    )
    return lineage


def extract_column_entries(item):
    """Extract (table_full_name, column_name) pairs from a lineage item."""
    entries = []
    table_name = ""
    col_name = ""

    # Format 1: nested tableInfo/table_info with columns list
    for key in ("tableInfo", "table_info"):
        if key in item:
            info = item[key]
            table_name = _build_full_name(info)
            break

    # Format 2: flat - catalog_name, schema_name, table_name, name (column) at top level
    if not table_name:
        c = item.get("catalog_name", "")
        s = item.get("schema_name", "")
        t = item.get("table_name", "")
        if c and s and t:
            table_name = f"{c}.{s}.{t}"
            # In flat format, "name" is the column name, not the table name
            col_name = item.get("name", "")

    if not table_name:
        return entries

    # If we already got the column name from flat format
    if col_name:
        entries.append((table_name, col_name))
        return entries

    # Nested columns list
    col_list = item.get("columns", [])
    if col_list:
        for col_info in col_list:
            cn = col_info.get("name", col_info.get("column_name", ""))
            if cn:
                entries.append((table_name, cn))
    else:
        cn = item.get("name", item.get("column_name", ""))
        if cn and cn != table_name:
            entries.append((table_name, cn))

    return entries


@app.get("/api/lineage/column")
def get_column_lineage(
    catalog: str = Query(...),
    schema: str = Query(...),
    table: str = Query(...),
    column: str = Query(...),
):
    w = get_workspace_client()
    full_name = f"{catalog}.{schema}.{table}"
    try:
        lineage = w.api_client.do(
            "GET",
            "/api/2.0/lineage-tracking/column-lineage",
            query={"table_name": full_name, "column_name": column},
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    nodes = []
    edges = []
    seen_nodes = set()

    def make_col_id(tbl, col):
        return f"{tbl}::{col}"

    center_id = make_col_id(full_name, column)

    def add_node(node_id, table_name, col_name, direction="center"):
        if node_id not in seen_nodes:
            seen_nodes.add(node_id)
            tbl_short = table_name.split(".")[-1]
            nodes.append({
                "id": node_id,
                "label": f"{tbl_short}.{col_name}",
                "fullName": table_name,
                "column": col_name,
                "type": "COLUMN",
                "direction": direction,
            })

    add_node(center_id, full_name, column, "center")

    upstream_keys = ["upstream_cols", "upstreams"]
    for key in upstream_keys:
        for item in lineage.get(key, []):
            for src_table, src_col in extract_column_entries(item):
                uid = make_col_id(src_table, src_col)
                if uid != center_id:
                    add_node(uid, src_table, src_col, "upstream")
                    edges.append({"from": uid, "to": center_id})

    downstream_keys = ["downstream_cols", "downstreams"]
    for key in downstream_keys:
        for item in lineage.get(key, []):
            for tgt_table, tgt_col in extract_column_entries(item):
                did = make_col_id(tgt_table, tgt_col)
                if did != center_id:
                    add_node(did, tgt_table, tgt_col, "downstream")
                    edges.append({"from": center_id, "to": did})

    return {"nodes": nodes, "edges": edges, "center": center_id}


app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
def serve_index():
    return FileResponse("static/index.html")
