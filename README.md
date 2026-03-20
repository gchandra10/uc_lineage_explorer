# UC Lineage Explorer

## Table Lineage

![](screenshots/00_table_lineage.png)

## Column Lineage

![](screenshots/01_column_lineage.png)

----

## Authenticate to your workspace

```
databricks auth login --profile<>
```

## Create a Apps Bundle

```
databricks bundle init https://github.com/databricks/bundle-examples --template-dir contrib/templates/streamlit-app
```

> Make necessary changes to your App

## Deploy the Apps Bundle

### Validate your updates

```
databricks bundle validate
```

### Deploy to your workspace. This also creates a Databricks App.

```
databricks bundle deploy -t dev
```

### Start the Compute associated to the App

```
databricks apps start uc-lineage-explorer
```

### Map the Scripts to the App and deploy it.

**Dev Deployment**

```
databricks apps deploy uc-lineage-explorer --source-code-path $(databricks bundle summary --output json -t dev | jq -r '.workspace.root_path + "/files/app"')
```

**Prod Deployment**

```
databricks apps deploy uc-lineage-explorer --source-code-path $(databricks bundle summary --output json -t prod | jq -r '.workspace.root_path + "/files/app"')
```

### Misc Commands

```
databricks bundle summary --output json | jq -r '.workspace.root_path'

databricks apps stop uc-lineage-explorer

databricks bundle destroy --auto-approve=True
```

