# Architecture

## Before and after

```mermaid
flowchart LR
    subgraph Before
        A1[Source data] --> B1[Informatica]
        B1 --> C1[Mainframe batch window]
        C1 --> D1[Downstream files]
    end
    subgraph After
        A2[ODH on AWS] --> B2[AWS Glue: Spark SQL]
        B2 --> D2[Downstream files]
    end
```

## Target pipeline

```mermaid
flowchart LR
    ODH[ODH on AWS] --> RAW[(S3 Raw)]
    RAW --> GLUE[AWS Glue job<br/>Spark SQL delta logic]
    PREV[(Previous day snapshot)] --> GLUE
    GLUE --> CUR[(S3 Curated<br/>Partitioned Parquet)]
    CUR --> CAT[Glue Data Catalog]
    CAT --> ATH[Athena / Reporting]
    GLUE --> F1[Pipe-delimited file<br/>Enterprise Search]
    GLUE --> F2[Binary file<br/>Mainframe team]
```

## Layers

| Layer | Purpose |
|---|---|
| Raw (staging) | Daily snapshot as received from ODH |
| Transformed | Cleaned and conformed policy, customer, address, coverage and funds data with Iceberg |
| Curated | Partitioned Parquet, registered in the Glue Catalog, queryable via Athena |

Consistency across the raw, transformed and curated layers follows a Medallion-style design.

## Why these choices

- **Glue (serverless):** no cluster to manage, and it scales with the 2 to 5 GB daily volume.
- **Parquet and partitioning:** columnar storage makes Athena queries faster and cheaper.
- **Glue Catalog:** one metadata layer for the ETL job and for ad-hoc queries.
- **Incremental, not full reload:** only changed records are processed and delivered.
