# Code Flow

## Daily run

```mermaid
flowchart TD
    A[Start: daily Glue job] --> B[Read today's snapshot from S3]
    B --> C[Read previous snapshot]
    C --> D[Add row hash over business columns]
    D --> E[Full outer join on business key]
    E --> F{Classify record}
    F -->|only in today| G[INSERT]
    F -->|only in previous| H[DELETE]
    F -->|hash differs| I[UPDATE]
    F -->|hash same| J[Unchanged: skip]
    G --> K[Delta dataset]
    H --> K
    I --> K
    K --> L[Write partitioned Parquet to S3]
    K --> M[Write pipe-delimited file]
    K --> N[Write binary file]
    L --> O[Update Glue Catalog]
    O --> P[End]
    M --> P
    N --> P
```

## Step by step

1. **Read both snapshots** (today and previous) for each entity: policy, customer, address, coverage, funds.
2. **Hash the business columns** so a changed record can be detected by comparing one value instead of every column.
3. **Full outer join on the business key** to see records present on one side only or both.
4. **Classify** each record as insert, update, delete or unchanged.
5. **Keep only the delta**, which is a small part of the full dataset.
6. **Write outputs**:
   - Partitioned Parquet to S3 (queryable via Athena)
   - Pipe-delimited file for Enterprise Search
   - Binary file for the Mainframe team
7. **Update the Glue Catalog** so new partitions are visible.

## Design decisions

| Decision | Reason |
|---|---|
| Hash comparison instead of column-by-column | Faster and simpler, and it handles wide tables |
| Spark SQL | Easier for the team to read and maintain than the legacy logic |
| Same delta feeds all outputs | One source of truth, so outputs can't disagree |
| Parallel run before cutover | Allowed a no-disruption switch from Mainframe |

## Pseudo-code

```text
prev  = read(snapshot_previous)
curr  = read(snapshot_today)

prev.hash = hash(business_columns)
curr.hash = hash(business_columns)

joined = full_outer_join(curr, prev, on=business_key)

delta = joined
  where prev missing            -> flag 'I'
  where curr missing            -> flag 'D'
  where both exist, hashes differ -> flag 'U'

write_parquet(delta, partition_by=load_date)
write_delimited(delta, sep='|')
write_binary(delta)
refresh_catalog()
```

A runnable version on synthetic data is in [demo/delta_demo.py](./demo/delta_demo.py).
