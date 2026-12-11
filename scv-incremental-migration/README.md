# SCV Incremental Migration (Mainframe to AWS)

> Case study. Client code and data are confidential, so this repo documents the design and includes a demo of the core delta logic on synthetic data.

## Business problem

A daily customer/policy process (SCV) depended on **Informatica** and **Mainframe batch capacity**. The team had to wait for Mainframe batch windows, and the process was hard to run and scale.

## Solution

I built a serverless **AWS Glue incremental-load ETL pipeline** (Spark SQL with delta logic that compares the daily snapshot against the previous one). Data is stored in **partitioned Parquet on S3** and registered in the **Glue Data Catalog**, so it can be queried with **Athena**.

The pipeline now runs as **ODH (AWS) to SCV (AWS)**, with no dependency on Informatica or Mainframe capacity.

## Results

- Processes **2 GB to 5 GB in about 20 minutes** per daily run
- Removed the wait on Mainframe batch windows
- Delivers two outputs on schedule: a **pipe-delimited file** for Enterprise Search and a **binary file** for the Mainframe team
- **Cutover caused no disruption** to either consumer
- Data is queryable through Athena for reporting

## Data covered

Policy, customer, address, coverage and funds data.

## Tech stack

AWS Glue (ETL), Spark SQL, PySpark, S3, Parquet, Glue Data Catalog, Athena

## Contents

| File | Description |
|---|---|
| [architecture.md](./architecture.md) | Architecture diagram and layer explanation |
| [code-flow.md](./code-flow.md) | Step-by-step pipeline logic and design decisions |
| [demo/delta_demo.py](./demo/delta_demo.py) | Runnable PySpark demo of the delta logic (synthetic data) |
