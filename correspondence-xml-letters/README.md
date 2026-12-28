# Correspondence XML Letters (PySpark (Glue) + Event-Driven AWS)

> Case study. This repo documents the design and includes a demo of the core logic on synthetic data.

## Business Problem

Policyholders must receive correspondence letters (lapse, premium due, reinstatement) on schedule every day. The downstream team generates PDF letters from XML, so the pipeline had to produce **valid, structured XML with sensitive data masked**, reliably and within a daily window.

## Solution

A **PySpark pipeline** builds XML records with **nested structs** and **data masking** for each use case (lapse, premium, reinstatement). The XML lands in the downstream client's **S3 curated bucket** via **AWS Lambda and APIs**. An event-driven flow (**EventBridge, Lambda, SQS with a Dead Letter Queue**) handles delivery, with **DynamoDB** for configuration and **AWS Secrets Manager** for credentials.

Once the XMLs land in S3, an automatic trigger **consolidates them into a single file, row by row**, so the downstream team can generate PDFs faster instead of waiting on individual files.

## Results

- **1,000 to 2,000 XMLs delivered within 15 minutes per day**
- Daily batch kept stable so policyholders received lapse, premium and reinstatement letters on schedule
- **ServiceNow incidents raised automatically on errors**, so business users could correct data at source
- Consolidated single file sped up downstream PDF generation

## Tech stack

PySpark (AWS Glue Python Script), AWS Lambda, EventBridge, SQS and DLQ, DynamoDB, S3, AWS Secrets Manager, StepFunction, ServiceNow (incident handling)

## Contents

| File | Description |
|---|---|
| [architecture.md](./architecture.md) | Architecture diagram and component roles |
| [code-flow.md](./code-flow.md) | Step-by-step flow, error handling and design decisions |
| [demo/xml_demo.py](./demo/xml_demo.py) | PySpark demo: masking, nested structs, XML output (synthetic data) |
| [demo/xml_utils.py](./demo/xml_utils.py) | Helper that converts nested rows to XML |
| [demo/consolidate_demo.py](./demo/consolidate_demo.py) | Demo of merging many XMLs into one file, row by row |
