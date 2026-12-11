# Architecture

```mermaid
flowchart LR
    SRC[(Policy data)] --> SPARK[PySpark job<br/>nested structs + data masking]
    CFG[(DynamoDB<br/>config)] --> SPARK
    SPARK --> L1[Lambda / API delivery]
    SEC[AWS Secrets Manager] --> L1
    L1 --> S3[(Client S3 curated bucket<br/>XML files)]
    S3 -->|object created event| EB[EventBridge]
    EB --> L2[Lambda: consolidation]
    L2 --> OUT[(Single consolidated file)]
    OUT --> PDF[Downstream team:<br/>XML to PDF generation]
    EB -.failed events.-> SQS[SQS]
    SQS -.after retries.-> DLQ[Dead Letter Queue]
    DLQ --> SN[ServiceNow incident]
```

## Component Roles

| Component | Role |
|---|---|
| PySpark | Builds XML records for lapse, premium and reinstatement with nested structs; masks sensitive fields |
| DynamoDB | Holds configuration (for example, letter types and settings) so behaviour changes without code changes |
| Secrets Manager | Stores credentials, so nothing sensitive sits in code or config files |
| Lambda | Delivers files to the downstream bucket and runs consolidation |
| EventBridge | Triggers the next step as soon as files land in S3 |
| SQS and DLQ | Buffers events and holds failed ones after retries so nothing is lost |
| ServiceNow | Raises an incident when errors occur so business users can fix data at source |

## Why these choices

- **Event-driven:** consolidation starts the moment files land, with no polling or manual step.
- **DLQ:** one bad record doesn't block the other 1,000+ letters, and failures stay visible.
- **Config in DynamoDB:** onboarding a change doesn't need a redeploy.
- **Masking in the pipeline:** sensitive customer and policy data is protected before XML leaves the processing layer.
