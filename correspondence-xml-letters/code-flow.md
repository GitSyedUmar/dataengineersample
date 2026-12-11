# Code Flow

## Daily run

```mermaid
flowchart TD
    A[Daily trigger] --> B[Read config from DynamoDB]
    B --> C[Read policy events: lapse / premium / reinstatement]
    C --> D[Mask sensitive fields]
    D --> E[Build nested structs per letter]
    E --> F[Convert each record to XML]
    F --> G[Deliver XML to client S3 via Lambda / API]
    G --> H[EventBridge: object-created event]
    H --> I[Lambda consolidates XMLs into one file, row by row]
    I --> J[Downstream generates PDFs]
    G -->|error| K[Retry, then DLQ]
    K --> L[ServiceNow incident]
```

## Step by step

1. **Read configuration** (letter types, settings) from DynamoDB.
2. **Read the day's events** and split them by use case: lapse, premium, reinstatement.
3. **Mask sensitive data** (for example, policy number, email, name) before it goes into XML.
4. **Build nested structs** so each letter has a clean hierarchy: header, policyholder (with address) and policy.
5. **Serialize to XML**, one file per letter.
6. **Deliver** to the downstream S3 curated bucket using Lambda and APIs, with credentials from Secrets Manager.
7. **Consolidate**: when files land, EventBridge triggers a Lambda that merges all XMLs into a single file, one letter per row.
8. **Handle errors**: failed events retry through SQS, then go to the DLQ, and a ServiceNow incident is raised so the business can correct the data at source.

## Design decisions

| Decision | Reason |
|---|---|
| Nested structs | XML is hierarchical; modelling it that way keeps the output valid and easy to extend |
| One row per XML in the consolidated file | Downstream reads one file instead of 1,000+ small ones |
| DLQ plus incident | Errors are visible and routed to the people who can fix the data |
| Masking before serialization | Sensitive values never appear in the XML |

## Pseudo-code

```text
config = dynamodb.get(letter_settings)
events = read(policy_events)

for use_case in [LAPSE, PREMIUM, REINSTATEMENT]:
    df = events.filter(type == use_case)
    df = mask(df, [policy_number, email, name])
    df = build_nested_struct(df)      # header / policyholder.address / policy
    xml = to_xml(df)
    deliver(xml, bucket=client_curated, creds=secrets_manager.get())

on_s3_object_created:
    consolidate(all_xmls_today) -> single_file (one letter per row)

on_failure_after_retries:
    send_to_dlq(); create_servicenow_incident()
```

Runnable demos on synthetic data are in the [demo](./demo) folder.
