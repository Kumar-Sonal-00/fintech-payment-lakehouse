````markdown
# Fintech Payment & Settlement Lakehouse Architecture

## Data Flow

```text
[Payments / Settlements / Merchants]
               │
               ▼
   ┌───────────────────────┐
   │  Bronze (Raw Delta)   │  <- Ingestion & source metadata
   └───────────┬───────────┘
               │
       ┌───────┴───────┐
       ▼               ▼
┌─────────────┐ ┌─────────────────────┐
│ Silver      │ │ Quarantine Table    │  <- INVALID_AMOUNT, MISSING_MERCHANT_ID,
│ (Cleaned &  │ │ (quarantine_reason) │     UNSUPPORTED_CURRENCY
│  Deduplicated)
└──────┬──────┘ └─────────────────────┘
       │
       ▼
┌──────────────────────────────────────────┐
│ Gold (Star Schema + SCD Type 2)          │  <- SCD2 merchant tracking,
│                                          │     payment fact & fee enrichment
└──────────────────┬───────────────────────┘
                   │
                   ▼
         [Analytics / Finance / BI]
```
````
