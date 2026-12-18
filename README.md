# Supply Chain & Retail Operations Control Tower (Databricks Data + AI POC)

An end-to-end **Data & AI Product POC** on Databricks covering the complete retail & supply chain lifecycle (**Supplier Sourcing → PO → Physical Shipments → Dock GRN → Inventory & Transfers → Customer Orders & Payments**) across **Data Engineering** (Weeks 1–3 on **Databricks Free Edition**) and **ML + Agentic GenAI** (Weeks 4–6 on **Azure Databricks Free Trial**).

## Architecture Highlights
- **3 Source Paradigms:**
  1. **Structured (14 ERP & Retail CSV Tables):** Suppliers, Locations, SKUs, Carriers, Approved Vendor Matrix, POs, PO Lines, Shipments, Dock Goods Receipts (GRN), Inventory Snapshots, DC-to-Store Transfers, Customers, Customer Orders & Order Lines.
  2. **Semi-Structured Streaming (2 JSON Topics):** Shipment Telemetry (`telemetry_stream`) and Store POS/RFID/BOPIS Alerts (`pos_events_stream`) ingested via **Auto Loader + `VARIANT`**.
  3. **Unstructured PDFs (50+ Documents):** Supplier SLA Contracts, Bills of Lading & Inspection Reports, and Store/Logistics SOPs parsed natively via **`ai_parse_document()`** and **`ai_extract()`**.
- **Lakeflow Declarative Pipelines (`pyspark.pipelines`):**
  - **Bronze:** 14 structured streams + 2 `VARIANT` JSON streams + `ai_parse_document()` PDFs
  - **Silver:** Deduplication + `@dp.expect_all_or_drop` + Quarantine table + `create_auto_cdc_flow` (SCD2) + Liquid Clustering + `ai_extract()`
  - **Gold (7 Data Products):** `gold_order_risk_360`, `gold_store_stockout_radar`, `gold_customer_impact_360`, `gold_supplier_scorecard`, `gold_carrier_lane_performance`, `gold_daily_retail_sales`, `gold_knowledge_chunks`

## Quickstart (Week 1 on Databricks Free Edition)

1. **Generate the 3-source dataset locally (`medium` ≈ 80k rows, `prod` ≈ 350k rows):**
   ```powershell
   python src/generators/generate_3_sources.py --output-base ./sample_data --mode initial --scale medium
   ```

2. **Initialize Unity Catalog in Databricks SQL Editor:**
   Run `src/sql/00_unity_catalog_setup.sql` on your Free Edition 2X-Small SQL Warehouse.

3. **Upload `sample_data/*` into Unity Catalog Volumes (`/Volumes/sc_control_tower/raw_landing/`):**
   Upload `erp_extracts/`, `telemetry_stream/`, `pos_events_stream/`, and `documents/` via Databricks UI or CLI (keep trailing `/` so files copy directly into each Volume):
   ```powershell
   databricks fs cp -r ./sample_data/erp_extracts/      dbfs:/Volumes/sc_control_tower/raw_landing/erp_extracts/
   databricks fs cp -r ./sample_data/telemetry_stream/  dbfs:/Volumes/sc_control_tower/raw_landing/telemetry_stream/
   databricks fs cp -r ./sample_data/pos_events_stream/ dbfs:/Volumes/sc_control_tower/raw_landing/pos_events_stream/
   databricks fs cp -r ./sample_data/documents/         dbfs:/Volumes/sc_control_tower/raw_landing/documents/
   ```

4. **Deploy via Databricks Asset Bundles (DABs):**
   Set your `warehouse_id` in `databricks.yml`, authenticate (`databricks auth login`), and run:
   ```powershell
   databricks bundle validate -t free_edition
   databricks bundle deploy -t free_edition
   databricks bundle run supply_chain_lakeflow_pipeline -t free_edition
   ```
