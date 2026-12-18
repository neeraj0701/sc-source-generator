"""Lakeflow Declarative Pipeline: Enterprise Supply Chain & Retail Control Tower.

Ingests & transforms 3 source paradigms into Unity Catalog Bronze -> Silver -> Gold:
1. Structured (14 ERP & Retail tables via Auto Loader Parquet / Lakehouse Federation on Azure)
2. Semi-Structured Streaming (2 JSON streams via Auto Loader -> VARIANT -> Dedup & Quarantine)
3. Unstructured PDFs (Auto Loader binaryFile -> ai_parse_document() -> ai_extract() -> RAG Chunks)
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F


CATALOG = spark.conf.get("sc.catalog", "sc_control_tower")
RAW_BASE = spark.conf.get("sc.raw_volume_path", "/Volumes/sc_control_tower/raw_landing")

TELEMETRY_RULES = {
    "valid_event_id": "event_id IS NOT NULL",
    "valid_shipment_id": "shipment_id IS NOT NULL",
    "valid_po_id": "po_id IS NOT NULL",
    "valid_temp_range": "temp_c BETWEEN -40.0 AND 60.0",
    "valid_humidity": "humidity_pct BETWEEN 0.0 AND 100.0",
}

ERP_BRONZE_SPECS = [
    ("bronze_erp_suppliers", "erp_suppliers", "Vendor master & CDC deltas"),
    ("bronze_erp_locations", "erp_locations", "Stores, Regional DCs & Cold Hubs"),
    ("bronze_erp_products_skus", "erp_products_skus", "Product SKU catalog & cold-chain thresholds"),
    ("bronze_erp_carriers", "erp_carriers", "Freight & logistics carrier master"),
    ("bronze_erp_supplier_skus", "erp_supplier_skus", "Approved Vendor List & backup priority"),
    ("bronze_erp_purchase_orders", "erp_purchase_orders", "Inbound Purchase Order headers"),
    ("bronze_erp_purchase_order_lines", "erp_purchase_order_lines", "Inbound PO SKU line items"),
    ("bronze_erp_shipments", "erp_shipments", "Physical inbound shipments / ASN"),
    ("bronze_erp_goods_receipts", "erp_goods_receipts", "Warehouse dock GRN & QA inspection counts"),
    ("bronze_erp_store_inventory", "erp_store_inventory_snapshots", "Daily store/DC inventory balances"),
    ("bronze_erp_transfer_orders", "erp_transfer_orders", "Internal Regional DC -> Store transfers"),
    ("bronze_erp_customers", "erp_customers", "Retail end-customer profiles & loyalty tiers"),
    ("bronze_erp_customer_orders", "erp_customer_orders", "Customer POS, Web BOPIS & delivery headers"),
    ("bronze_erp_customer_order_lines", "erp_customer_order_lines", "Customer basket line items & promos"),
]


# =============================================================================
# BRONZE LAYER: 14 Structured Streams + 2 VARIANT JSON Streams + Parsed PDFs
# =============================================================================

def _register_erp_bronze(table_name: str, folder_name: str, comment: str) -> None:
    @dp.table(name=f"{CATALOG}.bronze.{table_name}", comment=comment)
    def _ingest_parquet():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .load(f"{RAW_BASE}/erp_extracts/{folder_name}")
            .withColumn("ingested_at", F.current_timestamp())
        )


for _tbl, _folder, _desc in ERP_BRONZE_SPECS:
    _register_erp_bronze(_tbl, _folder, _desc)


@dp.table(
    name=f"{CATALOG}.bronze.bronze_telemetry_raw",
    comment="Raw streaming IoT shipment telemetry JSON stored natively as VARIANT",
)
def bronze_telemetry_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .load(f"{RAW_BASE}/telemetry_stream")
        .select(
            F.expr("parse_json(value)").alias("raw_payload"),
            F.col("_metadata.file_path").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


@dp.table(
    name=f"{CATALOG}.bronze.bronze_pos_events_raw",
    comment="Raw streaming POS, RFID shelf & BOPIS JSON events stored as VARIANT",
)
def bronze_pos_events_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .load(f"{RAW_BASE}/pos_events_stream")
        .select(
            F.expr("parse_json(value)").alias("raw_payload"),
            F.col("_metadata.file_path").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


@dp.table(
    name=f"{CATALOG}.bronze.bronze_parsed_documents",
    comment="Unstructured PDFs parsed into layout VARIANT via native ai_parse_document()",
)
def bronze_parsed_documents():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.pdf")
        .load(f"{RAW_BASE}/documents")
        .select(
            F.col("path").alias("doc_path"),
            F.regexp_extract(F.col("path"), r"([^/]+)\.pdf$", 1).alias("doc_id"),
            F.col("modificationTime").alias("doc_modified_at"),
            F.expr("ai_parse_document(content)").alias("parsed_doc"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


# =============================================================================
# SILVER LAYER: Deduplication, Expectations + Quarantine, SCD2 & AI Extraction
# =============================================================================

@dp.temporary_view(name="telemetry_flattened_vw")
def telemetry_flattened_vw():
    return (
        spark.readStream.table(f"{CATALOG}.bronze.bronze_telemetry_raw")
        .select(
            F.expr("raw_payload:event_id::string").alias("event_id"),
            F.expr("try_to_timestamp(raw_payload:event_ts::string)").alias("event_ts"),
            F.expr("raw_payload:shipment_id::string").alias("shipment_id"),
            F.expr("raw_payload:po_id::string").alias("po_id"),
            F.expr("raw_payload:carrier_id::string").alias("carrier_id"),
            F.expr("raw_payload:event_type::string").alias("event_type"),
            F.expr("raw_payload:gps.lat::double").alias("lat"),
            F.expr("raw_payload:gps.lon::double").alias("lon"),
            F.expr("raw_payload:gps.speed_kmh::double").alias("speed_kmh"),
            F.expr("raw_payload:environment.temp_c::double").alias("temp_c"),
            F.expr("raw_payload:environment.humidity_pct::double").alias("humidity_pct"),
            F.expr("raw_payload:environment.shock_g::double").alias("shock_g"),
            F.expr("raw_payload:environment.door_open_flag::boolean").alias("door_open_flag"),
            F.expr("raw_payload:risk_signals.weather_severity::string").alias("weather_severity"),
            F.expr("raw_payload:risk_signals.port_congestion_idx::double").alias("port_congestion_idx"),
            F.expr("raw_payload:risk_signals.customs_delay_hours::int").alias("customs_delay_hours"),
            F.col("ingested_at"),
        )
        .dropDuplicates(["event_id"])
    )


@dp.table(
    name=f"{CATALOG}.silver.silver_telemetry_events",
    comment="Validated & deduplicated telemetry events with Liquid Clustering",
    cluster_by=["po_id", "shipment_id"],
)
@dp.expect_all_or_drop(TELEMETRY_RULES)
def silver_telemetry_events():
    return spark.readStream.table("telemetry_flattened_vw")


@dp.table(
    name=f"{CATALOG}.silver.silver_telemetry_quarantine",
    comment="Quarantine table capturing malformed or out-of-range telemetry readings",
)
def silver_telemetry_quarantine():
    return spark.readStream.table("telemetry_flattened_vw").filter(
        "event_id IS NULL OR shipment_id IS NULL OR po_id IS NULL "
        "OR temp_c NOT BETWEEN -40.0 AND 60.0 OR humidity_pct NOT BETWEEN 0.0 AND 100.0"
    )


@dp.table(
    name=f"{CATALOG}.silver.silver_pos_events",
    comment="Cleansed store POS, RFID shelf & BOPIS alerts with Liquid Clustering",
    cluster_by=["location_id", "sku_id"],
)
@dp.expect_all_or_drop({"valid_pos_event": "event_id IS NOT NULL AND location_id IS NOT NULL"})
def silver_pos_events():
    return (
        spark.readStream.table(f"{CATALOG}.bronze.bronze_pos_events_raw")
        .select(
            F.expr("raw_payload:event_id::string").alias("event_id"),
            F.expr("try_to_timestamp(raw_payload:event_ts::string)").alias("event_ts"),
            F.expr("raw_payload:location_id::string").alias("location_id"),
            F.expr("raw_payload:sku_id::string").alias("sku_id"),
            F.expr("raw_payload:customer_id::string").alias("customer_id"),
            F.expr("raw_payload:channel::string").alias("channel"),
            F.expr("raw_payload:delta_qty::int").alias("delta_qty"),
            F.expr("raw_payload:shelf_sensor.aisle::string").alias("aisle"),
            F.expr("raw_payload:shelf_sensor.low_stock_alert::boolean").alias("low_stock_alert"),
            F.expr("raw_payload:shelf_sensor.est_hours_to_empty::double").alias("est_hours_to_empty"),
            F.col("ingested_at"),
        )
        .dropDuplicates(["event_id"])
    )


# SCD Type 2 Supplier Dimension via Lakeflow Auto CDC
dp.create_streaming_table(
    name=f"{CATALOG}.silver.silver_suppliers",
    comment="SCD Type 2 supplier master tracked via Lakeflow Auto CDC",
)

dp.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.silver_suppliers",
    source=f"{CATALOG}.bronze.bronze_erp_suppliers",
    keys=["supplier_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type="2",
)


@dp.materialized_view(
    name=f"{CATALOG}.silver.silver_purchase_orders",
    comment="Cleansed inbound Purchase Orders with Liquid Clustering",
    cluster_by=["supplier_id", "destination_location_id"],
)
def silver_purchase_orders():
    return (
        spark.read.table(f"{CATALOG}.bronze.bronze_erp_purchase_orders")
        .withColumn("created_ts", F.to_timestamp("created_ts"))
        .withColumn("promised_delivery_ts", F.to_timestamp("promised_delivery_ts"))
        .dropDuplicates(["po_id"])
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.silver_shipments",
    comment="Physical inbound shipments & arrival timings with Liquid Clustering",
    cluster_by=["po_id", "carrier_id"],
)
def silver_shipments():
    return (
        spark.read.table(f"{CATALOG}.bronze.bronze_erp_shipments")
        .withColumn("shipped_ts", F.to_timestamp("shipped_ts"))
        .withColumn("eta_ts", F.to_timestamp("eta_ts"))
        .withColumn("actual_arrival_ts", F.try_to_timestamp("actual_arrival_ts"))
        .dropDuplicates(["shipment_id"])
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.silver_store_inventory",
    comment="Daily store/DC inventory with days-of-cover and ATP metrics",
    cluster_by=["location_id", "sku_id"],
)
def silver_store_inventory():
    return (
        spark.read.table(f"{CATALOG}.bronze.bronze_erp_store_inventory")
        .withColumn("snapshot_date", F.to_date("snapshot_date"))
        .withColumn(
            "atp_days_of_cover",
            F.round(F.col("available_to_promise_qty") / F.greatest(F.col("daily_demand_avg"), F.lit(1)), 2),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.silver_customer_orders",
    comment="Unified customer checkout, BOPIS & delivery orders with Liquid Clustering",
    cluster_by=["fulfillment_location_id", "customer_id"],
)
def silver_customer_orders():
    return (
        spark.read.table(f"{CATALOG}.bronze.bronze_erp_customer_orders")
        .withColumn("order_ts", F.to_timestamp("order_ts"))
        .withColumn("promised_ready_ts", F.to_timestamp("promised_ready_ts"))
        .dropDuplicates(["customer_order_id"])
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.silver_document_intelligence",
    comment="Extracted text & structured SLA terms from unstructured PDFs via AI Functions",
)
def silver_document_intelligence():
    return (
        spark.read.table(f"{CATALOG}.bronze.bronze_parsed_documents")
        .withColumn(
            "full_text",
            F.expr(
                "concat_ws('\n', transform(parsed_doc:document:elements::array<variant>, e -> e:content::string))"
            ),
        )
        .withColumn(
            "doc_type",
            F.when(F.col("doc_id").startswith("supplier_sla_"), F.lit("SUPPLIER_SLA"))
            .when(F.col("doc_id").startswith("bol_inspection_"), F.lit("BOL_INSPECTION"))
            .when(F.col("doc_id").startswith("sop_"), F.lit("OPERATIONS_SOP"))
            .otherwise(F.lit("OTHER")),
        )
        .withColumn(
            "supplier_id",
            F.when(
                F.col("doc_id").startswith("supplier_sla_"),
                F.regexp_extract(F.col("doc_id"), r"supplier_sla_(SUP-\d+)", 1),
            ),
        )
        .withColumn(
            "shipment_id",
            F.when(
                F.col("doc_id").startswith("bol_inspection_"),
                F.regexp_extract(F.col("doc_id"), r"bol_inspection_(?:\d{4}-\d{2}-\d{2}_)?(SHP-\d+)", 1),
            ),
        )
        .withColumn(
            "extracted_sla",
            F.when(
                F.col("doc_type") == "SUPPLIER_SLA",
                F.expr(
                    "ai_extract(full_text, array('max_temp_c', 'late_penalty_pct', 'max_delay_hours'))"
                ),
            ),
        )
    )


# =============================================================================
# GOLD LAYER: 7 Business Data Products (BI, Genie, Delta Sharing, ML & RAG)
# =============================================================================

@dp.materialized_view(
    name=f"{CATALOG}.gold.gold_order_risk_360",
    comment="Master PO Command Table joining POs, Lines, Shipments, GRN, Telemetry & PDF SLAs",
)
def gold_order_risk_360():
    pos = spark.read.table(f"{CATALOG}.silver.silver_purchase_orders")
    po_line_agg = (
        spark.read.table(f"{CATALOG}.bronze.bronze_erp_purchase_order_lines").alias("pol")
        .join(spark.read.table(f"{CATALOG}.bronze.bronze_erp_products_skus").alias("sku"), "sku_id", "left")
        .groupBy("pol.po_id")
        .agg(
            F.sum("pol.ordered_qty").alias("total_ordered_qty"),
            F.round(F.sum("pol.line_total_usd"), 2).alias("total_po_value_usd"),
            F.max(F.col("sku.requires_cold_chain").cast("int")).cast("boolean").alias("has_cold_chain_sku"),
        )
    )
    ships = spark.read.table(f"{CATALOG}.silver.silver_shipments").select(
        "po_id", "shipment_id", "carrier_id", "origin_city", "shipped_ts",
        "eta_ts", "actual_arrival_ts", "shipment_status",
    )
    grns = spark.read.table(f"{CATALOG}.bronze.bronze_erp_goods_receipts").select(
        "po_id", "grn_id", "qa_status", "accepted_qty", "damaged_rejected_qty", "shortage_qty"
    )
    suppliers = (
        spark.read.table(f"{CATALOG}.silver.silver_suppliers")
        .filter("__END_AT IS NULL")
        .select("supplier_id", "supplier_name", "country", "tier", "lead_time_days", "reliability_baseline")
    )
    carriers = spark.read.table(f"{CATALOG}.bronze.bronze_erp_carriers").select(
        "carrier_id", "carrier_name", "transport_mode", "cold_chain_certified", "base_on_time_rate"
    )
    slas = (
        spark.read.table(f"{CATALOG}.silver.silver_document_intelligence")
        .filter("doc_type = 'SUPPLIER_SLA'")
        .select(
            "supplier_id",
            F.expr("try_cast(extracted_sla:max_temp_c AS DOUBLE)").alias("sla_max_temp_c"),
            F.expr("try_cast(extracted_sla:late_penalty_pct AS DOUBLE)").alias("sla_late_penalty_pct"),
            F.expr("try_cast(extracted_sla:max_delay_hours AS INT)").alias("sla_max_delay_hours"),
        )
    )
    tel_agg = (
        spark.read.table(f"{CATALOG}.silver.silver_telemetry_events")
        .groupBy("po_id")
        .agg(
            F.max("event_ts").alias("last_telemetry_ts"),
            F.max("temp_c").alias("max_observed_temp_c"),
            F.max("port_congestion_idx").alias("max_port_congestion_idx"),
            F.max("customs_delay_hours").alias("max_customs_delay_hours"),
            F.max("shock_g").alias("max_shock_g"),
            F.sum(F.when(F.col("event_type").isin("TEMP_ALERT", "CUSTOMS_HOLD"), 1).otherwise(0)).alias("alert_event_count"),
        )
    )

    return (
        pos.join(po_line_agg, "po_id", "left")
        .join(ships, "po_id", "left")
        .join(grns, "po_id", "left")
        .join(suppliers, "supplier_id", "left")
        .join(carriers, "carrier_id", "left")
        .join(slas, "supplier_id", "left")
        .join(tel_agg, "po_id", "left")
        .withColumn(
            "sla_temp_breach_flag",
            F.coalesce(F.col("has_cold_chain_sku") & (F.col("max_observed_temp_c") > F.col("sla_max_temp_c")), F.lit(False)),
        )
        .withColumn(
            "is_delayed_label",
            F.when(F.col("po_status").isin("DELAYED_RECEIVED", "AT_RISK"), F.lit(1)).otherwise(F.lit(0)),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.gold.gold_store_stockout_radar",
    comment="Store + SKU stockout radar combining ATP inventory, RFID alerts, incoming POs & VIP impact",
)
def gold_store_stockout_radar():
    inv = spark.read.table(f"{CATALOG}.silver.silver_store_inventory")
    latest_date_df = inv.agg(F.max("snapshot_date").alias("snapshot_date"))
    latest_inv = inv.join(latest_date_df, "snapshot_date", "inner")

    rfid_agg = (
        spark.read.table(f"{CATALOG}.silver.silver_pos_events")
        .groupBy("location_id", "sku_id")
        .agg(
            F.min("est_hours_to_empty").alias("min_est_hours_to_empty"),
            F.sum(F.when(F.col("low_stock_alert"), 1).otherwise(0)).alias("low_stock_alert_count"),
        )
    )
    cust_impact = (
        spark.read.table(f"{CATALOG}.silver.silver_customer_orders").alias("co")
        .join(spark.read.table(f"{CATALOG}.bronze.bronze_erp_customer_order_lines").alias("col"), "customer_order_id")
        .join(spark.read.table(f"{CATALOG}.bronze.bronze_erp_customers").alias("cust"), "customer_id", "left")
        .filter("co.order_status IN ('PENDING_STOCK', 'AT_RISK_CANCEL')")
        .groupBy(F.col("co.fulfillment_location_id").alias("location_id"), F.col("col.sku_id"))
        .agg(
            F.countDistinct("co.customer_order_id").alias("at_risk_customer_orders"),
            F.sum(F.when(F.col("cust.loyalty_tier") == "VIP", 1).otherwise(0)).alias("vip_customers_impacted"),
            F.round(F.sum("col.line_total_usd"), 2).alias("at_risk_customer_revenue_usd"),
        )
    )

    return (
        latest_inv.join(rfid_agg, ["location_id", "sku_id"], "left")
        .join(cust_impact, ["location_id", "sku_id"], "left")
        .withColumn(
            "critical_stockout_risk",
            F.col("stockout_flag") | (F.col("atp_days_of_cover") < 2.5) | (F.coalesce(F.col("min_est_hours_to_empty"), F.lit(99.0)) < 24.0),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.gold.gold_customer_impact_360",
    comment="Pending or at-risk customer orders joined to VIP tiers & store stockout radar",
)
def gold_customer_impact_360():
    co = spark.read.table(f"{CATALOG}.silver.silver_customer_orders").filter(
        "order_status IN ('PENDING_STOCK', 'AT_RISK_CANCEL', 'ALLOCATED')"
    )
    col_lines = spark.read.table(f"{CATALOG}.bronze.bronze_erp_customer_order_lines")
    cust = spark.read.table(f"{CATALOG}.bronze.bronze_erp_customers").select(
        "customer_id", "loyalty_tier", "customer_segment", "city", "region"
    )
    return (
        co.join(cust, "customer_id", "left")
        .join(col_lines, "customer_order_id", "inner")
        .select(
            "customer_order_id", "customer_id", "loyalty_tier", "customer_segment",
            "fulfillment_location_id", "order_channel", "payment_method", "payment_status",
            "sku_id", "qty", "line_total_usd", "promised_ready_ts", "order_status", "line_status",
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.gold.gold_supplier_scorecard",
    comment="Executive Supplier Scorecard Materialized View for BI, Genie & Delta Sharing",
)
def gold_supplier_scorecard():
    return (
        spark.read.table(f"{CATALOG}.gold.gold_order_risk_360")
        .groupBy("supplier_id", "supplier_name", "country", "tier")
        .agg(
            F.count("po_id").alias("total_pos"),
            F.round(F.sum("total_po_value_usd"), 2).alias("total_spend_usd"),
            F.round(
                100.0 * F.avg(F.when((F.col("is_delayed_label") == 0) & (F.coalesce(F.col("damaged_rejected_qty"), F.lit(0)) == 0), 1.0).otherwise(0.0)),
                2,
            ).alias("otif_pct"),
            F.sum(F.coalesce(F.col("damaged_rejected_qty"), F.lit(0))).alias("total_damaged_units"),
            F.sum(F.when(F.col("sla_temp_breach_flag"), 1).otherwise(0)).alias("cold_chain_breaches"),
            F.max("sla_late_penalty_pct").alias("contract_penalty_pct"),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.gold.gold_carrier_lane_performance",
    comment="Carrier & transport mode performance for ML/AI backup carrier selection",
)
def gold_carrier_lane_performance():
    return (
        spark.read.table(f"{CATALOG}.gold.gold_order_risk_360")
        .groupBy("carrier_id", "carrier_name", "transport_mode", "cold_chain_certified")
        .agg(
            F.count("po_id").alias("total_shipments"),
            F.round(100.0 * F.avg(F.when(F.col("is_delayed_label") == 0, 1.0).otherwise(0.0)), 2).alias("on_time_pct"),
            F.round(F.avg("max_port_congestion_idx"), 3).alias("avg_port_congestion"),
            F.sum(F.coalesce(F.col("max_customs_delay_hours"), F.lit(0))).alias("total_customs_hold_hours"),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.gold.gold_daily_retail_sales",
    comment="Daily store sales across POS, Web BOPIS & Mobile Delivery channels",
)
def gold_daily_retail_sales():
    co = spark.read.table(f"{CATALOG}.silver.silver_customer_orders").filter("order_status != 'CANCELLED'")
    col_lines = spark.read.table(f"{CATALOG}.bronze.bronze_erp_customer_order_lines")
    skus = spark.read.table(f"{CATALOG}.bronze.bronze_erp_products_skus").select("sku_id", "category")
    locs = spark.read.table(f"{CATALOG}.bronze.bronze_erp_locations").select("location_id", "region", "city")

    return (
        co.join(col_lines, "customer_order_id", "inner")
        .join(skus, "sku_id", "left")
        .join(locs, co["fulfillment_location_id"] == locs["location_id"], "left")
        .groupBy(
            F.to_date("order_ts").alias("sale_date"),
            F.col("fulfillment_location_id").alias("location_id"),
            "region",
            "city",
            "order_channel",
            "category",
        )
        .agg(
            F.sum("qty").alias("total_units_sold"),
            F.round(F.sum("line_total_usd"), 2).alias("gross_revenue_usd"),
            F.round(100.0 * F.avg(F.when(F.col("promo_flag"), 1.0).otherwise(0.0)), 2).alias("promo_share_pct"),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.gold.gold_knowledge_chunks",
    comment="AI-ready PDF chunks for Mosaic AI Vector Search Delta Sync Index (Week 5)",
)
def gold_knowledge_chunks():
    return (
        spark.read.table(f"{CATALOG}.silver.silver_document_intelligence")
        .select(
            F.col("doc_id").alias("chunk_id"),
            F.col("doc_id"),
            F.col("doc_type"),
            F.col("supplier_id"),
            F.col("shipment_id"),
            F.col("full_text").alias("chunk_text"),
            F.col("doc_modified_at"),
        )
    )
