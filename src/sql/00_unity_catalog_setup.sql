-- =============================================================================
-- 00_unity_catalog_setup.sql
-- Sets up the 3-level namespace, Volumes for 3-source landing, and PII masking.
-- Compatible with Databricks Free Edition & Azure Databricks Unity Catalog.
-- =============================================================================

CREATE CATALOG IF NOT EXISTS sc_control_tower
COMMENT 'Supply Chain & Retail Operations Control Tower Data + AI Product';

USE CATALOG sc_control_tower;

-- Medallion + ML schemas
CREATE SCHEMA IF NOT EXISTS raw_landing COMMENT 'Raw landing volumes for 3-source ingestion';
CREATE SCHEMA IF NOT EXISTS bronze      COMMENT 'Raw append-only streaming tables & parsed docs';
CREATE SCHEMA IF NOT EXISTS silver      COMMENT 'Cleansed, deduplicated, SCD2 & quarantined tables';
CREATE SCHEMA IF NOT EXISTS gold        COMMENT 'Business-ready Data Products, KPIs & RAG chunks';
CREATE SCHEMA IF NOT EXISTS ml_assets   COMMENT 'Feature tables, ML models & inference logs';

-- Unity Catalog Volumes for landing all 3 source paradigms
CREATE VOLUME IF NOT EXISTS raw_landing.erp_extracts
COMMENT 'Structured ERP & Retail CSV extracts (14 enterprise tables)';

CREATE VOLUME IF NOT EXISTS raw_landing.telemetry_stream
COMMENT 'Semi-structured JSON streaming events from shipment GPS, cold-chain sensors & ports';

CREATE VOLUME IF NOT EXISTS raw_landing.pos_events_stream
COMMENT 'Semi-structured JSON streaming events from retail POS, RFID shelf sensors & BOPIS';

CREATE VOLUME IF NOT EXISTS raw_landing.documents
COMMENT 'Unstructured PDFs: Supplier SLA Contracts, Bills of Lading & Inspection Reports, SOPs';

-- =============================================================================
-- Governance Demo: PII Column Masking Function (Week 3 Showcase)
-- Non-admin users see masked emails while pipelines run normally.
-- =============================================================================
CREATE OR REPLACE FUNCTION silver.mask_contact_email(email STRING)
RETURN CASE
  WHEN email IS NULL THEN NULL
  WHEN is_account_group_member('supply_chain_admins') THEN email
  ELSE CONCAT('***@', SPLIT_PART(email, '@', 2))
END;
