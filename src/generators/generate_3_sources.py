"""Enterprise 3-Source Data Generator: Supply Chain & Retail Control Tower.

Generates realistic, referentially consistent enterprise data with zero external
dependencies across all three source paradigms:

1. Structured ERP & Retail Systems (14 Parquet tables in per-table folders):
   - Pillar A (Master & Sourcing):
     erp_suppliers, erp_locations, erp_products_skus, erp_carriers, erp_supplier_skus
   - Pillar B (Inbound Procurement, Shipments & Dock GRN):
     erp_purchase_orders, erp_purchase_order_lines, erp_shipments, erp_goods_receipts
   - Pillar C (Inventory & DC-to-Store Transfers):
     erp_store_inventory_snapshots, erp_transfer_orders
   - Pillar D (Outbound Customers, Orders, Lines & Payments):
     erp_customers, erp_customer_orders, erp_customer_order_lines

2. Semi-Structured Streaming JSON (2 live topics across micro-batch files):
   - telemetry_stream: IoT GPS, cold-chain sensors & port/weather risk signals
     (includes ~3% duplicate event_ids + ~4% defective rows for dedup & quarantine)
   - pos_events_stream: Store POS scans, RFID shelf alerts & BOPIS pickup pings

3. Unstructured PDFs (50+ genuine PDF 1.4 documents):
   - 25 Supplier SLA Contracts (cold-chain limits, grace windows, penalty %, Clause 4.3)
   - 20-35 Bills of Lading & Inspection Reports tied to real shipments & POs
   - 5 Operations & Retail Standard Operating Procedures (SOPs)

Scale presets (--scale):
  - small  : ~12k total rows  (fast smoke test)
  - medium : ~80k total rows  (default — ideal enterprise feel for Free Edition)
  - prod   : ~350k total rows (full-volume Azure Trial showcase)
"""

from __future__ import annotations

import argparse
import json
import random
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

import pandas as pd


SCALE_CONFIG = {
    "small": {"pos_orders": 500, "inv_days": 5, "transfers": 120, "customers": 400, "cust_orders": 1200, "telemetry": 3000, "pos_events": 1500, "bols": 15},
    "medium": {"pos_orders": 3500, "inv_days": 14, "transfers": 600, "customers": 2000, "cust_orders": 12000, "telemetry": 22000, "pos_events": 10000, "bols": 60},
    "prod": {"pos_orders": 16000, "inv_days": 30, "transfers": 2500, "customers": 8000, "cust_orders": 55000, "telemetry": 95000, "pos_events": 45000, "bols": 150},
}

ORIGIN_HUBS = [
    ("Copenhagen", "Denmark"), ("Singapore", "Singapore"), ("Hamburg", "Germany"),
    ("Rotterdam", "Netherlands"), ("Barcelona", "Spain"), ("Mumbai", "India"),
    ("Monterrey", "Mexico"), ("Toronto", "Canada"), ("Ho Chi Minh", "Vietnam"), ("Chicago", "USA"),
]

SUPPLIER_PREFIXES = [
    "Nordic", "Pacific", "Apex", "Iberia", "Meridian", "Atlantic", "Summit", "Vertex",
    "Continental", "Polar", "Harbor", "Evergreen", "Horizon", "Beacon", "Vanguard",
    "Cascade", "Sterling", "Prime", "Atlas", "Titan", "Pioneer", "Crest", "Delta", "Nova", "Global",
]
SUPPLIER_SUFFIXES = ["Cold Logistics", "Fresh Freight", "Supply Corp", "Distribution", "Foods & Goods", "Cargo Partners"]

CITIES_BY_REGION = [
    ("Northeast", "New York", 40.7128, -74.0060),
    ("Northeast", "Boston", 42.3601, -71.0589),
    ("Northeast", "Newark", 40.7357, -74.1724),
    ("Midwest", "Chicago", 41.8781, -87.6298),
    ("Midwest", "Columbus", 39.9612, -82.9988),
    ("Midwest", "Minneapolis", 44.9778, -93.2650),
    ("South", "Austin", 30.2672, -97.7431),
    ("South", "Dallas", 32.7767, -96.7970),
    ("South", "Atlanta", 33.7490, -84.3880),
    ("South", "Miami", 25.7617, -80.1918),
    ("West", "Seattle", 47.6062, -122.3321),
    ("West", "Los Angeles", 34.0522, -118.2437),
    ("West", "San Francisco", 37.7749, -122.4194),
    ("West", "Denver", 39.7392, -104.9903),
    ("West", "Phoenix", 33.4484, -112.0740),
]

CATEGORIES = [
    ("Cold-Chain Dairy", True, 0.0, 4.0, 14, 18.0, 45.0),
    ("Organic Produce", True, 1.0, 6.0, 10, 22.0, 65.0),
    ("Frozen Seafood & Meat", True, -22.0, -14.0, 90, 45.0, 140.0),
    ("Chilled Beverages", True, 1.0, 7.0, 45, 14.0, 38.0),
    ("Artisan Bakery", False, 10.0, 25.0, 7, 12.0, 32.0),
    ("Retail Electronics & POS", False, 5.0, 35.0, 365, 95.0, 420.0),
    ("Seasonal Apparel", False, 5.0, 35.0, 180, 28.0, 110.0),
    ("Home & Kitchen", False, 5.0, 35.0, 365, 24.0, 90.0),
]

CARRIERS = [
    ("CAR-MAERSK", "Maersk Cold Chain", "OCEAN", True, 0.84, 1.45),
    ("CAR-MSC", "MSC Reefer Express", "OCEAN", True, 0.81, 1.38),
    ("CAR-DHL-AIR", "DHL Global Air", "AIR", True, 0.94, 4.90),
    ("CAR-FEDEX-PRI", "FedEx Priority Cold", "AIR", True, 0.95, 5.20),
    ("CAR-XPO-REEFER", "XPO Refrigerated Line", "TRUCK", True, 0.89, 2.15),
    ("CAR-JBHUNT", "J.B. Hunt Intermodal", "TRUCK", True, 0.87, 1.95),
    ("CAR-SCHNEIDER", "Schneider Dedicated", "TRUCK", False, 0.90, 1.75),
    ("CAR-UPS-GND", "UPS Freight Ground", "PARCEL", False, 0.92, 2.40),
    ("CAR-KUEHNE", "Kuehne+Nagel Sea", "OCEAN", True, 0.83, 1.50),
    ("CAR-RYDER", "Ryder Cold Logistics", "TRUCK", True, 0.91, 2.10),
    ("CAR-ESTES", "Estes Express LTL", "TRUCK", False, 0.85, 1.65),
    ("CAR-FLEXPORT", "Flexport Hybrid", "MULTIMODAL", True, 0.88, 2.60),
]

FIRST_NAMES = ["Priya", "Liam", "Sofia", "Noah", "Maya", "Ethan", "Elena", "Lucas", "Aarav", "Chloe", "Mateo", "Hannah"]
LAST_NAMES = ["Nair", "Patel", "Chen", "Garcia", "Miller", "Johnson", "Kim", "Singh", "Lopez", "Davis", "Wilson", "Brown"]


def _pdf_escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def write_simple_pdf(output_path: Path, title: str, lines: Iterable[str]) -> None:
    """Write a valid single-page PDF 1.4 document with standard Helvetica font."""
    content_ops = ["BT", "/F1 13 Tf", "48 760 Td", f"({_pdf_escape(title)}) Tj", "/F1 9.5 Tf", "0 -24 Td"]
    for line in lines:
        content_ops.append(f"({_pdf_escape(line)}) Tj")
        content_ops.append("0 -14 Td")
    content_ops.append("ET")
    stream_bytes = "\n".join(content_ops).encode("latin-1", errors="replace")

    objects: list[bytes] = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        (
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>\nendobj\n"
        ),
        (
            f"4 0 obj\n<< /Length {len(stream_bytes)} >>\nstream\n".encode("ascii")
            + stream_bytes
            + b"\nendstream\nendobj\n"
        ),
        b"5 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n",
    ]

    pdf_parts = [b"%PDF-1.4\n"]
    offsets = [0]
    for obj in objects:
        offsets.append(sum(len(p) for p in pdf_parts))
        pdf_parts.append(obj)

    xref_offset = sum(len(p) for p in pdf_parts)
    xref_lines = [f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii")]
    for off in offsets[1:]:
        xref_lines.append(f"{off:010d} 00000 n \n".encode("ascii"))

    trailer = (
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n"
    ).encode("ascii")

    output_path.write_bytes(b"".join(pdf_parts + xref_lines + [trailer]))


def write_parquet_table(
    erp_dir: Path,
    table_name: str,
    fieldnames: list[str],
    rows: Iterable[dict],
    batch_stamp: str,
    staging_erp_dir: Path | None = None,
) -> None:
    """Write rows into a per-table folder as a dated Parquet file (and optional staging mirror)."""
    records = [{k: row[k] for k in fieldnames} for row in rows]
    df = pd.DataFrame(records, columns=fieldnames)
    for root in ([erp_dir, staging_erp_dir] if staging_erp_dir else [erp_dir]):
        table_dir = root / table_name
        table_dir.mkdir(parents=True, exist_ok=True)
        df.to_parquet(table_dir / f"{table_name}_{batch_stamp}.parquet", index=False, engine="pyarrow")


def _next_id_offset(erp_dir: Path, table_name: str, col_name: str, default_base: int) -> int:
    """Find the highest numeric ID suffix in existing Parquet files so incremental batches never collide."""
    table_dir = erp_dir / table_name
    files = sorted(table_dir.glob("*.parquet")) if table_dir.exists() else []
    if not files:
        return default_base
    series = pd.concat([pd.read_parquet(p, columns=[col_name]) for p in files], ignore_index=True)[col_name].dropna()
    if series.empty:
        return default_base
    return int(series.astype(str).str.split("-").str[-1].astype(int).max())


def _load_existing_rows(erp_dir: Path, table_name: str, key_col: str, fallback: list[dict]) -> list[dict]:
    """Load persisted master rows from existing Parquet files so newly added records remain active."""
    table_dir = erp_dir / table_name
    files = sorted(table_dir.glob("*.parquet")) if table_dir.exists() else []
    if not files:
        return list(fallback)
    df = pd.concat([pd.read_parquet(p) for p in files], ignore_index=True)
    return df.drop_duplicates(subset=[key_col], keep="last").to_dict(orient="records")


def build_reference_masters(now: datetime, rng: random.Random) -> tuple[list[dict], list[dict], list[dict], list[dict], list[dict]]:
    suppliers: list[dict] = []
    for idx in range(25):
        sid = f"SUP-{101 + idx}"
        name = f"{SUPPLIER_PREFIXES[idx]} {rng.choice(SUPPLIER_SUFFIXES)}"
        origin_city, country = ORIGIN_HUBS[idx % len(ORIGIN_HUBS)]
        tier = "Tier-1" if idx < 10 else ("Tier-2" if idx < 20 else "Tier-3")
        lead_days = rng.randint(2, 5) if tier == "Tier-1" else rng.randint(4, 11)
        reliability = round(rng.uniform(0.88, 0.98) if tier == "Tier-1" else rng.uniform(0.72, 0.91), 3)
        domain = name.lower().replace(" ", "").replace("&", "")[:16]
        suppliers.append({
            "supplier_id": sid,
            "supplier_name": name,
            "origin_city": origin_city,
            "country": country,
            "tier": tier,
            "lead_time_days": lead_days,
            "payment_terms": rng.choice(["NET30", "NET45", "NET60"]),
            "reliability_baseline": reliability,
            "primary_contact_email": f"ops@{domain}.example.com",
            "updated_at": now.isoformat(),
            "_sla_max_temp_c": round(rng.choice([3.5, 4.0, 5.0, 6.0]), 1),
            "_sla_penalty_pct": round(rng.choice([1.5, 2.0, 2.5, 3.5, 5.0]), 1),
            "_sla_grace_hours": rng.choice([6, 8, 12, 18, 24, 36]),
        })

    locations: list[dict] = []
    for idx in range(30):
        region, city, lat, lon = CITIES_BY_REGION[idx % len(CITIES_BY_REGION)]
        if idx < 20:
            loc_type, cap = "RETAIL_STORE", rng.randint(2500, 7500)
        elif idx < 26:
            loc_type, cap = "REGIONAL_DC", rng.randint(25000, 60000)
        else:
            loc_type, cap = "COLD_HUB", rng.randint(15000, 40000)
        locations.append({
            "location_id": f"LOC-{101 + idx}",
            "location_name": f"{city} {loc_type.replace('_', ' ').title()} #{(idx // 15) + 1}",
            "location_type": loc_type,
            "region": region,
            "city": city,
            "lat": round(lat + rng.uniform(-0.08, 0.08), 4),
            "lon": round(lon + rng.uniform(-0.08, 0.08), 4),
            "capacity_units": cap,
        })

    skus: list[dict] = []
    for idx in range(100):
        cat, cold, tmin, tmax, shelf, pmin, pmax = CATEGORIES[idx % len(CATEGORIES)]
        price = round(rng.uniform(pmin, pmax), 2)
        cost = round(price * rng.uniform(0.52, 0.72), 2)
        skus.append({
            "sku_id": f"SKU-{9001 + idx}",
            "sku_name": f"{cat} Item #{idx + 1:03d}",
            "category": cat,
            "requires_cold_chain": cold,
            "target_temp_min_c": tmin,
            "target_temp_max_c": tmax,
            "shelf_life_days": shelf,
            "unit_cost_usd": cost,
            "unit_price_usd": price,
            "weight_kg": round(rng.uniform(1.2, 28.0), 2),
        })

    carriers = [
        {
            "carrier_id": cid, "carrier_name": cname, "transport_mode": mode,
            "cold_chain_certified": cert, "base_on_time_rate": otr, "cost_per_kg_usd": cpkg,
        }
        for cid, cname, mode, cert, otr, cpkg in CARRIERS
    ]

    # Approved Vendor List (Primary + 1-2 Backup Suppliers per SKU)
    supplier_skus: list[dict] = []
    src_seq = 1
    for sku in skus:
        chosen_sups = rng.sample(suppliers, 3)
        for rank, sup in enumerate(chosen_sups, start=1):
            cost_mult = 1.0 if rank == 1 else rng.uniform(1.03, 1.12)
            supplier_skus.append({
                "sourcing_id": f"SRC-{src_seq:04d}",
                "supplier_id": sup["supplier_id"],
                "sku_id": sku["sku_id"],
                "contract_unit_cost_usd": round(sku["unit_cost_usd"] * cost_mult, 2),
                "min_order_qty": rng.choice([25, 50, 100]),
                "lead_time_days": sup["lead_time_days"] + (0 if rank == 1 else 1),
                "is_primary_supplier": rank == 1,
                "backup_priority_rank": rank,
            })
            src_seq += 1

    return suppliers, locations, skus, carriers, supplier_skus


def generate_erp_tables(
    erp_dir: Path,
    suppliers: list[dict],
    locations: list[dict],
    skus: list[dict],
    carriers: list[dict],
    supplier_skus: list[dict],
    cfg: dict,
    now: datetime,
    rng: random.Random,
) -> dict[str, dict]:
    erp_dir.mkdir(parents=True, exist_ok=True)

    batch_stamp = now.strftime("%Y%m%d_%H%M%S")

    # Pillar A: Master & Sourcing (5 tables)
    write_parquet_table(
        erp_dir, "erp_suppliers",
        ["supplier_id", "supplier_name", "origin_city", "country", "tier", "lead_time_days",
         "payment_terms", "reliability_baseline", "primary_contact_email", "updated_at"],
        suppliers, batch_stamp,
    )
    write_parquet_table(
        erp_dir, "erp_locations",
        ["location_id", "location_name", "location_type", "region", "city", "lat", "lon", "capacity_units"],
        locations, batch_stamp,
    )
    write_parquet_table(
        erp_dir, "erp_products_skus",
        ["sku_id", "sku_name", "category", "requires_cold_chain", "target_temp_min_c",
         "target_temp_max_c", "shelf_life_days", "unit_cost_usd", "unit_price_usd", "weight_kg"],
        skus, batch_stamp,
    )
    write_parquet_table(
        erp_dir, "erp_carriers",
        ["carrier_id", "carrier_name", "transport_mode", "cold_chain_certified", "base_on_time_rate", "cost_per_kg_usd"],
        carriers, batch_stamp,
    )
    write_parquet_table(
        erp_dir, "erp_supplier_skus",
        ["sourcing_id", "supplier_id", "sku_id", "contract_unit_cost_usd", "min_order_qty",
         "lead_time_days", "is_primary_supplier", "backup_priority_rank"],
        supplier_skus, batch_stamp,
    )

    sup_map = {s["supplier_id"]: s for s in suppliers}
    sku_map = {k["sku_id"]: k for k in skus}
    sup_to_skus: dict[str, list[dict]] = {}
    for ss in supplier_skus:
        sup_to_skus.setdefault(ss["supplier_id"], []).append(ss)

    dcs_and_stores = [l for l in locations if l["location_type"] in ("REGIONAL_DC", "RETAIL_STORE")]
    dc_locs = [l for l in locations if l["location_type"] == "REGIONAL_DC"]
    cold_hub_locs = [l for l in locations if l["location_type"] == "COLD_HUB"]
    store_locs = [l for l in locations if l["location_type"] == "RETAIL_STORE"]

    # Pillar B: Inbound POs, PO Lines, Physical Shipments & Dock GRNs (4 tables)
    po_headers: list[dict] = []
    po_lines: list[dict] = []
    shipments: list[dict] = []
    grns: list[dict] = []
    shipment_risk_profile: dict[str, dict] = {}
    line_seq = 1
    grn_seq = 1

    for i in range(1, cfg["pos_orders"] + 1):
        po_id = f"PO-{100000 + i}"
        shipment_id = f"SHP-{100000 + i}"
        sup = rng.choice(suppliers)
        car = rng.choice(carriers)

        avail_sourcing = sup_to_skus.get(sup["supplier_id"], supplier_skus)
        chosen_src = rng.sample(avail_sourcing, min(len(avail_sourcing), rng.randint(2, 4)))

        total_ordered_qty = 0
        has_cold_sku = False
        for src in chosen_src:
            sku = sku_map[src["sku_id"]]
            has_cold_sku = has_cold_sku or sku["requires_cold_chain"]
            qty = max(src["min_order_qty"], rng.randint(40, 380))
            total_ordered_qty += qty
            po_lines.append({
                "po_line_id": f"POL-{line_seq:07d}",
                "po_id": po_id,
                "sku_id": sku["sku_id"],
                "ordered_qty": qty,
                "unit_cost_usd": src["contract_unit_cost_usd"],
                "line_total_usd": round(qty * src["contract_unit_cost_usd"], 2),
            })
            line_seq += 1

        # Route cold-chain POs through COLD_HUB (~40%), REGIONAL_DC (~30%), or DSD RETAIL_STORE (~30%)
        if has_cold_sku and cold_hub_locs:
            dest_pool = rng.choices(
                [cold_hub_locs, dc_locs, store_locs],
                weights=[0.40, 0.30, 0.30],
            )[0]
            dest_loc = rng.choice(dest_pool)
        else:
            dest_loc = rng.choice(dcs_and_stores)

        is_active = i > int(cfg["pos_orders"] * 0.80)
        min_closed_hours = 24 * (sup["lead_time_days"] + 4)
        age_hours = rng.randint(4, 72) if is_active else rng.randint(min_closed_hours, 24 * 75)
        created_ts = now - timedelta(hours=age_hours)
        promised_ts = created_ts + timedelta(days=sup["lead_time_days"])
        shipped_ts = created_ts + timedelta(hours=rng.randint(4, 16))
        priority = rng.choices(["STANDARD", "HIGH", "CRITICAL"], weights=[0.58, 0.29, 0.13])[0]

        congestion_base = rng.uniform(0.55, 0.96) if car["transport_mode"] == "OCEAN" else rng.uniform(0.15, 0.85)
        weather_sev = rng.choices(["LOW", "MODERATE", "HIGH", "SEVERE"], weights=[0.45, 0.30, 0.17, 0.08])[0]
        delay_propensity = (
            (1.0 - sup["reliability_baseline"]) * 1.4
            + (1.0 - car["base_on_time_rate"]) * 1.2
            + (0.28 if congestion_base > 0.75 else 0.0)
            + (0.25 if weather_sev in ("HIGH", "SEVERE") else 0.0)
        )
        will_delay = rng.random() < min(0.92, delay_propensity)

        if is_active:
            po_status = "AT_RISK" if (will_delay and rng.random() < 0.55) else rng.choice(["APPROVED", "IN_TRANSIT", "IN_TRANSIT"])
            ship_status = rng.choice(["CUSTOMS_HOLD", "TEMP_ALERT"]) if will_delay else "IN_TRANSIT"
            eta_ts = promised_ts + timedelta(hours=rng.randint(12, 48) if will_delay else rng.randint(-6, 4))
            actual_arr_dt = None
            actual_arr_ts = None
        else:
            delay_hours = rng.randint(sup["_sla_grace_hours"] + 2, 72) if will_delay else rng.randint(-12, 4)
            actual_arr_dt = min(now - timedelta(hours=rng.randint(6, 18)), promised_ts + timedelta(hours=delay_hours))
            eta_ts = promised_ts
            actual_arr_ts = actual_arr_dt.isoformat()
            po_status = "DELAYED_RECEIVED" if will_delay else "RECEIVED"
            ship_status = "RECEIVED"

            # Create Dock Goods Receipt Note (GRN) for completed shipments
            damaged = rng.randint(2, max(4, total_ordered_qty // 18)) if (will_delay and has_cold_sku and rng.random() < 0.45) else 0
            shortage = rng.randint(1, max(3, total_ordered_qty // 25)) if (will_delay and rng.random() < 0.25) else 0
            accepted = max(0, total_ordered_qty - damaged - shortage)
            qa_status = "QA_HOLD" if (damaged > 0 and rng.random() < 0.35) else ("PARTIAL_REJECT" if (damaged + shortage) > 0 else "ACCEPTED")
            grns.append({
                "grn_id": f"GRN-{900000 + grn_seq}",
                "shipment_id": shipment_id,
                "po_id": po_id,
                "receiving_location_id": dest_loc["location_id"],
                "received_ts": (actual_arr_dt + timedelta(hours=rng.randint(1, 5))).isoformat(),
                "qa_status": qa_status,
                "accepted_qty": accepted,
                "damaged_rejected_qty": damaged,
                "shortage_qty": shortage,
            })
            grn_seq += 1

        po_headers.append({
            "po_id": po_id,
            "supplier_id": sup["supplier_id"],
            "destination_location_id": dest_loc["location_id"],
            "priority_level": priority,
            "created_ts": created_ts.isoformat(),
            "promised_delivery_ts": promised_ts.isoformat(),
            "po_status": po_status,
        })

        shipments.append({
            "shipment_id": shipment_id,
            "po_id": po_id,
            "carrier_id": car["carrier_id"],
            "origin_city": sup["origin_city"],
            "destination_location_id": dest_loc["location_id"],
            "shipped_ts": shipped_ts.isoformat(),
            "eta_ts": eta_ts.isoformat(),
            "actual_arrival_ts": actual_arr_ts,
            "seal_number": f"SEAL-{rng.randint(10000, 99999)}",
            "shipment_status": ship_status,
        })

        shipment_risk_profile[shipment_id] = {
            "shipment_id": shipment_id,
            "po_id": po_id,
            "supplier_id": sup["supplier_id"],
            "carrier_id": car["carrier_id"],
            "lat": dest_loc["lat"],
            "lon": dest_loc["lon"],
            "sla_max_temp": sup["_sla_max_temp_c"],
            "has_cold_sku": has_cold_sku,
            "will_delay": will_delay,
            "congestion_base": congestion_base,
            "weather_sev": weather_sev,
            "shipped_ts": shipped_ts,
            "actual_arrival_dt": actual_arr_dt,
            "is_active": is_active,
            "shipment_status": ship_status,
        }

    write_parquet_table(
        erp_dir, "erp_purchase_orders",
        ["po_id", "supplier_id", "destination_location_id", "priority_level", "created_ts", "promised_delivery_ts", "po_status"],
        po_headers, batch_stamp,
    )
    write_parquet_table(
        erp_dir, "erp_purchase_order_lines",
        ["po_line_id", "po_id", "sku_id", "ordered_qty", "unit_cost_usd", "line_total_usd"],
        po_lines, batch_stamp,
    )
    write_parquet_table(
        erp_dir, "erp_shipments",
        ["shipment_id", "po_id", "carrier_id", "origin_city", "destination_location_id",
         "shipped_ts", "eta_ts", "actual_arrival_ts", "seal_number", "shipment_status"],
        shipments, batch_stamp,
    )
    write_parquet_table(
        erp_dir, "erp_goods_receipts",
        ["grn_id", "shipment_id", "po_id", "receiving_location_id", "received_ts",
         "qa_status", "accepted_qty", "damaged_rejected_qty", "shortage_qty"],
        grns, batch_stamp,
    )

    # Pillar C: Store Inventory Snapshots (consistent SKUs across all days for lag features)
    inv_rows: list[dict] = []
    store_sku_map = {loc["location_id"]: rng.sample(skus, 40) for loc in store_locs}
    for loc in store_locs:
        for sku in store_sku_map[loc["location_id"]]:
            base_demand = rng.randint(10, 50)
            safety = base_demand * 2
            reorder = base_demand * 4
            on_hand = rng.randint(safety, reorder * 2)
            # Walk forward from oldest day -> today so stock & replenishments are continuous
            for day_offset in range(cfg["inv_days"] - 1, -1, -1):
                snap_dt = now - timedelta(days=day_offset)
                snap_date = snap_dt.date().isoformat()
                is_weekend = snap_dt.weekday() >= 4
                day_demand = int(base_demand * (1.35 if is_weekend else rng.uniform(0.8, 1.15)))
                on_hand = max(0, on_hand - day_demand)
                in_transit = rng.randint(reorder, reorder * 2) if on_hand <= reorder else 0
                if on_hand <= safety and rng.random() < 0.65:
                    on_hand += rng.randint(reorder, reorder * 2)
                allocated = rng.randint(0, min(on_hand, 25))
                atp = max(0, on_hand - allocated)
                inv_rows.append({
                    "snapshot_date": snap_date,
                    "location_id": loc["location_id"],
                    "sku_id": sku["sku_id"],
                    "on_hand_qty": on_hand,
                    "allocated_qty": allocated,
                    "available_to_promise_qty": atp,
                    "in_transit_qty": in_transit,
                    "reorder_point": reorder,
                    "safety_stock": safety,
                    "daily_demand_avg": base_demand,
                    "stockout_flag": atp <= safety,
                })
    write_parquet_table(
        erp_dir, "erp_store_inventory_snapshots",
        ["snapshot_date", "location_id", "sku_id", "on_hand_qty", "allocated_qty",
         "available_to_promise_qty", "in_transit_qty", "reorder_point", "safety_stock",
         "daily_demand_avg", "stockout_flag"],
        inv_rows, batch_stamp,
    )

    transfers: list[dict] = []
    cold_carriers = [c for c in carriers if c["transport_mode"] in ("TRUCK", "PARCEL") and c["cold_chain_certified"]]
    ground_carriers = [c for c in carriers if c["transport_mode"] in ("TRUCK", "PARCEL")]
    for t_idx in range(1, cfg["transfers"] + 1):
        sku = rng.choice(skus)
        store = rng.choice(store_locs)
        if sku["requires_cold_chain"] and cold_hub_locs:
            source_hub = rng.choice(cold_hub_locs if rng.random() < 0.55 else dc_locs)
            car = rng.choice(cold_carriers or ground_carriers)
        else:
            source_hub = rng.choice(dc_locs)
            car = rng.choice(ground_carriers)
        reason = rng.choices(["STANDARD_REPLENISHMENT", "EMERGENCY_STOCKOUT"], weights=[0.78, 0.22])[0]
        transfers.append({
            "transfer_id": f"TRF-{40000 + t_idx}",
            "source_dc_id": source_hub["location_id"],
            "destination_store_id": store["location_id"],
            "sku_id": sku["sku_id"],
            "carrier_id": car["carrier_id"],
            "transfer_qty": rng.randint(40, 240),
            "transfer_reason": reason,
            "created_ts": (now - timedelta(hours=rng.randint(1, 240))).isoformat(),
            "transfer_status": rng.choice(["REQUESTED", "IN_TRANSIT", "DELIVERED"]),
        })
    write_parquet_table(
        erp_dir, "erp_transfer_orders",
        ["transfer_id", "source_dc_id", "destination_store_id", "sku_id", "carrier_id",
         "transfer_qty", "transfer_reason", "created_ts", "transfer_status"],
        transfers, batch_stamp,
    )

    # Pillar D: Outbound Customers, Customer Orders, Order Lines & Payments (3 tables)
    customers: list[dict] = []
    for c_idx in range(1, cfg["customers"] + 1):
        fn, ln = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        home = rng.choice(store_locs)
        customers.append({
            "customer_id": f"CUST-{10000 + c_idx}",
            "customer_name": f"{fn} {ln}",
            "email": f"{fn.lower()}.{ln.lower()}.{c_idx}@shopper.example.com",
            "loyalty_tier": rng.choices(["BRONZE", "SILVER", "GOLD", "VIP"], weights=[0.40, 0.30, 0.20, 0.10])[0],
            "customer_segment": rng.choice(["REGULAR", "FAMILY_FRESH", "BULK_BUYER", "ONLINE_FIRST"]),
            "home_store_id": home["location_id"],
            "city": home["city"],
            "region": home["region"],
            "signup_date": (now - timedelta(days=rng.randint(30, 900))).date().isoformat(),
        })
    write_parquet_table(
        erp_dir, "erp_customers",
        ["customer_id", "customer_name", "email", "loyalty_tier", "customer_segment",
         "home_store_id", "city", "region", "signup_date"],
        customers, batch_stamp,
    )

    cust_orders: list[dict] = []
    cust_order_lines: list[dict] = []
    col_seq = 1
    for co_idx in range(1, cfg["cust_orders"] + 1):
        co_id = f"CORD-{500000 + co_idx}"
        cust = rng.choice(customers) if rng.random() < 0.78 else None
        store = next((l for l in store_locs if cust and l["location_id"] == cust["home_store_id"]), rng.choice(store_locs))
        channel = rng.choices(["IN_STORE_POS", "WEB_BOPIS", "MOBILE_DELIVERY"], weights=[0.58, 0.26, 0.16])[0]
        # Weight order timestamps slightly higher on Fri-Sun to create realistic weekly seasonality
        days_back = rng.randint(0, 29)
        candidate_ts = now - timedelta(days=days_back, hours=rng.randint(0, 23), minutes=rng.randint(0, 59))
        if candidate_ts.weekday() < 4 and rng.random() < 0.35:
            days_shift = rng.randint(0, 2)
            candidate_ts = now - timedelta(days=(days_back // 7) * 7 + days_shift, hours=rng.randint(0, 23), minutes=rng.randint(0, 59))
        order_ts = min(now - timedelta(minutes=5), candidate_ts)
        is_weekend = order_ts.weekday() >= 4
        promised_ts = order_ts if channel == "IN_STORE_POS" else order_ts + timedelta(hours=rng.randint(2, 24))
        payment_method = rng.choices(["CARD", "DIGITAL_WALLET", "CASH", "BNPL"], weights=[0.52, 0.28, 0.12, 0.08])[0]

        if channel == "IN_STORE_POS":
            order_status = "FULFILLED"
            pay_status = "PAID"
        else:
            is_recent = order_ts > (now - timedelta(hours=24))
            order_status = rng.choices(["ALLOCATED", "PENDING_STOCK", "AT_RISK_CANCEL", "FULFILLED"], weights=[0.25, 0.25, 0.25, 0.25])[0] if is_recent else rng.choices(["FULFILLED", "CANCELLED"], weights=[0.92, 0.08])[0]
            pay_status = "REFUNDED" if order_status == "CANCELLED" else ("PENDING" if order_status == "PENDING_STOCK" else "PAID")

        basket_skus = rng.sample(skus, rng.randint(1, 4))
        order_total = 0.0
        for sku in basket_skus:
            promo = rng.random() < (0.34 if is_weekend else 0.18)
            disc = rng.choice([0.10, 0.15, 0.20, 0.25]) if promo else 0.0
            # Realistic demand surge: promotions + deep discounts + weekends + bulk buyers increase basket qty
            base_qty = rng.randint(1, 4) + (1 if is_weekend else 0)
            if promo:
                base_qty += rng.randint(2, 6) + (2 if disc >= 0.20 else 0)
            if cust and cust["customer_segment"] == "BULK_BUYER":
                base_qty += rng.randint(2, 4)
            qty = base_qty
            line_tot = round(qty * sku["unit_price_usd"] * (1.0 - disc), 2)
            order_total += line_tot
            line_status = "BACKORDERED" if order_status in ("PENDING_STOCK", "AT_RISK_CANCEL") else ("CANCELLED" if order_status == "CANCELLED" else "FULFILLED")
            cust_order_lines.append({
                "order_line_id": f"COL-{col_seq:07d}",
                "customer_order_id": co_id,
                "sku_id": sku["sku_id"],
                "qty": qty,
                "unit_price_usd": sku["unit_price_usd"],
                "promo_flag": promo,
                "discount_pct": disc,
                "line_total_usd": line_tot,
                "line_status": line_status,
            })
            col_seq += 1

        cust_orders.append({
            "customer_order_id": co_id,
            "customer_id": cust["customer_id"] if cust else None,
            "fulfillment_location_id": store["location_id"],
            "order_channel": channel,
            "order_ts": order_ts.isoformat(),
            "payment_method": payment_method,
            "payment_status": pay_status,
            "order_total_usd": round(order_total, 2),
            "promised_ready_ts": promised_ts.isoformat(),
            "order_status": order_status,
        })

    write_parquet_table(
        erp_dir, "erp_customer_orders",
        ["customer_order_id", "customer_id", "fulfillment_location_id", "order_channel", "order_ts",
         "payment_method", "payment_status", "order_total_usd", "promised_ready_ts", "order_status"],
        cust_orders, batch_stamp,
    )
    write_parquet_table(
        erp_dir, "erp_customer_order_lines",
        ["order_line_id", "customer_order_id", "sku_id", "qty", "unit_price_usd",
         "promo_flag", "discount_pct", "line_total_usd", "line_status"],
        cust_order_lines, batch_stamp,
    )

    return shipment_risk_profile


def _build_telemetry_event(
    batch_stamp: str,
    seq_idx: int,
    prof: dict,
    evt_type: str,
    evt_ts: datetime,
    rng: random.Random,
    is_bad: bool = False,
) -> str:
    """Construct a single realistic telemetry JSON event for a given shipment milestone."""
    if is_bad:
        temp_c = rng.choice([999.9, -120.5])
        humidity = -15.0
        out_po_id = None if rng.random() < 0.5 else prof["po_id"]
    else:
        if evt_type == "TEMP_ALERT":
            temp_c = round(prof["sla_max_temp"] + rng.uniform(0.8, 5.5), 2)
        else:
            temp_c = round(prof["sla_max_temp"] - rng.uniform(0.5, 4.0), 2)
        if prof["weather_sev"] in ("HIGH", "SEVERE") or (prof["will_delay"] and rng.random() < 0.5):
            humidity = round(rng.uniform(76.0, 96.0), 1)
        else:
            humidity = round(rng.uniform(38.0, 68.0), 1)
        out_po_id = prof["po_id"]

    if evt_type in ("CUSTOMS_HOLD", "DELIVERED"):
        speed = 0.0
    elif evt_type == "HUB_SCAN":
        speed = round(rng.uniform(15.0, 35.0), 1)
    else:
        speed = round(rng.uniform(45.0, 95.0), 1)

    payload = {
        "event_id": f"EVT-{batch_stamp}-{seq_idx:06d}",
        "event_ts": evt_ts.isoformat(),
        "shipment_id": prof["shipment_id"],
        "po_id": out_po_id,
        "carrier_id": prof["carrier_id"],
        "event_type": evt_type,
        "gps": {
            "lat": round(prof["lat"] + rng.uniform(-0.8, 0.8), 4),
            "lon": round(prof["lon"] + rng.uniform(-0.8, 0.8), 4),
            "speed_kmh": speed,
        },
        "environment": {
            "temp_c": temp_c,
            "humidity_pct": humidity,
            "shock_g": round(rng.uniform(0.1, 4.8 if prof["will_delay"] else 1.8), 2),
            "door_open_flag": rng.random() < (0.15 if prof["will_delay"] else 0.02),
        },
        "risk_signals": {
            "weather_severity": prof["weather_sev"],
            "port_congestion_idx": round(min(0.99, prof["congestion_base"] + rng.uniform(-0.08, 0.12)), 2),
            "customs_delay_hours": rng.randint(4, 36) if evt_type == "CUSTOMS_HOLD" else 0,
        },
    }
    return json.dumps(payload)


def generate_streaming_batches(
    stream_dir: Path,
    pos_stream_dir: Path,
    shipment_risk_profile: dict[str, dict],
    locations: list[dict],
    skus: list[dict],
    telemetry_count: int,
    pos_event_count: int,
    customer_count: int,
    now: datetime,
    rng: random.Random,
    incremental_only: bool = False,
) -> None:
    """Write chronological per-shipment telemetry JSON & store POS/RFID JSON micro-batches."""
    stream_dir.mkdir(parents=True, exist_ok=True)
    pos_stream_dir.mkdir(parents=True, exist_ok=True)

    batch_stamp = now.strftime("%Y%m%d_%H%M%S")
    batch_size = 2000

    # 1. Logistics Telemetry Stream (chronological lifecycle per shipment, partitioned by event date)
    daily_tel_events: dict[str, list[tuple[datetime, str]]] = {}
    seq_idx = 0

    if not incremental_only:
        # Initial load: full chronological lifecycle for EVERY shipment (100% coverage)
        for prof in shipment_risk_profile.values():
            start_ts = prof["shipped_ts"]
            end_ts = prof["actual_arrival_dt"] if prof["actual_arrival_dt"] else now
            if end_ts <= start_ts:
                end_ts = start_ts + timedelta(hours=4)
            end_ts = min(end_ts, now)
            span = max(3600.0, (end_ts - start_ts).total_seconds())

            milestones = [
                ("DEPARTED", start_ts),
                ("IN_TRANSIT", start_ts + timedelta(seconds=span * 0.35)),
                ("HUB_SCAN", start_ts + timedelta(seconds=span * 0.65)),
            ]
            if prof["shipment_status"] == "CUSTOMS_HOLD" or (prof["will_delay"] and rng.random() < 0.35):
                milestones.append(("CUSTOMS_HOLD", start_ts + timedelta(seconds=span * 0.78)))
            if prof["shipment_status"] == "TEMP_ALERT" or (prof["has_cold_sku"] and prof["will_delay"]):
                milestones.append(("TEMP_ALERT", start_ts + timedelta(seconds=span * 0.85)))
            if not prof["is_active"] and prof["actual_arrival_dt"]:
                milestones.append(("DELIVERED", min(prof["actual_arrival_dt"], now)))

            for evt_type, evt_ts in milestones:
                is_bad = (evt_type not in ("TEMP_ALERT", "DEPARTED")) and (rng.random() < 0.03)
                line = _build_telemetry_event(batch_stamp, seq_idx, prof, evt_type, evt_ts, rng, is_bad=is_bad)
                day_key = evt_ts.strftime("%Y-%m-%d")
                daily_tel_events.setdefault(day_key, []).append((evt_ts, line))
                seq_idx += 1
                if rng.random() < 0.025:  # ~2.5% duplicate pings for Silver dedup
                    daily_tel_events[day_key].append((evt_ts, line))

        for day_key in sorted(daily_tel_events):
            day_rows = [row for _, row in sorted(daily_tel_events[day_key], key=lambda x: x[0])]
            (stream_dir / f"telemetry_{day_key}.json").write_text(
                "\n".join(day_rows) + "\n", encoding="utf-8"
            )
    else:
        # Incremental run: emit ONLY latest chronological events for active/newest shipments into today's file
        recent_cutoff = now - timedelta(hours=24)
        target_profiles = [
            p for p in shipment_risk_profile.values()
            if p["is_active"] or p["shipped_ts"] >= recent_cutoff
        ]
        if not target_profiles:
            target_profiles = list(shipment_risk_profile.values())[-200:]

        inc_events: list[tuple[datetime, str]] = []
        for prof in target_profiles:
            is_brand_new = prof["shipped_ts"] >= (now - timedelta(hours=6))
            if is_brand_new:
                milestones = [("DEPARTED", prof["shipped_ts"]), ("IN_TRANSIT", now - timedelta(minutes=rng.randint(15, 90)))]
            else:
                milestones = [(rng.choice(["IN_TRANSIT", "HUB_SCAN"]), now - timedelta(minutes=rng.randint(20, 120)))]

            if prof["shipment_status"] == "CUSTOMS_HOLD":
                milestones.append(("CUSTOMS_HOLD", now - timedelta(minutes=rng.randint(5, 45))))
            elif prof["shipment_status"] == "TEMP_ALERT" or (prof["has_cold_sku"] and prof["will_delay"]):
                milestones.append(("TEMP_ALERT", now - timedelta(minutes=rng.randint(5, 45))))

            if not prof["is_active"] and prof["actual_arrival_dt"]:
                milestones.append(("DELIVERED", min(prof["actual_arrival_dt"], now)))

            for evt_type, evt_ts in milestones:
                is_bad = (evt_type != "TEMP_ALERT") and (rng.random() < 0.03)
                line = _build_telemetry_event(batch_stamp, seq_idx, prof, evt_type, evt_ts, rng, is_bad=is_bad)
                inc_events.append((evt_ts, line))
                seq_idx += 1
                if rng.random() < 0.025:
                    inc_events.append((evt_ts, line))

        if inc_events:
            inc_rows = [row for _, row in sorted(inc_events, key=lambda x: x[0])]
            for file_idx, start_i in enumerate(range(0, len(inc_rows), batch_size), start=1):
                chunk = inc_rows[start_i:start_i + batch_size]
                (stream_dir / f"telemetry_{batch_stamp}_part_{file_idx:03d}.json").write_text(
                    "\n".join(chunk) + "\n", encoding="utf-8"
                )

    # 2. Store POS / RFID / BOPIS Stream (daily JSONs on initial; timestamped file on incremental)
    store_locs = [l for l in locations if l["location_type"] == "RETAIL_STORE"]
    daily_pos_events: dict[str, list[tuple[datetime, str]]] = {}
    for i in range(pos_event_count):
        loc = rng.choice(store_locs)
        sku = rng.choice(skus)
        channel = rng.choices(["POS_SCAN", "RFID_SHELF", "ECOM_BOPIS"], weights=[0.55, 0.25, 0.20])[0]
        est_hours = round(rng.uniform(4.0, 120.0), 1)
        if not incremental_only:
            evt_dt = now - timedelta(days=rng.randint(0, 74), minutes=rng.randint(0, 1439))
            if evt_dt > now:
                evt_dt = now - timedelta(minutes=rng.randint(1, 300))
        else:
            evt_dt = now - timedelta(minutes=rng.randint(0, 720))
        payload = {
            "event_id": f"POS-{batch_stamp}-{i:06d}",
            "event_ts": evt_dt.isoformat(),
            "location_id": loc["location_id"],
            "sku_id": sku["sku_id"],
            "customer_id": f"CUST-{rng.randint(10001, 10000 + customer_count)}" if channel != "RFID_SHELF" else None,
            "channel": channel,
            "delta_qty": -rng.randint(1, 6),
            "shelf_sensor": {
                "aisle": f"A-{rng.randint(1, 18):02d}",
                "low_stock_alert": est_hours < 24.0,
                "est_hours_to_empty": est_hours,
            },
        }
        day_key = evt_dt.strftime("%Y-%m-%d")
        daily_pos_events.setdefault(day_key, []).append((evt_dt, json.dumps(payload)))

    if not incremental_only:
        for day_key in sorted(daily_pos_events):
            day_rows = [row for _, row in sorted(daily_pos_events[day_key], key=lambda x: x[0])]
            (pos_stream_dir / f"pos_events_{day_key}.json").write_text(
                "\n".join(day_rows) + "\n", encoding="utf-8"
            )
    else:
        inc_pos_rows = [
            row for day_key in sorted(daily_pos_events)
            for _, row in sorted(daily_pos_events[day_key], key=lambda x: x[0])
        ]
        for pos_file_idx, start_i in enumerate(range(0, max(1, len(inc_pos_rows)), batch_size), start=1):
            chunk = inc_pos_rows[start_i:start_i + batch_size]
            if chunk:
                (pos_stream_dir / f"pos_events_{batch_stamp}_part_{pos_file_idx:03d}.json").write_text(
                    "\n".join(chunk) + "\n", encoding="utf-8"
                )


def generate_bol_pdfs(
    docs_dir: Path,
    shipment_risk_profile: dict[str, dict],
    bol_count: int,
    start_seq: int,
    now: datetime,
    rng: random.Random,
    staging_docs_dir: Path | None = None,
) -> None:
    """Generate Bill of Lading & Inspection PDFs tied to delayed/problem shipments."""
    docs_dir.mkdir(parents=True, exist_ok=True)
    if staging_docs_dir:
        staging_docs_dir.mkdir(parents=True, exist_ok=True)

    risk_ships = sorted(
        [p for p in shipment_risk_profile.values() if p["will_delay"]],
        key=lambda p: (p["is_active"], p["shipped_ts"]),
        reverse=True,
    )
    if bol_count > 0 and len(risk_ships) > bol_count:
        if staging_docs_dir:
            risk_ships = risk_ships[:bol_count]
        else:
            # Initial load: keep half active/newest for Copilot + sample half evenly across historical days
            recent_n = bol_count // 2
            hist_n = bol_count - recent_n
            recent_pool = risk_ships[:recent_n]
            hist_pool = sorted(risk_ships[recent_n:], key=lambda p: p["shipped_ts"])
            step = max(1, len(hist_pool) // max(1, hist_n))
            sampled_hist = hist_pool[::step][:hist_n]
            risk_ships = sorted(sampled_hist + recent_pool, key=lambda p: p["shipped_ts"])
    for idx, prof in enumerate(risk_ships, start=start_seq):
        ship_id, po_id = prof["shipment_id"], prof["po_id"]
        insp_dt = prof["actual_arrival_dt"] if prof.get("actual_arrival_dt") else min(now, prof["shipped_ts"] + timedelta(days=1))
        if staging_docs_dir:
            insp_dt = now
        insp_dt = min(insp_dt, now)
        day_tag = insp_dt.strftime("%Y-%m-%d")
        date_str = insp_dt.strftime("%Y-%m-%d %H:%M UTC")
        notes = rng.choice([
            "Customs secondary agricultural inspection requested at port terminal; 18h hold estimated.",
            "Container reefer compressor alarm logged during transit; door seal intact; GRN QA sample required.",
            "Severe coastal weather delayed vessel berthing; drayage slot rescheduled for next window.",
            "Outer pallet wrap condensation noted at regional hub cross-dock; temperature check initiated.",
        ])
        lines = [
            f"Bill of Lading No: BOL-{2026000 + idx} | Inspection Date: {date_str}",
            f"Shipment: {ship_id} | Purchase Order: {po_id}",
            f"Supplier ID: {prof['supplier_id']} | Carrier ID: {prof['carrier_id']}",
            f"Port Congestion Index at Dispatch: {prof['congestion_base']:.2f} | Weather: {prof['weather_sev']}",
            "",
            "INSPECTION & CUSTOMS REMARKS:",
            notes,
            "Recommended Review: Cross-check Supplier SLA Clause 4.2/4.3 and impacted VIP customer orders.",
        ]
        fname = f"bol_inspection_{day_tag}_{ship_id}.pdf"
        write_simple_pdf(docs_dir / fname, f"BILL OF LADING & INSPECTION - {ship_id}", lines)
        if staging_docs_dir:
            shutil.copy2(docs_dir / fname, staging_docs_dir / fname)


def generate_unstructured_pdfs(
    docs_dir: Path,
    suppliers: list[dict],
    shipment_risk_profile: dict[str, dict],
    bol_count: int,
    now: datetime,
    rng: random.Random,
) -> None:
    """Generate 25 Supplier SLA PDFs, N BOL/Inspection PDFs, and 5 SOP PDFs."""
    docs_dir.mkdir(parents=True, exist_ok=True)

    for sup in suppliers:
        sid = sup["supplier_id"]
        lines = [
            f"Supplier Legal Name: {sup['supplier_name']} ({sid})",
            f"Origin: {sup['origin_city']}, {sup['country']} | Tier: {sup['tier']} | Terms: {sup['payment_terms']}",
            f"Standard Contracted Lead Time: {sup['lead_time_days']} business days.",
            "",
            "SECTION 1: COLD-CHAIN & QUALITY THRESHOLDS",
            f"Maximum permitted transit temperature: {sup['_sla_max_temp_c']} C across perishable SKUs.",
            "Any sustained excursion above threshold for > 45 minutes triggers immediate QA hold at GRN.",
            "",
            "SECTION 2: DELAY & PENALTY CLAUSES (CLAUSE 4.2)",
            f"Maximum tolerated delivery grace window: {sup['_sla_grace_hours']} hours past promised timestamp.",
            f"Late delivery penalty rate: {sup['_sla_penalty_pct']}% of PO invoice value per 24-hour delay block.",
            "Clause 4.3: Buyer may reroute urgent inventory to Tier-1 Backup Carrier without fee",
            "when predicted delay exceeds grace window and port congestion index > 0.75.",
        ]
        write_simple_pdf(docs_dir / f"supplier_sla_{sid}.pdf", f"MASTER SUPPLY SLA AGREEMENT - {sid}", lines)

    generate_bol_pdfs(docs_dir, shipment_risk_profile, bol_count, start_seq=1, now=now, rng=rng)

    sops = [
        ("sop_cold_chain_escalation.pdf", "SOP-CC-01: COLD-CHAIN BREACH ESCALATION", [
            "1. Trigger: Telemetry temp_c exceeds supplier SLA max_temp_c.",
            "2. Immediate Action: Flag incoming shipment for QA_HOLD in erp_goods_receipts.",
            "3. Rerouting: Trigger EMERGENCY_STOCKOUT transfer from nearest Regional DC.",
            "4. Claim Filing: Attach telemetry JSON log & BOL PDF within 48 hours.",
        ]),
        ("sop_stockout_rerouting.pdf", "SOP-SR-02: HIGH-RISK STOCKOUT & VIP MITIGATION", [
            "1. Trigger: ML Delay Risk >= 0.75 AND Store ATP Days of Cover < 2.5 days.",
            "2. Priority: Rank stores with highest VIP erp_customer_orders at risk first.",
            "3. Action A: Check erp_supplier_skus for backup_priority_rank = 2 Tier-1 vendor.",
            "4. Action B: Upgrade carrier mode to CAR-FEDEX-PRI or CAR-XPO-REEFER.",
        ]),
        ("sop_port_congestion_reroute.pdf", "SOP-PC-03: PORT CONGESTION & CUSTOMS REROUTE", [
            "1. Trigger: port_congestion_idx > 0.75 or CUSTOMS_HOLD exceeds 12 hours.",
            "2. Action: Invoke SLA Clause 4.3 for penalty-free carrier diversion to inland truck/rail.",
            "3. Notification: Alert receiving store manager and adjust BOPIS promised_ready_ts.",
        ]),
        ("sop_damaged_goods_claims.pdf", "SOP-DG-04: DAMAGED GOODS & GRN PENALTY CLAIMS", [
            "1. Trigger: erp_goods_receipts damaged_rejected_qty > 0 or shortage_qty > 0.",
            "2. Documentation: Compile BOL inspection PDF, telemetry temp_c/shock_g trace, and GRN ID.",
            "3. Recovery: Apply supplier SLA late_penalty_pct credit memo against NET30/NET45 invoice.",
        ]),
        ("sop_promo_surge_allocation.pdf", "SOP-PS-05: PROMOTIONAL DEMAND SURGE ALLOCATION", [
            "1. Trigger: Customer order promo_flag velocity exceeds 7-day rolling demand by > 40%.",
            "2. Action: Raise safety_stock multiplier to 1.5x and issue DC-to-Store transfer order.",
            "3. Audit: Monitor RFID low_stock_alert frequency daily during active promo window.",
        ]),
    ]
    for fname, title, body in sops:
        write_simple_pdf(docs_dir / fname, title, body)


def _load_existing_risk_profile(
    erp_dir: Path, locations: list[dict], now: datetime, rng: random.Random
) -> dict[str, dict]:
    """Rebuild shipment risk lookup from existing ERP Parquet files for standalone stream/PDF runs."""
    ship_files = sorted((erp_dir / "erp_shipments").glob("*.parquet"))
    po_files = sorted((erp_dir / "erp_purchase_orders").glob("*.parquet"))
    ship_df = pd.concat([pd.read_parquet(p) for p in ship_files], ignore_index=True)
    po_df = pd.concat([pd.read_parquet(p) for p in po_files], ignore_index=True)
    po_sup = dict(zip(po_df["po_id"], po_df["supplier_id"]))
    loc_coords = {l["location_id"]: (l["lat"], l["lon"]) for l in locations}

    profile: dict[str, dict] = {}
    for row in ship_df.to_dict(orient="records"):
        lat, lon = loc_coords.get(row["destination_location_id"], (40.7128, -74.0060))
        shipped_dt = datetime.fromisoformat(str(row["shipped_ts"]))
        arr_val = row.get("actual_arrival_ts")
        arr_dt = datetime.fromisoformat(str(arr_val)) if (arr_val and str(arr_val) != "nan") else None
        is_active = (row["shipment_status"] != "RECEIVED") or (arr_dt is None)
        is_problem = row["shipment_status"] in ("TEMP_ALERT", "CUSTOMS_HOLD")
        profile[row["shipment_id"]] = {
            "shipment_id": row["shipment_id"],
            "po_id": row["po_id"],
            "supplier_id": po_sup.get(row["po_id"], "SUP-101"),
            "carrier_id": row["carrier_id"],
            "lat": lat,
            "lon": lon,
            "sla_max_temp": 4.0,
            "has_cold_sku": True,
            "will_delay": is_problem or rng.random() < 0.25,
            "congestion_base": rng.uniform(0.35, 0.92),
            "weather_sev": rng.choice(["LOW", "MODERATE", "HIGH", "SEVERE"]),
            "shipped_ts": shipped_dt,
            "actual_arrival_dt": arr_dt,
            "is_active": is_active,
            "shipment_status": row["shipment_status"],
        }
    return profile


def generate_incremental_delta(
    erp_dir: Path,
    docs_dir: Path,
    suppliers: list[dict],
    locations: list[dict],
    skus: list[dict],
    carriers: list[dict],
    supplier_skus: list[dict],
    cfg: dict,
    now: datetime,
    rng: random.Random,
    staging_erp_dir: Path | None = None,
    staging_docs_dir: Path | None = None,
    include_pdfs: bool = True,
    all_bols: bool = False,
) -> dict[str, dict]:
    """Generate a new daily/on-demand incremental batch across ERP Parquet, streams & BOL PDFs."""
    batch_stamp = now.strftime("%Y%m%d_%H%M%S")
    skus = _load_existing_rows(erp_dir, "erp_products_skus", "sku_id", skus)
    supplier_skus = _load_existing_rows(erp_dir, "erp_supplier_skus", "sourcing_id", supplier_skus)

    # 1. Keep suppliers, locations, and carriers steady on incremental runs.
    #    Twice a week (Mon=0, Thu=3), launch new SKUs, supplier-SKU links, and customer sign-ups.
    po_start = _next_id_offset(erp_dir, "erp_purchase_orders", "po_id", 100000) + 1
    line_seq = _next_id_offset(erp_dir, "erp_purchase_order_lines", "po_line_id", 0) + 1
    grn_seq = _next_id_offset(erp_dir, "erp_goods_receipts", "grn_id", 900000) + 1
    trf_start = _next_id_offset(erp_dir, "erp_transfer_orders", "transfer_id", 40000) + 1
    co_start = _next_id_offset(erp_dir, "erp_customer_orders", "customer_order_id", 500000) + 1
    col_seq = _next_id_offset(erp_dir, "erp_customer_order_lines", "order_line_id", 0) + 1
    cust_max = _next_id_offset(erp_dir, "erp_customers", "customer_id", 10000 + cfg["customers"])

    dc_locs = [l for l in locations if l["location_type"] == "REGIONAL_DC"]
    cold_hub_locs = [l for l in locations if l["location_type"] == "COLD_HUB"]
    store_locs = [l for l in locations if l["location_type"] == "RETAIL_STORE"]
    dcs_and_stores = [l for l in locations if l["location_type"] in ("REGIONAL_DC", "RETAIL_STORE")]

    if now.weekday() in (0, 3):
        sku_start = _next_id_offset(erp_dir, "erp_products_skus", "sku_id", 9000) + 1
        src_start = _next_id_offset(erp_dir, "erp_supplier_skus", "sourcing_id", 0) + 1
        new_skus: list[dict] = []
        new_supplier_skus: list[dict] = []
        for s_off in range(3):
            sku_num = sku_start + s_off
            cat, cold, tmin, tmax, shelf, pmin, pmax = rng.choice(CATEGORIES)
            price = round(rng.uniform(pmin, pmax), 2)
            cost = round(price * rng.uniform(0.52, 0.72), 2)
            sku = {
                "sku_id": f"SKU-{sku_num}",
                "sku_name": f"{cat} Item #{sku_num - 9000:03d}",
                "category": cat,
                "requires_cold_chain": cold,
                "target_temp_min_c": tmin,
                "target_temp_max_c": tmax,
                "shelf_life_days": shelf,
                "unit_cost_usd": cost,
                "unit_price_usd": price,
                "weight_kg": round(rng.uniform(1.2, 28.0), 2),
            }
            new_skus.append(sku)
            for rank, sup in enumerate(rng.sample(suppliers, 3), start=1):
                cost_mult = 1.0 if rank == 1 else rng.uniform(1.03, 1.12)
                new_supplier_skus.append({
                    "sourcing_id": f"SRC-{src_start:04d}",
                    "supplier_id": sup["supplier_id"],
                    "sku_id": sku["sku_id"],
                    "contract_unit_cost_usd": round(cost * cost_mult, 2),
                    "min_order_qty": rng.choice([25, 50, 100]),
                    "lead_time_days": sup["lead_time_days"] + (0 if rank == 1 else 1),
                    "is_primary_supplier": rank == 1,
                    "backup_priority_rank": rank,
                })
                src_start += 1
        write_parquet_table(
            erp_dir, "erp_products_skus",
            ["sku_id", "sku_name", "category", "requires_cold_chain", "target_temp_min_c",
             "target_temp_max_c", "shelf_life_days", "unit_cost_usd", "unit_price_usd", "weight_kg"],
            new_skus, batch_stamp, staging_erp_dir,
        )
        write_parquet_table(
            erp_dir, "erp_supplier_skus",
            ["sourcing_id", "supplier_id", "sku_id", "contract_unit_cost_usd", "min_order_qty",
             "lead_time_days", "is_primary_supplier", "backup_priority_rank"],
            new_supplier_skus, batch_stamp, staging_erp_dir,
        )
        skus.extend(new_skus)
        supplier_skus.extend(new_supplier_skus)

        new_cust_count = max(5, cfg["customers"] // 40)
        new_customers: list[dict] = []
        for c_off in range(1, new_cust_count + 1):
            c_num = cust_max + c_off
            fn, ln = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
            home = rng.choice(store_locs)
            new_customers.append({
                "customer_id": f"CUST-{c_num}",
                "customer_name": f"{fn} {ln}",
                "email": f"{fn.lower()}.{ln.lower()}.{c_num}@shopper.example.com",
                "loyalty_tier": rng.choices(["BRONZE", "SILVER", "GOLD", "VIP"], weights=[0.40, 0.30, 0.20, 0.10])[0],
                "customer_segment": rng.choice(["REGULAR", "FAMILY_FRESH", "BULK_BUYER", "ONLINE_FIRST"]),
                "home_store_id": home["location_id"],
                "city": home["city"],
                "region": home["region"],
                "signup_date": now.date().isoformat(),
            })
        write_parquet_table(
            erp_dir, "erp_customers",
            ["customer_id", "customer_name", "email", "loyalty_tier", "customer_segment",
             "home_store_id", "city", "region", "signup_date"],
            new_customers, batch_stamp, staging_erp_dir,
        )
        cust_max += new_cust_count

    sku_map = {k["sku_id"]: k for k in skus}
    sup_to_skus: dict[str, list[dict]] = {}
    for ss in supplier_skus:
        sup_to_skus.setdefault(ss["supplier_id"], []).append(ss)

    # 2. New Purchase Orders, PO Lines, Shipments & Dock GRNs continuing cleanly from max IDs

    new_po_count = max(40, cfg["pos_orders"] // 20)
    po_headers, po_lines, shipments, grns = [], [], [], []
    shipment_risk_profile: dict[str, dict] = {}

    for offset in range(new_po_count):
        po_num = po_start + offset
        po_id = f"PO-{po_num}"
        shipment_id = f"SHP-{po_num}"
        sup = rng.choice(suppliers)
        car = rng.choice(carriers)
        avail_sourcing = sup_to_skus.get(sup["supplier_id"], supplier_skus)
        chosen_src = rng.sample(avail_sourcing, min(len(avail_sourcing), rng.randint(2, 4)))

        total_ordered_qty = 0
        has_cold_sku = False
        for src in chosen_src:
            sku = sku_map[src["sku_id"]]
            has_cold_sku = has_cold_sku or sku["requires_cold_chain"]
            qty = max(src["min_order_qty"], rng.randint(40, 380))
            total_ordered_qty += qty
            po_lines.append({
                "po_line_id": f"POL-{line_seq:07d}",
                "po_id": po_id,
                "sku_id": sku["sku_id"],
                "ordered_qty": qty,
                "unit_cost_usd": src["contract_unit_cost_usd"],
                "line_total_usd": round(qty * src["contract_unit_cost_usd"], 2),
            })
            line_seq += 1

        if has_cold_sku and cold_hub_locs:
            dest_loc = rng.choice(rng.choices([cold_hub_locs, dc_locs, store_locs], weights=[0.40, 0.30, 0.30])[0])
        else:
            dest_loc = rng.choice(dcs_and_stores)

        is_active = rng.random() < 0.60
        created_ts = now - timedelta(hours=rng.randint(1, 24))
        promised_ts = created_ts + timedelta(days=sup["lead_time_days"])
        shipped_ts = created_ts + timedelta(hours=rng.randint(1, 6))
        congestion_base = rng.uniform(0.55, 0.96) if car["transport_mode"] == "OCEAN" else rng.uniform(0.15, 0.85)
        weather_sev = rng.choices(["LOW", "MODERATE", "HIGH", "SEVERE"], weights=[0.45, 0.30, 0.17, 0.08])[0]
        delay_propensity = (
            (1.0 - sup["reliability_baseline"]) * 1.4
            + (1.0 - car["base_on_time_rate"]) * 1.2
            + (0.28 if congestion_base > 0.75 else 0.0)
            + (0.25 if weather_sev in ("HIGH", "SEVERE") else 0.0)
        )
        will_delay = rng.random() < min(0.92, delay_propensity)

        if is_active:
            po_status = "AT_RISK" if (will_delay and rng.random() < 0.55) else rng.choice(["APPROVED", "IN_TRANSIT", "IN_TRANSIT"])
            ship_status = rng.choice(["CUSTOMS_HOLD", "TEMP_ALERT"]) if will_delay else "IN_TRANSIT"
            eta_ts = promised_ts + timedelta(hours=rng.randint(12, 48) if will_delay else rng.randint(-6, 4))
            actual_arr_dt = None
            actual_arr_ts = None
        else:
            actual_arr_dt = now - timedelta(minutes=rng.randint(30, 240))
            eta_ts = promised_ts
            actual_arr_ts = actual_arr_dt.isoformat()
            po_status = "DELAYED_RECEIVED" if will_delay else "RECEIVED"
            ship_status = "RECEIVED"
            damaged = rng.randint(2, max(4, total_ordered_qty // 18)) if (will_delay and has_cold_sku and rng.random() < 0.45) else 0
            shortage = rng.randint(1, max(3, total_ordered_qty // 25)) if (will_delay and rng.random() < 0.25) else 0
            accepted = max(0, total_ordered_qty - damaged - shortage)
            qa_status = "QA_HOLD" if (damaged > 0 and rng.random() < 0.35) else ("PARTIAL_REJECT" if (damaged + shortage) > 0 else "ACCEPTED")
            grns.append({
                "grn_id": f"GRN-{grn_seq}",
                "shipment_id": shipment_id,
                "po_id": po_id,
                "receiving_location_id": dest_loc["location_id"],
                "received_ts": now.isoformat(),
                "qa_status": qa_status,
                "accepted_qty": accepted,
                "damaged_rejected_qty": damaged,
                "shortage_qty": shortage,
            })
            grn_seq += 1

        po_headers.append({
            "po_id": po_id, "supplier_id": sup["supplier_id"], "destination_location_id": dest_loc["location_id"],
            "priority_level": rng.choices(["STANDARD", "HIGH", "CRITICAL"], weights=[0.55, 0.30, 0.15])[0],
            "created_ts": created_ts.isoformat(), "promised_delivery_ts": promised_ts.isoformat(), "po_status": po_status,
        })
        shipments.append({
            "shipment_id": shipment_id, "po_id": po_id, "carrier_id": car["carrier_id"],
            "origin_city": sup["origin_city"], "destination_location_id": dest_loc["location_id"],
            "shipped_ts": shipped_ts.isoformat(), "eta_ts": eta_ts.isoformat(), "actual_arrival_ts": actual_arr_ts,
            "seal_number": f"SEAL-{rng.randint(10000, 99999)}", "shipment_status": ship_status,
        })
        shipment_risk_profile[shipment_id] = {
            "shipment_id": shipment_id, "po_id": po_id, "supplier_id": sup["supplier_id"],
            "carrier_id": car["carrier_id"], "lat": dest_loc["lat"], "lon": dest_loc["lon"],
            "sla_max_temp": sup["_sla_max_temp_c"], "has_cold_sku": has_cold_sku,
            "will_delay": will_delay, "congestion_base": congestion_base,
            "weather_sev": weather_sev, "shipped_ts": shipped_ts,
            "actual_arrival_dt": actual_arr_dt, "is_active": is_active, "shipment_status": ship_status,
        }

    write_parquet_table(erp_dir, "erp_purchase_orders", ["po_id", "supplier_id", "destination_location_id", "priority_level", "created_ts", "promised_delivery_ts", "po_status"], po_headers, batch_stamp, staging_erp_dir)
    write_parquet_table(erp_dir, "erp_purchase_order_lines", ["po_line_id", "po_id", "sku_id", "ordered_qty", "unit_cost_usd", "line_total_usd"], po_lines, batch_stamp, staging_erp_dir)
    write_parquet_table(erp_dir, "erp_shipments", ["shipment_id", "po_id", "carrier_id", "origin_city", "destination_location_id", "shipped_ts", "eta_ts", "actual_arrival_ts", "seal_number", "shipment_status"], shipments, batch_stamp, staging_erp_dir)
    if grns:
        write_parquet_table(erp_dir, "erp_goods_receipts", ["grn_id", "shipment_id", "po_id", "receiving_location_id", "received_ts", "qa_status", "accepted_qty", "damaged_rejected_qty", "shortage_qty"], grns, batch_stamp, staging_erp_dir)

    # 3. Today's Store Inventory Snapshot & New Transfers
    snap_date = now.date().isoformat()
    inv_rows = []
    for loc in store_locs:
        for sku in rng.sample(skus, 40):
            demand = rng.randint(10, 50)
            safety, reorder = demand * 2, demand * 4
            on_hand = rng.randint(0, reorder * 2)
            alloc = rng.randint(0, min(on_hand, 25))
            atp = max(0, on_hand - alloc)
            inv_rows.append({
                "snapshot_date": snap_date, "location_id": loc["location_id"], "sku_id": sku["sku_id"],
                "on_hand_qty": on_hand, "allocated_qty": alloc, "available_to_promise_qty": atp,
                "in_transit_qty": rng.randint(reorder, reorder * 2) if on_hand <= reorder else 0,
                "reorder_point": reorder, "safety_stock": safety, "daily_demand_avg": demand,
                "stockout_flag": atp <= safety,
            })
    write_parquet_table(erp_dir, "erp_store_inventory_snapshots", ["snapshot_date", "location_id", "sku_id", "on_hand_qty", "allocated_qty", "available_to_promise_qty", "in_transit_qty", "reorder_point", "safety_stock", "daily_demand_avg", "stockout_flag"], inv_rows, batch_stamp, staging_erp_dir)

    cold_carriers = [c for c in carriers if c["transport_mode"] in ("TRUCK", "PARCEL") and c["cold_chain_certified"]]
    ground_carriers = [c for c in carriers if c["transport_mode"] in ("TRUCK", "PARCEL")]
    transfers = []
    for t_off in range(max(25, cfg["transfers"] // 20)):
        sku = rng.choice(skus)
        store = rng.choice(store_locs)
        src_hub = rng.choice(cold_hub_locs if (sku["requires_cold_chain"] and cold_hub_locs and rng.random() < 0.55) else dc_locs)
        car = rng.choice(cold_carriers if sku["requires_cold_chain"] else ground_carriers)
        transfers.append({
            "transfer_id": f"TRF-{trf_start + t_off}", "source_dc_id": src_hub["location_id"],
            "destination_store_id": store["location_id"], "sku_id": sku["sku_id"], "carrier_id": car["carrier_id"],
            "transfer_qty": rng.randint(40, 240),
            "transfer_reason": rng.choices(["STANDARD_REPLENISHMENT", "EMERGENCY_STOCKOUT"], weights=[0.70, 0.30])[0],
            "created_ts": now.isoformat(), "transfer_status": rng.choice(["REQUESTED", "IN_TRANSIT"]),
        })
    write_parquet_table(erp_dir, "erp_transfer_orders", ["transfer_id", "source_dc_id", "destination_store_id", "sku_id", "carrier_id", "transfer_qty", "transfer_reason", "created_ts", "transfer_status"], transfers, batch_stamp, staging_erp_dir)

    # 4. Today's Customer Orders & Basket Lines
    cust_orders, cust_order_lines = [], []
    is_weekend = now.weekday() >= 4
    for co_off in range(max(100, cfg["cust_orders"] // 30)):
        co_id = f"CORD-{co_start + co_off}"
        cust_id = f"CUST-{rng.randint(10001, cust_max)}" if rng.random() < 0.78 else None
        store = rng.choice(store_locs)
        channel = rng.choices(["IN_STORE_POS", "WEB_BOPIS", "MOBILE_DELIVERY"], weights=[0.58, 0.26, 0.16])[0]
        order_ts = now - timedelta(minutes=rng.randint(1, 360))
        promised_ts = order_ts if channel == "IN_STORE_POS" else order_ts + timedelta(hours=rng.randint(2, 18))
        order_status = "FULFILLED" if channel == "IN_STORE_POS" else rng.choices(["ALLOCATED", "PENDING_STOCK", "AT_RISK_CANCEL", "FULFILLED"], weights=[0.25, 0.25, 0.25, 0.25])[0]
        pay_status = "PENDING" if order_status == "PENDING_STOCK" else "PAID"
        order_total = 0.0
        for sku in rng.sample(skus, rng.randint(1, 4)):
            promo = rng.random() < (0.34 if is_weekend else 0.18)
            disc = rng.choice([0.10, 0.15, 0.20, 0.25]) if promo else 0.0
            qty = rng.randint(1, 4) + (2 if promo else 0)
            line_tot = round(qty * sku["unit_price_usd"] * (1.0 - disc), 2)
            order_total += line_tot
            line_status = "BACKORDERED" if order_status in ("PENDING_STOCK", "AT_RISK_CANCEL") else "FULFILLED"
            cust_order_lines.append({
                "order_line_id": f"COL-{col_seq:07d}", "customer_order_id": co_id, "sku_id": sku["sku_id"],
                "qty": qty, "unit_price_usd": sku["unit_price_usd"], "promo_flag": promo,
                "discount_pct": disc, "line_total_usd": line_tot, "line_status": line_status,
            })
            col_seq += 1
        cust_orders.append({
            "customer_order_id": co_id, "customer_id": cust_id, "fulfillment_location_id": store["location_id"],
            "order_channel": channel, "order_ts": order_ts.isoformat(),
            "payment_method": rng.choices(["CARD", "DIGITAL_WALLET", "CASH", "BNPL"], weights=[0.52, 0.28, 0.12, 0.08])[0],
            "payment_status": pay_status, "order_total_usd": round(order_total, 2),
            "promised_ready_ts": promised_ts.isoformat(), "order_status": order_status,
        })
    write_parquet_table(erp_dir, "erp_customer_orders", ["customer_order_id", "customer_id", "fulfillment_location_id", "order_channel", "order_ts", "payment_method", "payment_status", "order_total_usd", "promised_ready_ts", "order_status"], cust_orders, batch_stamp, staging_erp_dir)
    write_parquet_table(erp_dir, "erp_customer_order_lines", ["order_line_id", "customer_order_id", "sku_id", "qty", "unit_price_usd", "promo_flag", "discount_pct", "line_total_usd", "line_status"], cust_order_lines, batch_stamp, staging_erp_dir)

    # 5. New BOL Inspection PDFs linked to delayed/problem shipments in today's batch
    # Default cap protects Databricks Free Edition ai_parse_document() quota; pass --all-bols for uncapped
    if include_pdfs:
        existing_bols = len(list(docs_dir.glob("bol_inspection_*.pdf"))) if docs_dir.exists() else 0
        bol_cap = 0 if all_bols else max(5, cfg["bols"] // 6)
        generate_bol_pdfs(
            docs_dir, shipment_risk_profile, bol_count=bol_cap,
            start_seq=existing_bols + 1, now=now, rng=rng, staging_docs_dir=staging_docs_dir,
        )
    return shipment_risk_profile


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate enterprise 3-source Supply Chain & Retail data")
    parser.add_argument("--output-base", required=True, help="Root output directory or UC Volume base path")
    parser.add_argument("--staging-dir", default=None, help="Optional staging folder containing ONLY newly generated delta files for fast CLI upload")
    parser.add_argument("--mode", choices=["initial", "incremental"], default="initial")
    parser.add_argument("--sources", choices=["all", "erp", "streaming", "pdfs", "pdf"], default="all")
    parser.add_argument("--scale", choices=["small", "medium", "prod"], default="medium")
    parser.add_argument("--all-bols", action="store_true", help="Generate BOL PDFs for 100% of historical + active delayed shipments (use on Azure)")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    src_choice = "pdfs" if args.sources == "pdf" else args.sources
    cfg = SCALE_CONFIG[args.scale]
    base = Path(args.output_base)
    now = datetime.now(timezone.utc)
    rng = random.Random(args.seed if args.mode == "initial" else int(now.timestamp()))

    erp_dir = base / "erp_extracts"
    stream_dir = base / "telemetry_stream"
    pos_stream_dir = base / "pos_events_stream"
    docs_dir = base / "documents"

    staging_base = Path(args.staging_dir) if args.staging_dir else None
    if staging_base:
        shutil.rmtree(staging_base, ignore_errors=True)
        staging_erp = staging_base / "erp_extracts"
        staging_stream = staging_base / "telemetry_stream"
        staging_pos_stream = staging_base / "pos_events_stream"
        staging_docs = staging_base / "documents"
    else:
        staging_erp = staging_stream = staging_pos_stream = staging_docs = None

    suppliers, locations, skus, carriers, supplier_skus = build_reference_masters(now, random.Random(args.seed))

    ship_files = sorted((erp_dir / "erp_shipments").glob("*.parquet")) if (erp_dir / "erp_shipments").exists() else []
    if args.mode == "initial" or not ship_files:
        shipment_risk_profile = generate_erp_tables(
            erp_dir, suppliers, locations, skus, carriers, supplier_skus, cfg, now, rng
        )
        if src_choice in ("all", "pdfs"):
            bol_limit = 0 if args.all_bols else cfg["bols"]
            generate_unstructured_pdfs(docs_dir, suppliers, shipment_risk_profile, bol_limit, now, rng)
        if src_choice in ("all", "streaming"):
            generate_streaming_batches(
                stream_dir, pos_stream_dir, shipment_risk_profile, locations, skus,
                cfg["telemetry"], cfg["pos_events"], cfg["customers"], now, rng,
                incremental_only=False,
            )
    else:
        existing_profiles = _load_existing_risk_profile(erp_dir, locations, now, rng)
        if src_choice in ("all", "erp"):
            new_profiles = generate_incremental_delta(
                erp_dir, docs_dir, suppliers, locations, skus, carriers, supplier_skus, cfg, now, rng,
                staging_erp_dir=staging_erp, staging_docs_dir=staging_docs,
                include_pdfs=(src_choice == "all"),
                all_bols=args.all_bols,
            )
            # Merge still-active prior shipments with today's new shipments so ongoing transit keeps emitting pings
            shipment_risk_profile = {**existing_profiles, **new_profiles}
        else:
            shipment_risk_profile = existing_profiles

        if src_choice == "pdfs":
            existing_bols = len(list(docs_dir.glob("bol_inspection_*.pdf"))) if docs_dir.exists() else 0
            unseen = {
                k: v for k, v in shipment_risk_profile.items()
                if not list(docs_dir.glob(f"bol_inspection_*{k}.pdf"))
            }
            pdf_pool = unseen if any(v["will_delay"] for v in unseen.values()) else shipment_risk_profile
            generate_bol_pdfs(
                docs_dir, pdf_pool, bol_count=max(5, cfg["bols"] // 4),
                start_seq=existing_bols + 1, now=now, rng=rng, staging_docs_dir=staging_docs,
            )

        if src_choice in ("all", "streaming"):
            active_skus = _load_existing_rows(erp_dir, "erp_products_skus", "sku_id", skus)
            tel_count = max(500, cfg["telemetry"] // 10)
            pos_evt_count = max(300, cfg["pos_events"] // 10)
            target_stream_dir = staging_stream if staging_stream else stream_dir
            target_pos_dir = staging_pos_stream if staging_pos_stream else pos_stream_dir
            generate_streaming_batches(
                target_stream_dir, target_pos_dir, shipment_risk_profile, locations, active_skus,
                tel_count, pos_evt_count, cfg["customers"], now, rng,
                incremental_only=True,
            )
            if staging_stream and staging_pos_stream:
                stream_dir.mkdir(parents=True, exist_ok=True)
                pos_stream_dir.mkdir(parents=True, exist_ok=True)
                for p in staging_stream.glob("*.json"):
                    shutil.copy2(p, stream_dir / p.name)
                for p in staging_pos_stream.glob("*.json"):
                    shutil.copy2(p, pos_stream_dir / p.name)

    print(f"Generated 3-source enterprise dataset (mode={args.mode}, sources={src_choice}, scale={args.scale}) at: {base}")


if __name__ == "__main__":
    main()
