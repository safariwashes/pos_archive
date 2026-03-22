# pos_archive.py
import os
import re
import sys
import logging
from typing import Optional, Tuple, Dict, List

import boto3
import psycopg
from psycopg.rows import dict_row


# =========================================================
# CONFIG
# =========================================================
AWS_REGION = os.getenv("AWS_REGION", "us-east-2").strip()
S3_BUCKET = os.getenv("S3_BUCKET", "safari-franklin-data").strip()
ACTIVE_PREFIX = os.getenv("ACTIVE_PREFIX", "kiosks/").strip()
ARCHIVE_PREFIX = os.getenv("ARCHIVE_PREFIX", "kiosks_archive/").strip()
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper().strip()

HEARTBEAT_SOURCE = "pos_archive"

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL is required")

if not ACTIVE_PREFIX.endswith("/"):
    ACTIVE_PREFIX += "/"

if not ARCHIVE_PREFIX.endswith("/"):
    ARCHIVE_PREFIX += "/"


# =========================================================
# LOGGING
# =========================================================
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("pos_archive")


# =========================================================
# CLIENTS
# =========================================================
s3 = boto3.client("s3", region_name=AWS_REGION)


def get_conn():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


# =========================================================
# HELPERS
# =========================================================
TENANT_RE = re.compile(r"tenant=([^/]+)/")
ADDRESS_RE = re.compile(r"address=([^/]+)/")


def slug_to_address(slug: str) -> str:
    """
    Converts:
      1004-center-point-pl -> 1004 center point pl
      306-white-bridge-pike -> 306 white bridge pike
    """
    return slug.strip().lower().replace("-", " ")


def parse_tenant_and_address(key: str) -> Tuple[Optional[str], Optional[str]]:
    tenant_match = TENANT_RE.search(key)
    address_match = ADDRESS_RE.search(key)

    tenant_name = tenant_match.group(1).strip().lower() if tenant_match else None
    address_slug = address_match.group(1).strip().lower() if address_match else None
    address_name = slug_to_address(address_slug) if address_slug else None

    return tenant_name, address_name


def list_top_level_tenant_prefixes(bucket: str, active_prefix: str) -> List[str]:
    """
    Example return:
      kiosks/tenant=safariexpresswash/
    Only folders directly under kiosks/ that start with tenant=
    """
    prefixes: List[str] = []
    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(Bucket=bucket, Prefix=active_prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            prefix = cp["Prefix"]
            remainder = prefix[len(active_prefix):].strip("/")
            if remainder.startswith("tenant="):
                prefixes.append(prefix)

    return prefixes


def list_objects_under_prefix(bucket: str, prefix: str):
    """
    Yields all real objects recursively under the given prefix.
    """
    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            yield obj


def copy_then_delete(bucket: str, src_key: str, dst_key: str):
    """
    Copy first. Delete source only after successful copy verification.
    """
    log.info("Copying s3://%s/%s -> s3://%s/%s", bucket, src_key, bucket, dst_key)

    s3.copy_object(
        Bucket=bucket,
        CopySource={"Bucket": bucket, "Key": src_key},
        Key=dst_key,
    )

    src_head = s3.head_object(Bucket=bucket, Key=src_key)
    dst_head = s3.head_object(Bucket=bucket, Key=dst_key)

    src_size = src_head.get("ContentLength")
    dst_size = dst_head.get("ContentLength")

    if src_size != dst_size:
        raise RuntimeError(
            f"Copy verification failed for {src_key} -> {dst_key}. "
            f"Source size={src_size}, dest size={dst_size}"
        )

    log.info("Deleting source s3://%s/%s", bucket, src_key)
    s3.delete_object(Bucket=bucket, Key=src_key)


def get_location_map(conn) -> Dict[str, Tuple[str, str]]:
    """
    Returns:
      normalized address -> (tenant_id, location_id)

    Uses locations.address and falls back to locations.name.
    """
    sql = """
        SELECT
            tenant_id::text AS tenant_id,
            location_id::text AS location_id,
            lower(trim(coalesce(address, ''))) AS address_norm,
            lower(trim(coalesce(name, '')))    AS name_norm
        FROM locations
        WHERE active = true
    """

    mapping: Dict[str, Tuple[str, str]] = {}

    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()

    for row in rows:
        tenant_id = row["tenant_id"]
        location_id = row["location_id"]

        if row["address_norm"]:
            mapping[row["address_norm"]] = (tenant_id, location_id)

        if row["name_norm"] and row["name_norm"] not in mapping:
            mapping[row["name_norm"]] = (tenant_id, location_id)

    return mapping


def resolve_location_ids(address_name: Optional[str], location_map: Dict[str, Tuple[str, str]]):
    if not address_name:
        return None, None
    return location_map.get(address_name, (None, None))


def insert_heartbeat(conn, tenant_id: Optional[str], location_id: Optional[str], source: str = HEARTBEAT_SOURCE):
    sql = """
        INSERT INTO heartbeat (source, tenant_id, location_id)
        VALUES (%s, %s::uuid, %s::uuid)
    """
    with conn.cursor() as cur:
        cur.execute(sql, (source, tenant_id, location_id))


# =========================================================
# MAIN
# =========================================================
def main():
    log.info("Starting archive job")
    log.info("Bucket=%s | active=%s | archive=%s", S3_BUCKET, ACTIVE_PREFIX, ARCHIVE_PREFIX)

    moved_count = 0
    heartbeat_done = set()

    with get_conn() as conn:
        location_map = get_location_map(conn)

        tenant_prefixes = list_top_level_tenant_prefixes(S3_BUCKET, ACTIVE_PREFIX)
        log.info("Found %d tenant folder(s)", len(tenant_prefixes))

        # If no tenant folders found, still insert one heartbeat with null tenant/location
        if not tenant_prefixes:
            insert_heartbeat(conn, None, None, HEARTBEAT_SOURCE)
            conn.commit()
            log.info("No tenant folders found. Heartbeat inserted with null tenant/location.")
            return

        for tenant_prefix in tenant_prefixes:
            log.info("Processing tenant folder: %s", tenant_prefix)

            files_in_this_prefix = 0
            prefix_had_resolved_location = False
            prefix_heartbeat_written = False

            for obj in list_objects_under_prefix(S3_BUCKET, tenant_prefix):
                src_key = obj["Key"]
                files_in_this_prefix += 1

                if not src_key.startswith(ACTIVE_PREFIX):
                    log.warning("Skipping unexpected key: %s", src_key)
                    continue

                relative_key = src_key[len(ACTIVE_PREFIX):]
                dst_key = f"{ARCHIVE_PREFIX}{relative_key}"

                tenant_name, address_name = parse_tenant_and_address(src_key)
                tenant_id, location_id = resolve_location_ids(address_name, location_map)

                if tenant_id and location_id:
                    prefix_had_resolved_location = True

                try:
                    # archive all files found
                    copy_then_delete(S3_BUCKET, src_key, dst_key)
                    moved_count += 1

                    # one heartbeat per resolved tenant/location per run
                    hb_key = (tenant_id, location_id)
                    if tenant_id and location_id and hb_key not in heartbeat_done:
                        insert_heartbeat(conn, tenant_id, location_id, HEARTBEAT_SOURCE)
                        heartbeat_done.add(hb_key)
                        prefix_heartbeat_written = True
                        log.info(
                            "Heartbeat inserted for tenant_id=%s, location_id=%s",
                            tenant_id, location_id
                        )

                    conn.commit()

                except Exception as e:
                    conn.rollback()
                    log.exception("Failed processing %s: %s", src_key, e)

            # If folder existed but had no files, or no resolved location was found,
            # still insert one heartbeat for the run.
            if files_in_this_prefix == 0 or (not prefix_had_resolved_location and not prefix_heartbeat_written):
                try:
                    insert_heartbeat(conn, None, None, HEARTBEAT_SOURCE)
                    conn.commit()
                    log.info(
                        "Heartbeat inserted with null tenant/location for tenant folder %s",
                        tenant_prefix
                    )
                except Exception as e:
                    conn.rollback()
                    log.exception("Failed to insert fallback heartbeat for %s: %s", tenant_prefix, e)

    log.info("Archive job complete. Files moved=%d", moved_count)


if __name__ == "__main__":
    main()