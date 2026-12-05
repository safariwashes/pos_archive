# pos_archive.py
import os
import re
import sys
import logging
import hashlib
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from botocore.exceptions import ClientError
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
HEARTBEAT_SOURCE = os.getenv("HEARTBEAT_SOURCE", {"kiosks/": "pos_archive", "loader/": "loader_archive", "rtc/": "rtc_archive"}.get(ACTIVE_PREFIX.rstrip("/")+"/", "unknown")).strip()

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
TENANT_RE = re.compile(r"tenant=([^/]+)/", re.IGNORECASE)
ADDRESS_RE = re.compile(r"address=([^/]+)/", re.IGNORECASE)
LOCATION_RE = re.compile(r"location=([^/]+)/", re.IGNORECASE)


def slug_to_address(slug: str) -> str:
    """
    Converts:
      1004-center-point-pl -> 1004 center point pl
      306-white-bridge-pike -> 306 white bridge pike
    """
    return slug.strip().lower().replace("-", " ")


def parse_key_parts(key: str) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """
    Returns:
      tenant_name, address_value, location_code

    Supports:
      kiosks/tenant=.../address=1004-center-point-pl/file.txt
      loader/tenant=.../location=FRA/file.txt
      rtc/tenant=.../address=.../file.txt
      rtc/tenant=.../location=.../file.txt
    """
    tenant_match = TENANT_RE.search(key)
    address_match = ADDRESS_RE.search(key)
    location_match = LOCATION_RE.search(key)

    tenant_name = tenant_match.group(1).strip().lower() if tenant_match else None

    address_value = None
    if address_match:
        address_slug = address_match.group(1).strip().lower()
        address_value = slug_to_address(address_slug)

    location_code = None
    if location_match:
        location_code = location_match.group(1).strip().upper()

    return tenant_name, address_value, location_code


def list_top_level_tenant_prefixes(bucket: str, active_prefix: str) -> List[str]:
    """
    Returns only top-level folders directly under ACTIVE_PREFIX
    whose name starts with tenant=
    Example:
      kiosks/tenant=safariexpresswash/
      loader/tenant=safari/
      rtc/tenant=safari/
    """
    prefixes: List[str] = []
    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(Bucket=bucket, Prefix=active_prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            prefix = cp["Prefix"]
            remainder = prefix[len(active_prefix):].strip("/")
            if remainder.lower().startswith("tenant="):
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


def get_location_maps(conn):
    with conn.cursor() as cur:
        cur.execute("""SELECT t.tenant_slug, t.tenant_id::text AS tenant_id,
            l.location_id::text AS location_id, l.location_code, l.address
            FROM tenants t JOIN locations l ON t.tenant_id=l.tenant_id
            WHERE t.active IS TRUE AND l.active IS TRUE""")
        return cur.fetchall()


def resolve_location_ids(key, rows):
    tenant, address, code = parse_key_parts(key)
    # Explicit compatibility mapping for the observed Safari legacy kiosk layout.
    if ACTIVE_PREFIX == 'kiosks/' and tenant == 'safariexpresswash':
        tenant = 'safari'
        code = {'1004 center point pl': 'FRA',
                '306 white bridge pike': 'NSH'}.get(address)
    matches = [r for r in rows if str(r['tenant_slug']).lower() == tenant
               and ((code and str(r['location_code']).upper() == code)
                    or (not code and address and str(r['address'] or '').strip().lower() == address))]
    if len(matches) == 1:
        return matches[0]['tenant_id'], matches[0]['location_id']
    return None, None


def insert_heartbeat(
    conn,
    tenant_id: Optional[str],
    location_id: Optional[str],
    source: str,
):
    sql = """
        INSERT INTO heartbeat (source, tenant_id, location_id)
        VALUES (%s, %s::uuid, %s::uuid)
    """
    with conn.cursor() as cur:
        cur.execute(sql, (source, tenant_id, location_id))


# V2: safe copy-only rollout; deletion intentionally gated until ingestion is verified.
def flag(name, default='false'):
    value = os.getenv(name, default).strip().lower()
    if value not in ('true', 'false', '1', '0'):
        raise ValueError(f'Invalid boolean: {name}')
    return value in ('true', '1')

DRY_RUN = flag('ARCHIVE_DRY_RUN', 'true')
DELETE_SOURCE = flag('ARCHIVE_DELETE_SOURCE')
BUSINESS_TZ = ZoneInfo(os.getenv('ARCHIVE_TIMEZONE', 'America/Chicago'))
MIN_AGE = int(os.getenv('ARCHIVE_MIN_AGE_MINUTES', '60'))
MAX_BYTES = int(os.getenv('ARCHIVE_MAX_BYTES', str(64 * 1024 * 1024)))
PATTERNS = {
    'kiosks/': r'Transaction[ _-]*(\d{2}-\d{2}-\d{2})\.txt$',
    'loader/': r'(?:ControllerLog|TransactionLog)[ _-]*(\d{2}-\d{2}-\d{2})\.txt$',
    'rtc/': r'^xmlInterfaceLog[^/]*?-(\d{8})-\d{6}(?:-[0-9a-f]+)?\.html$',
}

def eligible(obj, now):
    if any(part.startswith('_') for part in obj['Key'][len(ACTIVE_PREFIX):].split('/')):
        return False
    match = re.search(PATTERNS[ACTIVE_PREFIX], obj['Key'].rsplit('/', 1)[-1], re.I)
    if not match:
        return False
    try:
        business_date = datetime.strptime(match.group(1), '%Y%m%d' if ACTIVE_PREFIX == 'rtc/' else '%m-%d-%y').date()
    except ValueError:
        return False
    return (business_date < now.astimezone(BUSINESS_TZ).date()
            and now - obj['LastModified'] >= timedelta(minutes=MIN_AGE))


def head_or_none(key):
    try:
        return s3.head_object(Bucket=S3_BUCKET, Key=key)
    except ClientError as exc:
        if exc.response['Error']['Code'] in ('404', 'NoSuchKey', 'NotFound'):
            return None
        raise


def identity(head):
    return tuple(head.get(k) for k in ('ETag', 'VersionId', 'ContentLength', 'LastModified'))


def read_snapshot(key, head):
    if not 0 < head['ContentLength'] <= MAX_BYTES:
        raise RuntimeError('Empty or oversized object; retained for review')
    args = dict(Bucket=S3_BUCKET, Key=key, IfMatch=head['ETag'])
    if head.get('VersionId'):
        args['VersionId'] = head['VersionId']
    response = s3.get_object(**args)
    body = response['Body']
    try:
        data = body.read(MAX_BYTES + 1)
    finally:
        body.close()
    if len(data) != head['ContentLength']:
        raise RuntimeError('Snapshot size mismatch')
    return data


def archive_one(obj, dst, now):
    src = obj['Key']
    current = head_or_none(src)
    if current is None:
        raise RuntimeError('Source disappeared')
    if (current['ETag'] != obj['ETag'] or current['ContentLength'] != obj['Size']
            or current['LastModified'] != obj['LastModified']):
        raise RuntimeError('Source changed since listing')
    data = read_snapshot(src, current)
    digest = hashlib.sha256(data).hexdigest()
    existing = head_or_none(dst)
    if existing is None:
        if DRY_RUN:
            log.info('WOULD_COPY %s -> %s', src, dst)
            return 'planned'
        # Atomic create-only write: never overwrite an archive, even on a race.
        s3.put_object(Bucket=S3_BUCKET, Key=dst, Body=data,
                      IfNoneMatch='*', Metadata={'sha256': digest},
                      ContentType=current.get('ContentType', 'application/octet-stream'))
        result = 'copied'
    else:
        result = 'matched'
    archived = head_or_none(dst)
    if archived is None or archived['ContentLength'] != len(data):
        raise RuntimeError('Archive missing or size conflict; source retained')
    if hashlib.sha256(read_snapshot(dst, archived)).hexdigest() != digest:
        raise RuntimeError('Archive content conflict; both objects retained')
    latest = head_or_none(src)
    if latest is None or identity(latest) != identity(current):
        raise RuntimeError('Source changed during archive; source retained')
    log.info('%s %s SHA256=%s source_retained=true', result.upper(), src, digest)
    return result


def main():
    if DELETE_SOURCE:
        raise RuntimeError('Deletion not available in this rollout: ingestion validation required')
    if ACTIVE_PREFIX not in PATTERNS or ARCHIVE_PREFIX != ACTIVE_PREFIX.rstrip('/') + '_archive/':
        raise RuntimeError('Unsafe or unsupported prefix configuration')
    if MIN_AGE < 60 or MAX_BYTES <= 0:
        raise RuntimeError('Invalid archive safety limits')
    if not DRY_RUN and 'IfNoneMatch' not in s3.meta.service_model.operation_model('PutObject').input_shape.members:
        raise RuntimeError('Upgrade boto3/botocore: conditional PutObject required')
    now = datetime.now(timezone.utc)
    counts = dict(copied=0, matched=0, planned=0, skipped=0, failed=0)
    resolved = set()
    unresolved = False
    log.info('Common archive V4 (copy-only) dry_run=%s active=%s archive=%s timezone=%s', DRY_RUN, ACTIVE_PREFIX, ARCHIVE_PREFIX, BUSINESS_TZ)
    with get_conn() as conn:
        location_rows = get_location_maps(conn)
        for prefix in list_top_level_tenant_prefixes(S3_BUCKET, ACTIVE_PREFIX):
            for obj in list_objects_under_prefix(S3_BUCKET, prefix):
                src = obj['Key']
                # Ignore housekeeping and unrelated objects for location discovery.
                relative = src[len(ACTIVE_PREFIX):]
                if (any(part.startswith('_') for part in relative.split('/'))
                        or not re.search(PATTERNS[ACTIVE_PREFIX], src.rsplit('/', 1)[-1], re.I)):
                    counts['skipped'] += 1
                    continue
                try:
                    ids = resolve_location_ids(src, location_rows)
                    if not all(ids):
                        log.warning('Unmapped location; retaining source: %s', src)
                        counts['skipped'] += 1
                        unresolved = True
                        continue
                    resolved.add(ids)
                    if not eligible(obj, now):
                        counts['skipped'] += 1
                        continue
                    dst = ARCHIVE_PREFIX + relative
                    result = archive_one(obj, dst, now)
                    counts[result] += 1
                except Exception:
                    counts['failed'] += 1
                    log.exception('Archive failed: %s', src)
        if DRY_RUN:
            log.info('Heartbeat suppressed: dry run; resolved_locations=%s', len(resolved))
        elif counts['failed'] or unresolved:
            log.warning('Heartbeat suppressed: archive failure or unresolved location')
        elif not resolved:
            log.warning('No heartbeat: no locations discovered from recognized files')
        else:
            for tenant_id, location_id in sorted(resolved):
                insert_heartbeat(conn, tenant_id, location_id, HEARTBEAT_SOURCE)
            conn.commit()
            log.info('Heartbeat committed: source=%s locations=%s', HEARTBEAT_SOURCE, len(resolved))
    log.info('Archive summary: %s', counts)
    return 1 if counts['failed'] or unresolved else 0


if __name__ == '__main__':
    sys.exit(main())
