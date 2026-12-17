"""
Movie Magic: Smart Movie Ticket Booking System
===============================================
Complete Flask backend with Boto3 AWS integration:
  - Amazon DynamoDB (9-table normalized design + atomic seat locking)
  - Amazon SNS (booking, cancellation, and password reset alerts)
  - AWS IAM (least-privilege EC2 Instance Profile / STS verification)
  - Amazon EC2 deployment support (PORT binding, /health endpoint)

Automatically runs in Local JSON Demo Mode when USE_AWS=false (default)
so beginners can run `python app.py` immediately without AWS credentials.
Set `USE_AWS=true` to use live Amazon DynamoDB and Amazon SNS.
"""

import base64
from datetime import datetime, timedelta
from decimal import Decimal
from functools import wraps
import json
import os
import random
import string
import threading
import urllib.parse
import uuid

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from flask import (
    Flask,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Application & AWS Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__, template_folder="templates")
app.secret_key = os.environ.get("SECRET_KEY", "moviemagic-dev-secret-change-in-prod")
app.config["MAX_CONTENT_LENGTH"] = 3 * 1024 * 1024  # 3 MB max poster upload

USE_AWS = os.environ.get("USE_AWS", "false").strip().lower() in ("1", "true", "yes")
AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
LOCAL_DB_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "moviemagic_local_db.json")

CONVENIENCE_FEE_PER_TICKET = 25.0
CANCELLATION_CUTOFF_HOURS = 2  # Must cancel at least 2 hours before showtime

# 9 DynamoDB Table Names
TABLES = {
    "users": os.environ.get("DYNAMO_USERS_TABLE", "MovieMagic_Users"),
    "movies": os.environ.get("DYNAMO_MOVIES_TABLE", "MovieMagic_Movies"),
    "theatres": os.environ.get("DYNAMO_THEATRES_TABLE", "MovieMagic_Theatres"),
    "screens": os.environ.get("DYNAMO_SCREENS_TABLE", "MovieMagic_Screens"),
    "shows": os.environ.get("DYNAMO_SHOWS_TABLE", "MovieMagic_Shows"),
    "seats": os.environ.get("DYNAMO_SEATS_TABLE", "MovieMagic_Seats"),
    "bookings": os.environ.get("DYNAMO_BOOKINGS_TABLE", "MovieMagic_Bookings"),
    "booking_seats": os.environ.get("DYNAMO_BOOKING_SEATS_TABLE", "MovieMagic_BookingSeats"),
    "payments": os.environ.get("DYNAMO_PAYMENTS_TABLE", "MovieMagic_Payments"),
}

CITIES = ["Hyderabad", "Vijayawada", "Visakhapatnam", "Bengaluru", "Chennai", "Mumbai"]
SEAT_ROWS = [
    ("A", "Silver"),
    ("B", "Silver"),
    ("C", "Gold"),
    ("D", "Gold"),
    ("E", "Platinum"),
    ("F", "Platinum"),
]
SEATS_PER_ROW = 10


# ---------------------------------------------------------------------------
# Pure-Python ISO/IEC 18004 QR Code Generator (SVG output, zero dependencies)
# ---------------------------------------------------------------------------
class MiniQR:
    """Compact byte-mode QR Code generator (Versions 1-6, Error Correction L)."""

    _VERSIONS = [
        # (version, size, total_codewords, ec_codewords_per_block, num_blocks, data_capacity_bytes)
        (1, 21, 26, 7, 1, 17),
        (2, 25, 44, 10, 1, 32),
        (3, 29, 70, 15, 1, 53),
        (4, 33, 100, 20, 1, 78),
        (5, 37, 134, 26, 1, 106),
        (6, 41, 172, 18, 2, 134),
    ]
    _ALIGN_POS = {1: [], 2: [6, 18], 3: [6, 22], 4: [6, 26], 5: [6, 30], 6: [6, 34]}

    @staticmethod
    def _gf_mul(x, y):
        r = 0
        for i in range(8):
            if (y >> i) & 1:
                r ^= x << i
        for i in range(7, -1, -1):
            if (r >> (i + 8)) & 1:
                r ^= 0x11D << i
        return r

    @classmethod
    def _rs_gen(cls, degree):
        poly = [1]
        for i in range(degree):
            root = 1
            for _ in range(i):
                root = cls._gf_mul(root, 2)
            nxt = [0] * (len(poly) + 1)
            for j, c in enumerate(poly):
                nxt[j] ^= c
                nxt[j + 1] ^= cls._gf_mul(c, root)
            poly = nxt
        return poly

    @classmethod
    def _rs_remainder(cls, data, ec_len):
        gen = cls._rs_gen(ec_len)
        res = list(data) + [0] * ec_len
        for i in range(len(data)):
            coef = res[i]
            if coef != 0:
                for j in range(1, len(gen)):
                    res[i + j] ^= cls._gf_mul(gen[j], coef)
        return res[len(data):]

    @classmethod
    def make_svg(cls, text: str, box_size: int = 5) -> str:
        raw = text.encode("utf-8")
        chosen = None
        for v in cls._VERSIONS:
            if len(raw) <= v[5]:
                chosen = v
                break
        if chosen is None:
            raw = raw[:130]
            chosen = cls._VERSIONS[-1]

        ver, size, total_cw, ec_cw, blocks, _ = chosen
        data_cw = total_cw - ec_cw * blocks

        # Bit stream: mode=0100 (byte), len(8 bits), payload, terminator, pad bytes
        bits = [0, 1, 0, 0]
        bits += [(len(raw) >> i) & 1 for i in range(7, -1, -1)]
        for b in raw:
            bits += [(b >> i) & 1 for i in range(7, -1, -1)]
        for _ in range(min(4, data_cw * 8 - len(bits))):
            bits.append(0)
        while len(bits) % 8 != 0:
            bits.append(0)
        codewords = [
            sum(bits[i + j] << (7 - j) for j in range(8))
            for i in range(0, len(bits), 8)
        ]
        pad = [0xEC, 0x11]
        idx = 0
        while len(codewords) < data_cw:
            codewords.append(pad[idx % 2])
            idx += 1

        # Split into blocks and interleave
        blk_len = data_cw // blocks
        d_blocks, e_blocks = [], []
        pos = 0
        for b in range(blocks):
            extra = 1 if b >= blocks - (data_cw % blocks) else 0
            chunk = codewords[pos:pos + blk_len + extra]
            pos += blk_len + extra
            d_blocks.append(chunk)
            e_blocks.append(cls._rs_remainder(chunk, ec_cw))

        final_cw = []
        max_d = max(len(b) for b in d_blocks)
        for i in range(max_d):
            for b in d_blocks:
                if i < len(b):
                    final_cw.append(b[i])
        for i in range(ec_cw):
            for b in e_blocks:
                final_cw.append(b[i])

        grid = [[None] * size for _ in range(size)]
        is_func = [[False] * size for _ in range(size)]

        def set_func(r, c, val):
            if 0 <= r < size and 0 <= c < size:
                grid[r][c] = val
                is_func[r][c] = True

        # Finder patterns + separators
        for fr, fc in [(0, 0), (0, size - 7), (size - 7, 0)]:
            for dr in range(-1, 8):
                for dc in range(-1, 8):
                    rr, cc = fr + dr, fc + dc
                    if 0 <= rr < size and 0 <= cc < size:
                        in_b = 0 <= dr <= 6 and 0 <= dc <= 6
                        val = in_b and (
                            dr in (0, 6) or dc in (0, 6) or (2 <= dr <= 4 and 2 <= dc <= 4)
                        )
                        set_func(rr, cc, val)

        # Timing patterns
        for i in range(8, size - 8):
            set_func(6, i, i % 2 == 0)
            set_func(i, 6, i % 2 == 0)

        # Alignment patterns
        apos = cls._ALIGN_POS[ver]
        for ar in apos:
            for ac in apos:
                if is_func[ar][ac]:
                    continue
                for dr in range(-2, 3):
                    for dc in range(-2, 3):
                        set_func(ar + dr, ac + dc, max(abs(dr), abs(dc)) != 1)

        # Dark module + reserve format info
        set_func(size - 8, 8, True)
        for i in range(9):
            if not is_func[8][i]:
                set_func(8, i, False)
            if not is_func[i][8]:
                set_func(i, 8, False)
        for i in range(8):
            if not is_func[8][size - 1 - i]:
                set_func(8, size - 1 - i, False)
            if not is_func[size - 1 - i][8]:
                set_func(size - 1 - i, 8, False)

        # Place data bits (zig-zag upward/downward)
        bit_stream = []
        for cw in final_cw:
            bit_stream += [(cw >> i) & 1 for i in range(7, -1, -1)]
        bit_idx = 0
        upward = True
        col = size - 1
        while col > 0:
            if col == 6:
                col -= 1
            rows = range(size - 1, -1, -1) if upward else range(size)
            for r in rows:
                for c in (col, col - 1):
                    if not is_func[r][c]:
                        val = bool(bit_stream[bit_idx]) if bit_idx < len(bit_stream) else False
                        grid[r][c] = val
                        bit_idx += 1
            upward = not upward
            col -= 2

        # Apply Mask 0 ((r + c) % 2 == 0) and write EC=L, Mask=0 format bits (0x77C4)
        for r in range(size):
            for c in range(size):
                if not is_func[r][c] and (r + c) % 2 == 0:
                    grid[r][c] = not grid[r][c]

        fmt = 0x77C4  # EC level L (01), mask 0 (000) + BCH + XOR 0x5412
        for i in range(6):
            bit = bool((fmt >> i) & 1)
            grid[8][i] = bit
            grid[size - 1 - i][8] = bit
        grid[8][7] = bool((fmt >> 6) & 1)
        grid[size - 7][8] = bool((fmt >> 6) & 1)
        grid[8][8] = bool((fmt >> 7) & 1)
        grid[8][size - 8] = bool((fmt >> 7) & 1)
        grid[7][8] = bool((fmt >> 8) & 1)
        grid[8][size - 7] = bool((fmt >> 8) & 1)
        for i in range(9, 15):
            bit = bool((fmt >> i) & 1)
            grid[14 - i][8] = bit
            grid[8][size - 15 + i] = bit

        quiet = 2
        total_px = (size + quiet * 2) * box_size
        rects = []
        for r in range(size):
            for c in range(size):
                if grid[r][c]:
                    x = (c + quiet) * box_size
                    y = (r + quiet) * box_size
                    rects.append(f'<rect x="{x}" y="{y}" width="{box_size}" height="{box_size}"/>')
        return (
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {total_px} {total_px}" '
            f'width="{total_px}" height="{total_px}" shape-rendering="crispEdges">'
            f'<rect width="100%" height="100%" fill="#ffffff"/>'
            f'<g fill="#0f172a">{"".join(rects)}</g></svg>'
        )


# ---------------------------------------------------------------------------
# SVG Poster Generator (Zero-dependency, Crisp Offline Movie Posters)
# ---------------------------------------------------------------------------
def build_poster_svg(title: str, subtitle: str, c1: str, c2: str, accent: str, tag: str) -> str:
    safe_title = (
        title.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    )
    safe_sub = (
        subtitle.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    )
    safe_tag = tag.replace("&", "&amp;")
    words = safe_title.split(" ")
    if len(words) > 1:
        mid = len(words) // 2
        line1 = " ".join(words[:mid])
        line2 = " ".join(words[mid:])
    else:
        line1, line2 = safe_title, ""

    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 560">
  <defs>
    <linearGradient id="bg" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="{c1}"/>
      <stop offset="100%" stop-color="{c2}"/>
    </linearGradient>
    <radialGradient id="glow" cx="50%" cy="35%" r="55%">
      <stop offset="0%" stop-color="{accent}" stop-opacity="0.55"/>
      <stop offset="100%" stop-color="{c2}" stop-opacity="0"/>
    </radialGradient>
  </defs>
  <rect width="400" height="560" fill="url(#bg)"/>
  <rect width="400" height="560" fill="url(#glow)"/>
  <circle cx="200" cy="195" r="105" fill="none" stroke="{accent}" stroke-width="2" stroke-opacity="0.55"/>
  <circle cx="200" cy="195" r="76" fill="{accent}" fill-opacity="0.16"/>
  <polygon points="182,165 182,225 234,195" fill="{accent}" fill-opacity="0.9"/>
  <rect x="26" y="26" width="142" height="28" rx="14" fill="rgba(0,0,0,0.55)" stroke="{accent}" stroke-width="1"/>
  <text x="97" y="45" text-anchor="middle" fill="#ffffff" font-family="Segoe UI,Arial,sans-serif" font-size="11" font-weight="700" letter-spacing="1.5">{safe_tag}</text>
  <rect x="0" y="340" width="400" height="220" fill="rgba(7,10,19,0.78)"/>
  <text x="200" y="405" text-anchor="middle" fill="#ffffff" font-family="Segoe UI,Arial,sans-serif" font-size="30" font-weight="800">{line1}</text>
  <text x="200" y="444" text-anchor="middle" fill="{accent}" font-family="Segoe UI,Arial,sans-serif" font-size="28" font-weight="800">{line2}</text>
  <text x="200" y="492" text-anchor="middle" fill="#cbd5e1" font-family="Segoe UI,Arial,sans-serif" font-size="13" font-weight="600" letter-spacing="1">{safe_sub}</text>
  <text x="200" y="532" text-anchor="middle" fill="#94a3b8" font-family="Segoe UI,Arial,sans-serif" font-size="11" letter-spacing="2">MOVIE MAGIC CINEMAS</text>
</svg>"""
    return "data:image/svg+xml;utf8," + urllib.parse.quote(svg)


# ---------------------------------------------------------------------------
# DynamoDB Serialization Helpers
# ---------------------------------------------------------------------------
def to_dynamo(obj):
    if isinstance(obj, float):
        return Decimal(str(round(obj, 2)))
    if isinstance(obj, dict):
        return {k: to_dynamo(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_dynamo(v) for v in obj]
    return obj


def from_dynamo(obj):
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamo(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamo(v) for v in obj]
    return obj


# ---------------------------------------------------------------------------
# DataStore Abstraction (DynamoDB + SNS via Boto3, with Local JSON Fallback)
# ---------------------------------------------------------------------------
class MovieMagicStore:
    def __init__(self):
        self._lock = threading.RLock()
        self.sns_logs = []
        self.use_aws = USE_AWS
        self.ddb_res = None
        self.ddb_client = None
        self.sns_client = None
        self.sts_client = None

        if self.use_aws:
            self.ddb_res = boto3.resource("dynamodb", region_name=AWS_REGION)
            self.ddb_client = boto3.client("dynamodb", region_name=AWS_REGION)
            self.sns_client = boto3.client("sns", region_name=AWS_REGION)
            self.sts_client = boto3.client("sts", region_name=AWS_REGION)
        else:
            self._ensure_local_db()

    def _ensure_local_db(self):
        if not os.path.exists(LOCAL_DB_FILE):
            empty = {name: [] for name in TABLES}
            with open(LOCAL_DB_FILE, "w", encoding="utf-8") as f:
                json.dump(empty, f, indent=2)

    def _read_local(self):
        with open(LOCAL_DB_FILE, "r", encoding="utf-8") as f:
            return json.load(f)

    def _write_local(self, data):
        tmp = LOCAL_DB_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp, LOCAL_DB_FILE)

    def scan(self, table_key: str) -> list:
        if self.use_aws:
            table = self.ddb_res.Table(TABLES[table_key])
            items = []
            resp = table.scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
                items.extend(resp.get("Items", []))
            return [from_dynamo(x) for x in items]
        with self._lock:
            return list(self._read_local().get(table_key, []))

    def get_item(self, table_key: str, key_dict: dict):
        if self.use_aws:
            table = self.ddb_res.Table(TABLES[table_key])
            resp = table.get_item(Key=key_dict)
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        with self._lock:
            rows = self._read_local().get(table_key, [])
            for row in rows:
                if all(row.get(k) == v for k, v in key_dict.items()):
                    return dict(row)
            return None

    def put_item(self, table_key: str, item: dict, pk_fields=("id",)):
        if self.use_aws:
            table = self.ddb_res.Table(TABLES[table_key])
            table.put_item(Item=to_dynamo(item))
            return item
        with self._lock:
            db = self._read_local()
            rows = db.setdefault(table_key, [])
            rows = [
                r for r in rows
                if not all(r.get(pk) == item.get(pk) for pk in pk_fields)
            ]
            rows.append(item)
            db[table_key] = rows
            self._write_local(db)
            return item

    def delete_item(self, table_key: str, key_dict: dict):
        if self.use_aws:
            table = self.ddb_res.Table(TABLES[table_key])
            table.delete_item(Key=key_dict)
            return
        with self._lock:
            db = self._read_local()
            rows = db.get(table_key, [])
            db[table_key] = [
                r for r in rows
                if not all(r.get(k) == v for k, v in key_dict.items())
            ]
            self._write_local(db)

    def query_seats_for_show(self, show_id: str) -> list:
        if self.use_aws:
            from boto3.dynamodb.conditions import Key
            table = self.ddb_res.Table(TABLES["seats"])
            resp = table.query(KeyConditionExpression=Key("show_id").eq(show_id))
            seats = [from_dynamo(x) for x in resp.get("Items", [])]
        else:
            with self._lock:
                seats = [
                    dict(s) for s in self._read_local().get("seats", [])
                    if s.get("show_id") == show_id
                ]
        seats.sort(key=lambda s: (s.get("row_label", ""), int(s.get("seat_num", 0))))
        return seats

    def atomic_book_seats(self, show_id: str, seat_ids: list, booking_item: dict,
                          booking_seat_items: list, payment_item: dict) -> tuple:
        """
        Atomically reserves seats and persists Booking + Booking_Seats + Payment.
        Prevents two users from booking the same seat for the same show.
        Returns (success: bool, error_message: str | None)
        """
        if self.use_aws:
            transact_items = []
            for sid in seat_ids:
                transact_items.append({
                    "Update": {
                        "TableName": TABLES["seats"],
                        "Key": {
                            "show_id": {"S": show_id},
                            "seat_id": {"S": sid},
                        },
                        "UpdateExpression": "SET #st = :booked, booking_id = :bid, booked_by = :uid",
                        "ConditionExpression": "#st = :avail AND attribute_not_exists(booking_id)",
                        "ExpressionAttributeNames": {"#st": "status"},
                        "ExpressionAttributeValues": {
                            ":booked": {"S": "BOOKED"},
                            ":avail": {"S": "AVAILABLE"},
                            ":bid": {"S": booking_item["booking_id"]},
                            ":uid": {"S": booking_item["user_id"]},
                        },
                    }
                })
            # Put booking, payment, and booking_seats in same transaction if <= 100 items
            def to_attr_map(d):
                from boto3.dynamodb.types import TypeSerializer
                ser = TypeSerializer()
                return {k: ser.serialize(v) for k, v in to_dynamo(d).items()}

            transact_items.append({
                "Put": {"TableName": TABLES["bookings"], "Item": to_attr_map(booking_item)}
            })
            transact_items.append({
                "Put": {"TableName": TABLES["payments"], "Item": to_attr_map(payment_item)}
            })
            for bs in booking_seat_items:
                transact_items.append({
                    "Put": {"TableName": TABLES["booking_seats"], "Item": to_attr_map(bs)}
                })
            try:
                self.ddb_client.transact_write_items(TransactItems=transact_items)
                return True, None
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                if code == "TransactionCanceledException":
                    return False, "One or more selected seats were just booked by another user. Please choose different seats."
                return False, f"AWS DynamoDB error: {exc}"

        # Local atomic lock mode
        with self._lock:
            db = self._read_local()
            seats = db.get("seats", [])
            target_map = {
                s["seat_id"]: s
                for s in seats
                if s.get("show_id") == show_id and s.get("seat_id") in seat_ids
            }
            if len(target_map) != len(seat_ids):
                return False, "Invalid seat selection for this show."
            unavailable = [
                sid for sid, s in target_map.items() if s.get("status") != "AVAILABLE"
            ]
            if unavailable:
                return False, (
                    f"Seats {', '.join(unavailable)} are already booked or blocked. "
                    "Please pick other available green seats."
                )
            for sid in seat_ids:
                target_map[sid]["status"] = "BOOKED"
                target_map[sid]["booking_id"] = booking_item["booking_id"]
                target_map[sid]["booked_by"] = booking_item["user_id"]

            db.setdefault("bookings", []).append(booking_item)
            db.setdefault("payments", []).append(payment_item)
            db.setdefault("booking_seats", []).extend(booking_seat_items)
            self._write_local(db)
            return True, None

    def cancel_booking_atomic(self, booking_id: str, show_id: str, seat_ids: list):
        if self.use_aws:
            seats_tbl = self.ddb_res.Table(TABLES["seats"])
            for sid in seat_ids:
                seats_tbl.update_item(
                    Key={"show_id": show_id, "seat_id": sid},
                    UpdateExpression="SET #st = :avail REMOVE booking_id, booked_by",
                    ExpressionAttributeNames={"#st": "status"},
                    ExpressionAttributeValues={":avail": "AVAILABLE"},
                )
            self.ddb_res.Table(TABLES["bookings"]).update_item(
                Key={"booking_id": booking_id},
                UpdateExpression="SET #st = :c, cancelled_at = :ts",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={
                    ":c": "CANCELLED",
                    ":ts": datetime.now().isoformat(),
                },
            )
            for p in self.scan("payments"):
                if p.get("booking_id") == booking_id:
                    self.ddb_res.Table(TABLES["payments"]).update_item(
                        Key={"payment_id": p["payment_id"]},
                        UpdateExpression="SET #st = :ref",
                        ExpressionAttributeNames={"#st": "status"},
                        ExpressionAttributeValues={":ref": "REFUNDED_DEMO"},
                    )
            return

        with self._lock:
            db = self._read_local()
            for s in db.get("seats", []):
                if s.get("show_id") == show_id and s.get("seat_id") in seat_ids:
                    s["status"] = "AVAILABLE"
                    s.pop("booking_id", None)
                    s.pop("booked_by", None)
            for b in db.get("bookings", []):
                if b.get("booking_id") == booking_id:
                    b["status"] = "CANCELLED"
                    b["cancelled_at"] = datetime.now().isoformat()
            for p in db.get("payments", []):
                if p.get("booking_id") == booking_id:
                    p["status"] = "REFUNDED_DEMO"
            self._write_local(db)

    def send_sns_notification(self, subject: str, message: str) -> dict:
        entry = {
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "subject": subject,
            "message": message,
            "mode": "aws-sns" if (self.use_aws and SNS_TOPIC_ARN) else "demo-sns-log",
        }
        if self.use_aws and SNS_TOPIC_ARN:
            try:
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                )
                entry["message_id"] = resp.get("MessageId")
            except (ClientError, BotoCoreError) as exc:
                entry["error"] = str(exc)
        self.sns_logs.insert(0, entry)
        self.sns_logs = self.sns_logs[:25]
        return entry

    def aws_identity_summary(self) -> dict:
        if not self.use_aws:
            return {"mode": "Local JSON Mode", "iam_status": "Demo (Set USE_AWS=true on EC2 with IAM Role)"}
        try:
            ident = self.sts_client.get_caller_identity()
            return {
                "mode": "AWS DynamoDB + SNS",
                "account": ident.get("Account"),
                "arn": ident.get("Arn"),
                "region": AWS_REGION,
                "sns_configured": bool(SNS_TOPIC_ARN),
            }
        except Exception as exc:
            return {"mode": "AWS Error", "error": str(exc)}


store = MovieMagicStore()


# ---------------------------------------------------------------------------
# Seed Initial Data (Users, Requested Movies, Theatres, Screens, Shows, Seats)
# ---------------------------------------------------------------------------
def generate_seats_for_show(show: dict, prebook_sample: bool = False):
    prices = show["prices"]
    booking_sample = {"C5", "C6", "E4", "E5"} if prebook_sample else set()
    for row_label, category in SEAT_ROWS:
        for num in range(1, SEATS_PER_ROW + 1):
            seat_id = f"{row_label}{num}"
            is_prebooked = seat_id in booking_sample
            seat_item = {
                "show_id": show["show_id"],
                "seat_id": seat_id,
                "row_label": row_label,
                "seat_num": num,
                "category": category,
                "price": float(prices[category]),
                "status": "BOOKED" if is_prebooked else "AVAILABLE",
            }
            if is_prebooked:
                seat_item["booking_id"] = "MM-DEMO-SEED"
            store.put_item("seats", seat_item, pk_fields=("show_id", "seat_id"))


def seed_initial_data():
    if store.scan("movies"):
        return

    # 1. Seed Users (Customer + Admin)
    users = [
        {
            "user_id": "USR-ADMIN-01",
            "name": "Movie Magic Admin",
            "email": "admin@moviemagic.com",
            "phone": "+91 90000 00001",
            "city": "Hyderabad",
            "role": "admin",
            "password_hash": generate_password_hash("Admin@123"),
            "created_at": datetime.now().isoformat(),
        },
        {
            "user_id": "USR-DEMO-01",
            "name": "Arjun Rao",
            "email": "user@moviemagic.com",
            "phone": "+91 98765 43210",
            "city": "Hyderabad",
            "role": "user",
            "password_hash": generate_password_hash("User@123"),
            "created_at": datetime.now().isoformat(),
        },
    ]
    for u in users:
        store.put_item("users", u, pk_fields=("user_id",))

    # 2. Seed Requested Telugu & Telugu-Dubbed Movies
    movies = [
        {
            "movie_id": "MOV-001",
            "title": "Vrushakarma",
            "description": "An intense Telugu mythological action drama where an ancient guardian awakens to protect forgotten sacred relics from a ruthless syndicate.",
            "genre": "Action / Mythology",
            "language": "Telugu",
            "duration": "2h 38m",
            "release_date": "2026-11-12",
            "rating": 8.9,
            "section": "Trending",
            "trailer_url": "https://www.youtube.com/results?search_query=Vrushakarma+Telugu+trailer",
            "poster": build_poster_svg("Vrushakarma", "TELUGU • ACTION MYTHOLOGY", "#2b0909", "#111827", "#f97316", "TRENDING NOW"),
        },
        {
            "movie_id": "MOV-002",
            "title": "Idupu Kayitham",
            "description": "A heartwarming and hilarious Telugu family entertainer about a small-town tailor whose quirky invention turns his entire neighborhood upside down.",
            "genre": "Comedy / Family",
            "language": "Telugu",
            "duration": "2h 18m",
            "release_date": "2026-11-27",
            "rating": 8.5,
            "section": "Trending",
            "trailer_url": "https://www.youtube.com/results?search_query=Idupu+Kayitham+Telugu+trailer",
            "poster": build_poster_svg("Idupu Kayitham", "TELUGU • FAMILY COMEDY", "#0f2942", "#090d16", "#38bdf8", "FAMILY HIT"),
        },
        {
            "movie_id": "MOV-003",
            "title": "Aakasamlo Oka Tara",
            "description": "A visually poetic Telugu sci-fi drama following a young astronomer from coastal Andhra chasing a mysterious celestial signal across the night sky.",
            "genre": "Sci-Fi / Drama",
            "language": "Telugu",
            "duration": "2h 25m",
            "release_date": "2026-12-04",
            "rating": 9.1,
            "section": "Latest",
            "trailer_url": "https://www.youtube.com/results?search_query=Aakasamlo+Oka+Tara+trailer",
            "poster": build_poster_svg("Aakasamlo Oka Tara", "TELUGU • SCI-FI DRAMA", "#1e1b4b", "#09090b", "#a78bfa", "LATEST RELEASE"),
        },
        {
            "movie_id": "MOV-004",
            "title": "Alias Rukmini",
            "description": "A gripping Telugu neo-noir mystery thriller where an investigative journalist uncovers dual identities hidden beneath a quiet riverside town.",
            "genre": "Thriller / Mystery",
            "language": "Telugu",
            "duration": "2h 12m",
            "release_date": "2026-11-20",
            "rating": 8.7,
            "section": "Recommended",
            "trailer_url": "https://www.youtube.com/results?search_query=Alias+Rukmini+Telugu+trailer",
            "poster": build_poster_svg("Alias Rukmini", "TELUGU • MYSTERY THRILLER", "#162623", "#0b0f17", "#2dd4bf", "CRITICS PICK"),
        },
        {
            "movie_id": "MOV-005",
            "title": "Avengers: Doomsday",
            "description": "Earth's mightiest heroes unite across fractured timelines to confront Doctor Doom in a colossal multiverse showdown. Available in Telugu-dubbed IMAX & 3D.",
            "genre": "Action / Sci-Fi",
            "language": "Telugu (Dubbed)",
            "duration": "2h 55m",
            "release_date": "2026-12-11",
            "rating": 9.3,
            "section": "Trending",
            "trailer_url": "https://www.youtube.com/results?search_query=Avengers+Doomsday+trailer",
            "poster": build_poster_svg("Avengers: Doomsday", "TELUGU DUBBED • IMAX 3D", "#062c1e", "#090d16", "#22c55e", "BLOCKBUSTER"),
        },
        {
            "movie_id": "MOV-006",
            "title": "Ramayana",
            "description": "A grand cinematic retelling of India's timeless epic brought to life with breathtaking visual scale and soul-stirring music, presented in Telugu-dubbed Dolby Atmos.",
            "genre": "Epic / Mythology",
            "language": "Telugu (Dubbed)",
            "duration": "3h 05m",
            "release_date": "2026-12-14",
            "rating": 9.5,
            "section": "Recommended",
            "trailer_url": "https://www.youtube.com/results?search_query=Ramayana+movie+trailer",
            "poster": build_poster_svg("Ramayana", "TELUGU DUBBED • EPIC SAGA", "#422006", "#0c0a09", "#facc15", "MEGA EPIC"),
        },
    ]
    for m in movies:
        store.put_item("movies", m, pk_fields=("movie_id",))

    # 3. Seed Theatres & Screens
    theatres = [
        {"theatre_id": "THT-001", "name": "AMB Cinemas", "city": "Hyderabad", "address": "Gachibowli, Kondapur Main Rd, Hyderabad"},
        {"theatre_id": "THT-002", "name": "Prasads Multiplex", "city": "Hyderabad", "address": "NTR Marg, Necklace Road, Hyderabad"},
        {"theatre_id": "THT-003", "name": "Trendset Mall Cinemas", "city": "Vijayawada", "address": "MG Road, Benz Circle, Vijayawada"},
        {"theatre_id": "THT-004", "name": "INOX Varun Beach", "city": "Visakhapatnam", "address": "Beach Road, Pandurangapuram, Visakhapatnam"},
        {"theatre_id": "THT-005", "name": "PVR Orion Mall", "city": "Bengaluru", "address": "Brigade Gateway, Rajajinagar, Bengaluru"},
        {"theatre_id": "THT-006", "name": "Sathyam Cinemas", "city": "Chennai", "address": "Thiru Vi Ka Road, Royapettah, Chennai"},
    ]
    screens = []
    for idx, t in enumerate(theatres, start=1):
        store.put_item("theatres", t, pk_fields=("theatre_id",))
        screens.append({
            "screen_id": f"SCR-{idx:03d}A",
            "theatre_id": t["theatre_id"],
            "name": "Screen 1 (Dolby Atmos)",
            "total_seats": 60,
        })
        screens.append({
            "screen_id": f"SCR-{idx:03d}B",
            "theatre_id": t["theatre_id"],
            "name": "Screen 2 (Laser 4K)",
            "total_seats": 60,
        })
    for sc in screens:
        store.put_item("screens", sc, pk_fields=("screen_id",))

    # 4. Seed Shows across today & tomorrow
    today = datetime.now().strftime("%Y-%m-%d")
    tomorrow = (datetime.now() + timedelta(days=1)).strftime("%Y-%m-%d")

    show_specs = [
        ("MOV-001", "THT-001", "SCR-001A", today, "06:30 PM", 180, 260, 380),
        ("MOV-001", "THT-002", "SCR-002A", tomorrow, "02:15 PM", 150, 220, 320),
        ("MOV-001", "THT-003", "SCR-003A", today, "07:00 PM", 150, 210, 300),
        ("MOV-002", "THT-001", "SCR-001B", tomorrow, "11:00 AM", 150, 220, 310),
        ("MOV-002", "THT-003", "SCR-003B", today, "06:15 PM", 140, 200, 280),
        ("MOV-003", "THT-002", "SCR-002B", tomorrow, "06:45 PM", 160, 240, 340),
        ("MOV-003", "THT-004", "SCR-004A", today, "09:15 PM", 150, 210, 295),
        ("MOV-004", "THT-001", "SCR-001A", tomorrow, "09:30 PM", 170, 250, 350),
        ("MOV-004", "THT-004", "SCR-004B", tomorrow, "02:30 PM", 140, 200, 275),
        ("MOV-005", "THT-001", "SCR-001A", tomorrow, "10:30 AM", 220, 320, 460),
        ("MOV-005", "THT-002", "SCR-002A", today, "09:45 PM", 200, 290, 420),
        ("MOV-005", "THT-005", "SCR-005A", tomorrow, "06:30 PM", 240, 340, 480),
        ("MOV-006", "THT-001", "SCR-001B", tomorrow, "03:00 PM", 200, 290, 430),
        ("MOV-006", "THT-003", "SCR-003A", tomorrow, "06:00 PM", 180, 260, 380),
        ("MOV-006", "THT-006", "SCR-006A", tomorrow, "07:15 PM", 190, 270, 390),
    ]
    for i, (mid, tid, scid, sdate, stime, ps, pg, pp) in enumerate(show_specs, start=1):
        show_item = {
            "show_id": f"SHW-{i:03d}",
            "movie_id": mid,
            "theatre_id": tid,
            "screen_id": scid,
            "show_date": sdate,
            "show_time": stime,
            "prices": {"Silver": ps, "Gold": pg, "Platinum": pp},
        }
        store.put_item("shows", show_item, pk_fields=("show_id",))
        generate_seats_for_show(show_item, prebook_sample=(i % 2 == 1))


# ---------------------------------------------------------------------------
# Auth & RBAC Decorators + Helpers
# ---------------------------------------------------------------------------
def get_user_by_email(email: str):
    email_l = email.strip().lower()
    for u in store.scan("users"):
        if u.get("email", "").lower() == email_l:
            return u
    return None


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not session.get("user_id"):
            flash("Please log in to continue.", "warning")
            return redirect(url_for("login", next=request.path))
        return fn(*args, **kwargs)
    return wrapper


def admin_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not session.get("user_id") or session.get("role") != "admin":
            flash("Administrator access required.", "danger")
            return redirect(url_for("admin_login"))
        return fn(*args, **kwargs)
    return wrapper


def parse_show_datetime(show_date: str, show_time: str) -> datetime:
    for fmt in ("%Y-%m-%d %I:%M %p", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(f"{show_date} {show_time}", fmt)
        except ValueError:
            continue
    return datetime.now() + timedelta(hours=4)


def can_cancel_booking(booking: dict) -> tuple:
    if booking.get("status") != "CONFIRMED":
        return False, "Booking is already cancelled."
    dt = parse_show_datetime(booking.get("show_date", ""), booking.get("show_time", ""))
    diff_hours = (dt - datetime.now()).total_seconds() / 3600.0
    if diff_hours < CANCELLATION_CUTOFF_HOURS:
        return False, f"Cancellations are allowed only up to {CANCELLATION_CUTOFF_HOURS} hours before showtime."
    return True, "Eligible for cancellation."


@app.context_processor
def inject_globals():
    return {
        "cities": CITIES,
        "selected_city": session.get("selected_city", "All Cities"),
        "current_user": {
            "user_id": session.get("user_id"),
            "name": session.get("user_name"),
            "email": session.get("user_email"),
            "role": session.get("role"),
        } if session.get("user_id") else None,
        "use_aws": USE_AWS,
    }


# ---------------------------------------------------------------------------
# User Routes: Home, Movie Details, Theatres, Seats, Checkout, Ticket, History
# ---------------------------------------------------------------------------
@app.route("/")
def home():
    movies = store.scan("movies")
    shows = store.scan("shows")
    theatres = {t["theatre_id"]: t for t in store.scan("theatres")}

    query = request.args.get("q", "").strip().lower()
    lang_filter = request.args.get("language", "All").strip()
    genre_filter = request.args.get("genre", "All").strip()
    city = request.args.get("city", session.get("selected_city", "All Cities")).strip()
    if request.args.get("city"):
        session["selected_city"] = city

    # Filter movies playing in selected city if not "All Cities"
    if city and city != "All Cities":
        movie_ids_in_city = {
            s["movie_id"]
            for s in shows
            if theatres.get(s["theatre_id"], {}).get("city") == city
        }
        city_movies = [m for m in movies if m["movie_id"] in movie_ids_in_city]
    else:
        city_movies = movies

    all_languages = sorted({m.get("language", "") for m in movies if m.get("language")})
    all_genres = sorted({
        g.strip()
        for m in movies
        for g in m.get("genre", "").split("/")
        if g.strip()
    })

    filtered = []
    for m in city_movies:
        if query and query not in m.get("title", "").lower() and query not in m.get("genre", "").lower():
            continue
        if lang_filter != "All" and m.get("language") != lang_filter:
            continue
        if genre_filter != "All" and genre_filter.lower() not in m.get("genre", "").lower():
            continue
        filtered.append(m)

    trending = [m for m in filtered if m.get("section") == "Trending"]
    latest = [m for m in filtered if m.get("section") == "Latest"]
    recommended = [m for m in filtered if m.get("section") == "Recommended"]

    return render_template(
        "index.html",
        movies=filtered,
        trending=trending,
        latest=latest,
        recommended=recommended,
        languages=all_languages,
        genres=all_genres,
        query=request.args.get("q", ""),
        lang_filter=lang_filter,
        genre_filter=genre_filter,
        active_city=city,
    )


@app.route("/set-city", methods=["POST"])
def set_city():
    city = request.form.get("city", "All Cities")
    session["selected_city"] = city
    return redirect(request.referrer or url_for("home"))


@app.route("/movie/<movie_id>")
def movie_detail(movie_id):
    movie = store.get_item("movies", {"movie_id": movie_id})
    if not movie:
        flash("Movie not found.", "danger")
        return redirect(url_for("home"))
    shows = [s for s in store.scan("shows") if s.get("movie_id") == movie_id]
    return render_template("movie_detail.html", movie=movie, show_count=len(shows))


@app.route("/movie/<movie_id>/theatres")
def select_theatre(movie_id):
    movie = store.get_item("movies", {"movie_id": movie_id})
    if not movie:
        flash("Movie not found.", "danger")
        return redirect(url_for("home"))

    city = request.args.get("city", session.get("selected_city", "All Cities"))
    if request.args.get("city"):
        session["selected_city"] = city

    all_theatres = {t["theatre_id"]: t for t in store.scan("theatres")}
    all_screens = {sc["screen_id"]: sc for sc in store.scan("screens")}
    shows = [s for s in store.scan("shows") if s.get("movie_id") == movie_id]

    grouped = {}
    for sh in shows:
        t = all_theatres.get(sh["theatre_id"])
        if not t:
            continue
        if city != "All Cities" and t.get("city") != city:
            continue
        tid = t["theatre_id"]
        if tid not in grouped:
            grouped[tid] = {"theatre": t, "shows": []}
        sc = all_screens.get(sh["screen_id"], {"name": "Main Screen"})
        enriched = dict(sh)
        enriched["screen_name"] = sc.get("name", "Screen 1")
        grouped[tid]["shows"].append(enriched)

    for entry in grouped.values():
        entry["shows"].sort(key=lambda x: (x.get("show_date", ""), x.get("show_time", "")))

    return render_template(
        "theatres.html",
        movie=movie,
        theatre_groups=list(grouped.values()),
        active_city=city,
    )


@app.route("/show/<show_id>/seats")
def select_seats(show_id):
    show = store.get_item("shows", {"show_id": show_id})
    if not show:
        flash("Showtime not found.", "danger")
        return redirect(url_for("home"))
    movie = store.get_item("movies", {"movie_id": show["movie_id"]})
    theatre = store.get_item("theatres", {"theatre_id": show["theatre_id"]})
    screen = store.get_item("screens", {"screen_id": show["screen_id"]})
    seats = store.query_seats_for_show(show_id)
    if not seats:
        generate_seats_for_show(show, prebook_sample=False)
        seats = store.query_seats_for_show(show_id)

    rows = {}
    for s in seats:
        rows.setdefault(s["row_label"], []).append(s)

    return render_template(
        "seats.html",
        show=show,
        movie=movie,
        theatre=theatre,
        screen=screen,
        rows=rows,
        row_order=[r[0] for r in SEAT_ROWS],
        convenience_fee=CONVENIENCE_FEE_PER_TICKET,
    )


@app.route("/api/shows/<show_id>/seats")
def api_show_seats(show_id):
    seats = store.query_seats_for_show(show_id)
    return jsonify({"show_id": show_id, "seats": seats})


@app.route("/booking/checkout", methods=["GET", "POST"])
@login_required
def checkout():
    if request.method == "POST":
        show_id = request.form.get("show_id", "")
        seat_csv = request.form.get("selected_seats", "")
        seat_ids = [s.strip() for s in seat_csv.split(",") if s.strip()]
        session["pending_checkout"] = {"show_id": show_id, "seat_ids": seat_ids}
    else:
        pending = session.get("pending_checkout") or {}
        show_id = pending.get("show_id", "")
        seat_ids = pending.get("seat_ids", [])

    if not show_id or not seat_ids:
        flash("Please select at least one seat before proceeding to checkout.", "warning")
        return redirect(url_for("home"))

    show = store.get_item("shows", {"show_id": show_id})
    if not show:
        flash("Selected show no longer exists.", "danger")
        return redirect(url_for("home"))

    movie = store.get_item("movies", {"movie_id": show["movie_id"]})
    theatre = store.get_item("theatres", {"theatre_id": show["theatre_id"]})
    screen = store.get_item("screens", {"screen_id": show["screen_id"]})
    all_seats = {s["seat_id"]: s for s in store.query_seats_for_show(show_id)}

    selected_seat_objs = []
    for sid in seat_ids:
        s = all_seats.get(sid)
        if not s or s.get("status") != "AVAILABLE":
            flash(f"Seat {sid} is no longer available. Please choose again.", "danger")
            return redirect(url_for("select_seats", show_id=show_id))
        selected_seat_objs.append(s)

    subtotal = sum(float(s["price"]) for s in selected_seat_objs)
    convenience_fee = round(CONVENIENCE_FEE_PER_TICKET * len(selected_seat_objs), 2)
    total_amount = round(subtotal + convenience_fee, 2)

    return render_template(
        "payment.html",
        show=show,
        movie=movie,
        theatre=theatre,
        screen=screen,
        selected_seats=selected_seat_objs,
        seat_csv=",".join(seat_ids),
        subtotal=subtotal,
        convenience_fee=convenience_fee,
        total_amount=total_amount,
    )


@app.route("/booking/confirm", methods=["POST"])
@login_required
def confirm_booking():
    show_id = request.form.get("show_id", "")
    seat_csv = request.form.get("selected_seats", "")
    demo_method = request.form.get("demo_method", "Demo UPI")
    seat_ids = [s.strip() for s in seat_csv.split(",") if s.strip()]

    if not show_id or not seat_ids:
        flash("Invalid booking request.", "danger")
        return redirect(url_for("home"))

    show = store.get_item("shows", {"show_id": show_id})
    if not show:
        flash("Show not found.", "danger")
        return redirect(url_for("home"))

    movie = store.get_item("movies", {"movie_id": show["movie_id"]})
    theatre = store.get_item("theatres", {"theatre_id": show["theatre_id"]})
    screen = store.get_item("screens", {"screen_id": show["screen_id"]})
    seat_map = {s["seat_id"]: s for s in store.query_seats_for_show(show_id)}

    selected_objs = [seat_map[sid] for sid in seat_ids if sid in seat_map]
    if len(selected_objs) != len(seat_ids):
        flash("Invalid seat IDs submitted.", "danger")
        return redirect(url_for("select_seats", show_id=show_id))

    subtotal = sum(float(s["price"]) for s in selected_objs)
    convenience_fee = round(CONVENIENCE_FEE_PER_TICKET * len(selected_objs), 2)
    total_amount = round(subtotal + convenience_fee, 2)

    booking_id = f"MM-{datetime.now().strftime('%Y')}-{''.join(random.choices(string.ascii_uppercase + string.digits, k=6))}"
    payment_id = f"PAY-{uuid.uuid4().hex[:10].upper()}"
    now_iso = datetime.now().isoformat()

    qr_payload = json.dumps({
        "booking_id": booking_id,
        "movie": movie["title"],
        "theatre": theatre["name"],
        "date": show["show_date"],
        "time": show["show_time"],
        "seats": seat_ids,
        "amount": total_amount,
    })

    booking_item = {
        "booking_id": booking_id,
        "user_id": session["user_id"],
        "user_name": session.get("user_name", "Guest"),
        "user_email": session.get("user_email", ""),
        "show_id": show_id,
        "movie_id": movie["movie_id"],
        "movie_title": movie["title"],
        "theatre_id": theatre["theatre_id"],
        "theatre_name": theatre["name"],
        "theatre_city": theatre["city"],
        "screen_name": screen.get("name", "Screen 1") if screen else "Screen 1",
        "show_date": show["show_date"],
        "show_time": show["show_time"],
        "seats": seat_ids,
        "subtotal": subtotal,
        "convenience_fee": convenience_fee,
        "total_amount": total_amount,
        "status": "CONFIRMED",
        "payment_id": payment_id,
        "payment_mode": f"{demo_method} (DEMO)",
        "qr_payload": qr_payload,
        "created_at": now_iso,
    }
    booking_seat_items = [
        {
            "booking_id": booking_id,
            "seat_id": s["seat_id"],
            "show_id": show_id,
            "category": s["category"],
            "price": float(s["price"]),
        }
        for s in selected_objs
    ]
    payment_item = {
        "payment_id": payment_id,
        "booking_id": booking_id,
        "user_id": session["user_id"],
        "amount": total_amount,
        "method": demo_method,
        "mode": "TEST_DEMO_ONLY",
        "status": "DEMO_SUCCESS",
        "created_at": now_iso,
    }

    ok, err = store.atomic_book_seats(show_id, seat_ids, booking_item, booking_seat_items, payment_item)
    if not ok:
        flash(err or "Could not complete booking.", "danger")
        return redirect(url_for("select_seats", show_id=show_id))

    session.pop("pending_checkout", None)

    store.send_sns_notification(
        subject=f"Movie Magic Ticket Confirmed: {booking_id}",
        message=(
            f"Hi {session.get('user_name')}, your booking {booking_id} for {movie['title']} "
            f"at {theatre['name']} on {show['show_date']} {show['show_time']} "
            f"(Seats: {', '.join(seat_ids)}) is CONFIRMED. Total: INR {total_amount:.2f} [Demo Mode]."
        ),
    )

    flash(f"Booking {booking_id} confirmed! Enjoy your movie.", "success")
    return redirect(url_for("view_ticket", booking_id=booking_id))


@app.route("/ticket/<booking_id>")
@login_required
def view_ticket(booking_id):
    booking = store.get_item("bookings", {"booking_id": booking_id})
    if not booking:
        flash("Ticket not found.", "danger")
        return redirect(url_for("my_bookings"))
    if booking["user_id"] != session["user_id"] and session.get("role") != "admin":
        flash("You do not have permission to view this ticket.", "danger")
        return redirect(url_for("my_bookings"))

    movie = store.get_item("movies", {"movie_id": booking["movie_id"]})
    qr_svg = MiniQR.make_svg(booking.get("qr_payload", booking_id), box_size=5)
    cancellable, cancel_reason = can_cancel_booking(booking)
    return render_template(
        "ticket.html",
        booking=booking,
        movie=movie,
        qr_svg=qr_svg,
        cancellable=cancellable,
        cancel_reason=cancel_reason,
    )


@app.route("/my-bookings")
@login_required
def my_bookings():
    all_bookings = [
        b for b in store.scan("bookings")
        if b.get("user_id") == session["user_id"]
    ]
    all_bookings.sort(key=lambda x: x.get("created_at", ""), reverse=True)

    now = datetime.now()
    upcoming, previous = [], []
    for b in all_bookings:
        dt = parse_show_datetime(b.get("show_date", ""), b.get("show_time", ""))
        cancellable, cancel_reason = can_cancel_booking(b)
        b_copy = dict(b)
        b_copy["cancellable"] = cancellable
        b_copy["cancel_reason"] = cancel_reason
        if dt >= now and b.get("status") == "CONFIRMED":
            upcoming.append(b_copy)
        else:
            previous.append(b_copy)

    return render_template("my_bookings.html", upcoming=upcoming, previous=previous)


@app.route("/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_booking(booking_id):
    booking = store.get_item("bookings", {"booking_id": booking_id})
    if not booking:
        flash("Booking not found.", "danger")
        return redirect(url_for("my_bookings"))
    if booking["user_id"] != session["user_id"] and session.get("role") != "admin":
        flash("Unauthorized action.", "danger")
        return redirect(url_for("my_bookings"))

    ok, reason = can_cancel_booking(booking)
    if not ok:
        flash(reason, "warning")
        return redirect(url_for("my_bookings"))

    store.cancel_booking_atomic(booking_id, booking["show_id"], booking.get("seats", []))
    store.send_sns_notification(
        subject=f"Movie Magic Booking Cancelled: {booking_id}",
        message=(
            f"Booking {booking_id} for {booking['movie_title']} on {booking['show_date']} "
            f"has been cancelled. Seats {', '.join(booking.get('seats', []))} are released."
        ),
    )
    flash(f"Booking {booking_id} cancelled and seats released.", "info")
    return redirect(url_for("my_bookings"))


# ---------------------------------------------------------------------------
# User Authentication & Profile Routes
# ---------------------------------------------------------------------------
@app.route("/signup", methods=["GET", "POST"])
def signup():
    if request.method == "POST":
        name = request.form.get("name", "").strip()
        email = request.form.get("email", "").strip().lower()
        phone = request.form.get("phone", "").strip()
        city = request.form.get("city", "Hyderabad").strip()
        password = request.form.get("password", "")

        if not name or not email or len(password) < 6:
            flash("Please provide name, valid email, and a password (min 6 chars).", "danger")
            return render_template("auth.html", mode="signup")

        if get_user_by_email(email):
            flash("An account with this email already exists. Please log in.", "warning")
            return redirect(url_for("login"))

        user_item = {
            "user_id": f"USR-{uuid.uuid4().hex[:8].upper()}",
            "name": name,
            "email": email,
            "phone": phone,
            "city": city,
            "role": "user",
            "password_hash": generate_password_hash(password),
            "created_at": datetime.now().isoformat(),
        }
        store.put_item("users", user_item, pk_fields=("user_id",))
        store.send_sns_notification(
            subject="Welcome to Movie Magic!",
            message=f"New user registered: {name} ({email}) in {city}.",
        )
        flash("Account created successfully! Please log in.", "success")
        return redirect(url_for("login"))

    return render_template("auth.html", mode="signup")


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        user = get_user_by_email(email)
        if not user or not check_password_hash(user["password_hash"], password):
            flash("Invalid email or password.", "danger")
            return render_template("auth.html", mode="login")

        session["user_id"] = user["user_id"]
        session["user_name"] = user["name"]
        session["user_email"] = user["email"]
        session["role"] = user.get("role", "user")
        session["selected_city"] = user.get("city", "All Cities")
        flash(f"Welcome back, {user['name']}!", "success")
        next_url = request.args.get("next")
        return redirect(next_url or url_for("home"))

    return render_template("auth.html", mode="login")


@app.route("/forgot-password", methods=["GET", "POST"])
def forgot_password():
    demo_code = None
    step = "request"
    email_prefill = ""

    if request.method == "POST":
        action = request.form.get("action", "send_code")
        email = request.form.get("email", "").strip().lower()
        email_prefill = email
        user = get_user_by_email(email)

        if action == "send_code":
            if not user:
                flash("No account found with that email.", "danger")
            else:
                code = "".join(random.choices(string.digits, k=6))
                session["reset_otp"] = {"email": email, "code": code}
                store.send_sns_notification(
                    subject="Movie Magic Password Reset Code",
                    message=f"Your password reset verification code is {code}.",
                )
                demo_code = code
                step = "reset"
                flash("Reset verification code dispatched via Amazon SNS (shown below for demo).", "info")
        elif action == "reset_password":
            otp_info = session.get("reset_otp") or {}
            submitted_code = request.form.get("code", "").strip()
            new_pw = request.form.get("new_password", "")
            if otp_info.get("email") != email or otp_info.get("code") != submitted_code:
                flash("Invalid verification code.", "danger")
                step = "reset"
            elif len(new_pw) < 6:
                flash("New password must be at least 6 characters.", "danger")
                step = "reset"
            elif user:
                user["password_hash"] = generate_password_hash(new_pw)
                store.put_item("users", user, pk_fields=("user_id",))
                session.pop("reset_otp", None)
                flash("Password updated successfully! Please log in.", "success")
                return redirect(url_for("login"))

    return render_template("auth.html", mode="forgot", step=step, demo_code=demo_code, email_prefill=email_prefill)


@app.route("/profile", methods=["GET", "POST"])
@login_required
def profile():
    user = store.get_item("users", {"user_id": session["user_id"]})
    if not user:
        return redirect(url_for("logout"))
    if request.method == "POST":
        user["name"] = request.form.get("name", user["name"]).strip()
        user["phone"] = request.form.get("phone", user.get("phone", "")).strip()
        user["city"] = request.form.get("city", user.get("city", "Hyderabad")).strip()
        store.put_item("users", user, pk_fields=("user_id",))
        session["user_name"] = user["name"]
        session["selected_city"] = user["city"]
        flash("Profile updated successfully!", "success")
    return render_template("auth.html", mode="profile", user=user)


@app.route("/logout")
def logout():
    session.clear()
    flash("You have been logged out.", "info")
    return redirect(url_for("home"))


# ---------------------------------------------------------------------------
# Admin Portal Routes (Strict RBAC)
# ---------------------------------------------------------------------------
@app.route("/admin/login", methods=["GET", "POST"])
def admin_login():
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        user = get_user_by_email(email)
        if not user or user.get("role") != "admin" or not check_password_hash(user["password_hash"], password):
            flash("Invalid administrator credentials.", "danger")
            return render_template("admin_login.html")

        session["user_id"] = user["user_id"]
        session["user_name"] = user["name"]
        session["user_email"] = user["email"]
        session["role"] = "admin"
        flash("Signed in to Movie Magic Admin Portal.", "success")
        return redirect(url_for("admin_dashboard"))
    return render_template("admin_login.html")


@app.route("/admin")
@admin_required
def admin_dashboard():
    movies = store.scan("movies")
    theatres = store.scan("theatres")
    screens = store.scan("screens")
    shows = store.scan("shows")
    users = store.scan("users")
    bookings = store.scan("bookings")
    payments = store.scan("payments")

    confirmed = [b for b in bookings if b.get("status") == "CONFIRMED"]
    total_revenue = sum(float(b.get("total_amount", 0)) for b in confirmed)
    total_tickets = sum(len(b.get("seats", [])) for b in confirmed)

    movie_map = {m["movie_id"]: m for m in movies}
    theatre_map = {t["theatre_id"]: t for t in theatres}
    screen_map = {sc["screen_id"]: sc for sc in screens}

    enriched_shows = []
    for sh in shows:
        s_copy = dict(sh)
        s_copy["movie_title"] = movie_map.get(sh["movie_id"], {}).get("title", sh["movie_id"])
        s_copy["theatre_name"] = theatre_map.get(sh["theatre_id"], {}).get("name", sh["theatre_id"])
        s_copy["screen_name"] = screen_map.get(sh["screen_id"], {}).get("name", sh["screen_id"])
        seats = store.query_seats_for_show(sh["show_id"])
        s_copy["available_count"] = sum(1 for s in seats if s["status"] == "AVAILABLE")
        s_copy["booked_count"] = sum(1 for s in seats if s["status"] == "BOOKED")
        s_copy["blocked_count"] = sum(1 for s in seats if s["status"] == "BLOCKED")
        s_copy["seats"] = seats
        enriched_shows.append(s_copy)

    bookings.sort(key=lambda b: b.get("created_at", ""), reverse=True)

    return render_template(
        "admin_dashboard.html",
        movies=movies,
        theatres=theatres,
        screens=screens,
        shows=enriched_shows,
        users=users,
        bookings=bookings,
        payments=payments,
        stats={
            "total_movies": len(movies),
            "total_theatres": len(theatres),
            "total_shows": len(shows),
            "total_users": len(users),
            "total_bookings": len(bookings),
            "confirmed_bookings": len(confirmed),
            "total_tickets": total_tickets,
            "total_revenue": total_revenue,
        },
        sns_logs=store.sns_logs,
        aws_info=store.aws_identity_summary(),
        tables=TABLES,
    )


@app.route("/admin/movies/save", methods=["POST"])
@admin_required
def admin_save_movie():
    movie_id = request.form.get("movie_id", "").strip() or f"MOV-{uuid.uuid4().hex[:6].upper()}"
    existing = store.get_item("movies", {"movie_id": movie_id})

    title = request.form.get("title", "").strip()
    description = request.form.get("description", "").strip()
    genre = request.form.get("genre", "Drama").strip()
    language = request.form.get("language", "Telugu").strip()
    duration = request.form.get("duration", "2h 20m").strip()
    release_date = request.form.get("release_date", datetime.now().strftime("%Y-%m-%d")).strip()
    section = request.form.get("section", "Latest").strip()
    trailer_url = request.form.get("trailer_url", "").strip()
    poster_url = request.form.get("poster_url", "").strip()

    try:
        rating = float(request.form.get("rating", 8.5))
    except ValueError:
        rating = 8.5

    # Handle uploaded poster image without static/ folder (encode as base64 Data URI)
    poster_file = request.files.get("poster_file")
    if poster_file and poster_file.filename:
        mime = poster_file.mimetype or "image/png"
        if mime.startswith("image/"):
            raw = poster_file.read()
            b64 = base64.b64encode(raw).decode("ascii")
            poster_value = f"data:{mime};base64,{b64}"
        else:
            flash("Invalid image file format.", "warning")
            return redirect(url_for("admin_dashboard"))
    elif poster_url:
        poster_value = poster_url
    elif existing:
        poster_value = existing.get("poster")
    else:
        poster_value = build_poster_svg(title or "New Movie", f"{language.upper()} • {genre.upper()}", "#1e293b", "#090d16", "#f43f5e", section.upper())

    movie_item = {
        "movie_id": movie_id,
        "title": title,
        "description": description,
        "genre": genre,
        "language": language,
        "duration": duration,
        "release_date": release_date,
        "rating": rating,
        "section": section,
        "trailer_url": trailer_url,
        "poster": poster_value,
    }
    store.put_item("movies", movie_item, pk_fields=("movie_id",))
    flash(f"Movie '{title}' saved successfully!", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/movies/<movie_id>/delete", methods=["POST"])
@admin_required
def admin_delete_movie(movie_id):
    store.delete_item("movies", {"movie_id": movie_id})
    flash(f"Movie {movie_id} deleted.", "info")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/theatres/add", methods=["POST"])
@admin_required
def admin_add_theatre():
    name = request.form.get("name", "").strip()
    city = request.form.get("city", "Hyderabad").strip()
    address = request.form.get("address", "").strip()
    screen_name = request.form.get("screen_name", "Screen 1 (Dolby Atmos)").strip()

    if not name:
        flash("Theatre name is required.", "danger")
        return redirect(url_for("admin_dashboard"))

    tid = f"THT-{uuid.uuid4().hex[:6].upper()}"
    scid = f"SCR-{uuid.uuid4().hex[:6].upper()}"
    store.put_item("theatres", {"theatre_id": tid, "name": name, "city": city, "address": address}, pk_fields=("theatre_id",))
    store.put_item("screens", {"screen_id": scid, "theatre_id": tid, "name": screen_name, "total_seats": 60}, pk_fields=("screen_id",))
    flash(f"Added theatre '{name}' ({city}) with {screen_name}.", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/shows/add", methods=["POST"])
@admin_required
def admin_add_show():
    movie_id = request.form.get("movie_id", "")
    theatre_id = request.form.get("theatre_id", "")
    show_date = request.form.get("show_date", datetime.now().strftime("%Y-%m-%d"))
    show_time = request.form.get("show_time", "06:30 PM").strip()
    p_silver = float(request.form.get("price_silver", 160))
    p_gold = float(request.form.get("price_gold", 240))
    p_plat = float(request.form.get("price_platinum", 350))

    screens = [sc for sc in store.scan("screens") if sc.get("theatre_id") == theatre_id]
    screen_id = request.form.get("screen_id") or (screens[0]["screen_id"] if screens else f"SCR-{uuid.uuid4().hex[:5]}")
    if not screens:
        store.put_item("screens", {"screen_id": screen_id, "theatre_id": theatre_id, "name": "Screen 1", "total_seats": 60}, pk_fields=("screen_id",))

    show_id = f"SHW-{uuid.uuid4().hex[:6].upper()}"
    show_item = {
        "show_id": show_id,
        "movie_id": movie_id,
        "theatre_id": theatre_id,
        "screen_id": screen_id,
        "show_date": show_date,
        "show_time": show_time,
        "prices": {"Silver": p_silver, "Gold": p_gold, "Platinum": p_plat},
    }
    store.put_item("shows", show_item, pk_fields=("show_id",))
    generate_seats_for_show(show_item, prebook_sample=False)
    flash(f"Showtime {show_id} created with 60 Silver/Gold/Platinum seats.", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/shows/<show_id>/prices", methods=["POST"])
@admin_required
def admin_update_prices(show_id):
    show = store.get_item("shows", {"show_id": show_id})
    if not show:
        flash("Show not found.", "danger")
        return redirect(url_for("admin_dashboard"))
    p_silver = float(request.form.get("price_silver", 160))
    p_gold = float(request.form.get("price_gold", 240))
    p_plat = float(request.form.get("price_platinum", 350))
    show["prices"] = {"Silver": p_silver, "Gold": p_gold, "Platinum": p_plat}
    store.put_item("shows", show, pk_fields=("show_id",))

    for s in store.query_seats_for_show(show_id):
        if s["status"] == "AVAILABLE":
            s["price"] = float(show["prices"][s["category"]])
            store.put_item("seats", s, pk_fields=("show_id", "seat_id"))

    flash(f"Updated ticket prices for show {show_id}.", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/shows/<show_id>/seats/toggle", methods=["POST"])
@admin_required
def admin_toggle_seat(show_id):
    seat_id = request.form.get("seat_id", "").strip().upper()
    action = request.form.get("action", "toggle")
    seat = store.get_item("seats", {"show_id": show_id, "seat_id": seat_id})
    if not seat:
        flash(f"Seat {seat_id} not found for show {show_id}.", "danger")
        return redirect(url_for("admin_dashboard"))

    if action == "release":
        seat["status"] = "AVAILABLE"
        seat.pop("booking_id", None)
        seat.pop("booked_by", None)
    else:
        if seat["status"] == "AVAILABLE":
            seat["status"] = "BLOCKED"
        elif seat["status"] == "BLOCKED":
            seat["status"] = "AVAILABLE"
    store.put_item("seats", seat, pk_fields=("show_id", "seat_id"))
    flash(f"Updated seat {seat_id} in show {show_id} -> {seat['status']}.", "info")
    return redirect(url_for("admin_dashboard"))


# ---------------------------------------------------------------------------
# EC2 Health Check Endpoint
# ---------------------------------------------------------------------------
@app.route("/health")
def health():
    return jsonify({
        "status": "healthy",
        "service": "Movie Magic",
        "backend_mode": "aws-dynamodb" if USE_AWS else "local-json-demo",
        "tables_configured": list(TABLES.values()),
        "timestamp": datetime.now().isoformat(),
    })


# Initialize seed data on module load (works for both `python app.py` and `gunicorn app:app`)
seed_initial_data()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    debug_mode = os.environ.get("FLASK_DEBUG", "true").lower() in ("1", "true")
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
