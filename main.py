import json
import os
import sys
import subprocess
import tempfile
import time
import shutil
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from uuid import uuid4

import requests
from fastapi import FastAPI, UploadFile, Form, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel
import re
import csv

try:
    from confluent_kafka import Consumer, OFFSET_BEGINNING, TopicPartition
except Exception:  # pragma: no cover - optional dependency warning
    Consumer = OFFSET_BEGINNING = TopicPartition = None

BASE_DIR = Path(__file__).resolve().parent

# Map profile names to their cleanser scripts and .env locations
PROFILE_ENV_MAP = {
    "Airline": BASE_DIR / "Airline" / ".env",
    "Airport": BASE_DIR / "Airport" / ".env",
    "Flight": BASE_DIR / "Flight" / ".env",
    "Passenger": BASE_DIR / "Passenger" / ".env",
    "Date": BASE_DIR / "Date" / ".env",
    "Fact": BASE_DIR / "Fact Table" / ".env",
}

# Map profile names to the cleaner output CSV to load
CLEAN_OUTPUT_MAP = {
    "Airline": BASE_DIR / "Airline" / "dim_airline_clean.csv",
    "Airport": BASE_DIR / "Airport" / "dim_airports_clean.csv",
    "Flight": BASE_DIR / "Flight" / "flights_cleaned.csv",
    "Passenger": BASE_DIR / "Passenger" / "clean_passengers.csv",
    "Date": BASE_DIR / "Date" / "dim_date_clean.csv",
    "Fact": BASE_DIR / "Fact Table" / "fact_clean.csv",
}

# Map REST tables to their primary key for upsert
TABLE_PK_MAP = {
    "dim_airline": "airline_key",
    "dim_airports": "airport_key",
    "dim_flights": "flight_key",
    "dim_passenger": "passenger_key",
    "dim_date": "date_key",
    "fact_sales": "transaction_id",
}

PROFILE_TABLE_MAP = {
    "Airline": "dim_airline",
    "Airport": "dim_airports",
    "Flight": "dim_flights",
    "Passenger": "dim_passenger",
    "Date": "dim_date",
    "Fact": "fact_sales",
}

# Detection rules (mirror frontend)
PROFILE_DEFS = [
    {"name": "Airline", "required": ["airlinekey", "airlinename", "alliance"], "script": "Airline/airline_clean_backup.py"},
    {"name": "Airport", "required": ["airportkey", "airportname", "city", "country"], "script": "Airport/airports_clean_sandbox.py"},
    {"name": "Flight", "required": ["flightkey", "originairportkey", "destinationairportkey", "aircrafttype"], "script": "Flight/flight_clean_backup.py"},
    {"name": "Passenger", "required": ["passengerkey", "fullname", "email", "loyaltystatus"], "script": "Passenger/passenger_clean_backup.py"},
    {"name": "Date", "required": ["date_key", "full_date", "day_of_month", "day_name", "day_of_week", "month", "month_name", "quarter", "year"], "script": "Date/date_clean_backup.py"},
    # Fact: support both travel-agency style headers and warehouse-style headers
    {"name": "Fact", "required": ["transactionid", "passengerid", "flightid", "transactiondate", "ticketprice"], "script": "Fact Table/fact_clean_backup.py"},
    {"name": "Fact", "required": ["transactionid", "passengerkey", "flightkey", "datekey", "ticketprice"], "script": "Fact Table/fact_clean_backup.py"},
]

ROOT_ENV: Dict[str, str] = {}


def to_snake(name: str) -> str:
    """Convert CamelCase / spaced headers to snake_case."""
    name = name.replace(" ", "_")
    name = re.sub(r"(?<!^)(?=[A-Z])", "_", name)
    return name.lower()


def detect_profile_from_headers(headers: List[str]) -> Optional[Dict]:
    normalized = [h.strip().lower() for h in headers if h.strip()]
    normalized_no_us = [h.replace("_", "") for h in normalized]

    def has_header(req: str) -> bool:
        clean = req.lower()
        return clean in normalized or clean.replace("_", "") in normalized_no_us

    best: Optional[Tuple[Dict, float, int, float]] = None  # profile, score, overlap, coverage
    for prof in PROFILE_DEFS:
        overlap = sum(1 for req in prof["required"] if has_header(req))
        coverage = overlap / max(1, len(prof["required"]))
        score = coverage + (overlap / max(1, len(normalized)))
        if not best or score > best[1] or (score == best[1] and overlap > best[2]):
            best = (prof, score, overlap, coverage)
    if best and (best[1] >= 0.5):
        prof = best[0].copy()
        prof["overlap"] = best[2]
        prof["coverage"] = best[3]
        prof["score"] = best[1]
        return prof
    return None


def read_headers_from_csv(path: Path) -> List[str]:
    """Read the first non-empty row from a CSV file as headers."""
    try:
        with path.open(newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            for row in reader:
                if row and any(cell.strip() for cell in row):
                    return [cell.strip() for cell in row]
    except Exception:
        return []
    return []


def rows_from_clean_file(profile: Optional[str]) -> Optional[List[Dict]]:
    if not profile:
        return None
    path = CLEAN_OUTPUT_MAP.get(profile)
    if not path or not path.exists():
        return None
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        return [dict(row) for row in reader]


def read_env(path: Path) -> Dict[str, str]:
    """Lightweight .env reader."""
    env: Dict[str, str] = {}
    if not path.exists():
        return env
    for line in path.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        k, v = stripped.split("=", 1)
        env[k.strip()] = v.strip()
    return env


ROOT_ENV = read_env(BASE_DIR / ".env")


def supabase_config() -> Tuple[str, str]:
    env = dict(ROOT_ENV)
    env.update({k: v for k, v in os.environ.items() if k.startswith("SUPABASE_")})
    url = env.get("SUPABASE_URL")
    key = env.get("SUPABASE_SERVICE_KEY") or env.get("SUPABASE_KEY")
    if not url or not key:
        raise HTTPException(status_code=500, detail="Supabase credentials missing (SUPABASE_URL / SUPABASE_SERVICE_KEY).")
    return url, key


def env_for_profile(profile: Optional[str]) -> Dict[str, str]:
    if not profile:
        return {}
    path = PROFILE_ENV_MAP.get(profile)
    return read_env(path) if path else {}


class LoadRequest(BaseModel):
    table: str
    rows: List[Dict]
    profile: Optional[str] = None


class KafkaSearchRequest(BaseModel):
    name: Optional[str] = None
    flight: Optional[str] = None
    passenger_id: Optional[str] = None
    limit: int = 3
    max_scan: int = 2000
    timeout_seconds: float = 10.0


class ValidateClaimRequest(BaseModel):
    name: Optional[str] = None
    flight: str
    passenger_id: Optional[str] = None
    limit: int = 3


class ValidateFlightOnlyRequest(BaseModel):
    flight: str
    limit: int = 3
    max_scan: int = 2000
    timeout_seconds: float = 10.0
    passenger_id: Optional[str] = None


def kafka_settings() -> Tuple[Dict[str, str], str]:
    """
    Build the base Kafka client config and topic from env (.env + process env).
    """
    if Consumer is None or TopicPartition is None or OFFSET_BEGINNING is None:
        raise HTTPException(
            status_code=500,
            detail="confluent-kafka is missing. Install it with `pip install confluent-kafka`.",
        )
    env = dict(ROOT_ENV)
    env.update({k: v for k, v in os.environ.items() if k.startswith("KAFKA_")})

    bootstrap = env.get("KAFKA_BOOTSTRAP")
    api_key = env.get("KAFKA_API_KEY")
    api_secret = env.get("KAFKA_API_SECRET")
    topic = env.get("KAFKA_TOPIC") or "insurance_claim"

    missing = [name for name, val in {"KAFKA_BOOTSTRAP": bootstrap, "KAFKA_API_KEY": api_key, "KAFKA_API_SECRET": api_secret}.items() if not val]
    if missing:
        raise HTTPException(status_code=500, detail=f"Kafka config missing values: {', '.join(missing)}")

    base_conf = {
        "bootstrap.servers": bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": api_key,
        "sasl.password": api_secret,
    }
    return base_conf, topic


def build_kafka_consumer() -> Tuple[Consumer, str]:
    """
    Create a short-lived consumer pinned to the start of the topic so we can scan for matches.
    """
    base_conf, topic = kafka_settings()
    consumer_conf = {
        **base_conf,
        "group.id": f"flight-claim-ui-{uuid4().hex[:10]}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(consumer_conf)
    metadata = consumer.list_topics(topic, timeout=6)
    if topic not in metadata.topics:
        consumer.close()
        raise HTTPException(status_code=404, detail=f"Kafka topic '{topic}' not found.")

    partitions = [TopicPartition(topic, p, OFFSET_BEGINNING) for p in metadata.topics[topic].partitions.keys()]
    consumer.assign(partitions)
    for tp in partitions:
        consumer.seek(tp)
    return consumer, topic


def message_matches_payload(data: Dict, payload: KafkaSearchRequest) -> bool:
    def norm(val: Optional[str]) -> str:
        return str(val or "").strip().lower()

    if payload.flight:
        flight_val = norm(data.get("flight_id") or data.get("flight") or data.get("flight_number"))
        if flight_val != norm(payload.flight):
            return False

    if payload.passenger_id:
        pid_val = norm(
            data.get("passenger_id")
            or data.get("passengerid")
            or data.get("passenger_key")
            or data.get("customer_id")
        )
        # If the message has a passenger id, require it to match; otherwise allow the flight match to stand.
        if pid_val and pid_val != norm(payload.passenger_id):
            return False

    if payload.name:
        target = norm(payload.name)
        name_candidates = [
            norm(data.get("passenger_name")),
            norm(data.get("full_name")),
            norm(data.get("name")),
            norm(data.get("customer_name")),
        ]
        if all(target not in cand for cand in name_candidates if cand):
            return False

    return True


def evaluate_eligibility(status: Optional[str], delay_value: Optional[object]) -> Tuple[bool, str, Optional[int]]:
    status_norm = (status or "").strip().lower()
    delay_minutes: Optional[int] = None
    try:
        delay_minutes = int(float(delay_value))
    except Exception:
        delay_minutes = None

    if "cancel" in status_norm:
        return True, "Flight cancelled", delay_minutes
    if delay_minutes is not None and delay_minutes >= 120:
        return True, f"Delayed {delay_minutes} minutes (>= 120 threshold)", delay_minutes
    if delay_minutes is not None:
        return False, f"Delayed {delay_minutes} minutes (< 120 threshold)", delay_minutes
    if status_norm in {"on time", "ontime", "on-time"}:
        return False, "Flight on time", delay_minutes
    return False, "No qualifying delay or cancellation found", delay_minutes


def normalize_flight_id(flight: str) -> str:
    """Normalize flight_id/flight_key for consistent lookups."""
    return (flight or "").strip().upper()


def flight_exists_in_data_mart(
    flight: str, passenger_id: Optional[str] = None
) -> Tuple[bool, Optional[Dict], Optional[str]]:
    """
    Fast existence check: does this flight (and optional passenger) have a record in data_mart?
    Returns (exists, sample_row_if_any, reason_if_missing).
    """
    flight_norm = normalize_flight_id(flight)
    if not flight_norm:
        return False, None, "Flight is blank."

    url, key = supabase_config()
    headers = {"apikey": key, "Authorization": f"Bearer {key}"}
    params: Dict[str, str] = {
        "select": "flight_key,passenger_key,full_name,transaction_id,full_date",
        "flight_key": f"eq.{flight_norm}",
        "limit": "1",
    }
    passenger_norm = (passenger_id or "").strip()
    if passenger_norm:
        params["passenger_key"] = f"eq.{passenger_norm}"

    resp = requests.get(url.rstrip("/") + "/rest/v1/data_mart", headers=headers, params=params)
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=f"Supabase data_mart query failed: {resp.text}")
    rows = resp.json()
    if rows:
        return True, rows[0], None
    if passenger_norm:
        return False, None, "Passenger not found for this flight in data_mart."
    return False, None, "Flight not found in data_mart or has no passengers."


def query_data_mart(flight: str, passenger_id: Optional[str], name: Optional[str]) -> List[Dict]:
    """
    Fetch matching passengers from data_mart by flight_key and optional passenger/name.
    """
    flight_norm = normalize_flight_id(flight)
    url, key = supabase_config()
    headers = {"apikey": key, "Authorization": f"Bearer {key}"}
    params: Dict[str, str] = {
        "select": "passenger_key,full_name,flight_key,transaction_id,full_date",
        "flight_key": f"eq.{flight_norm}",
        "limit": "20",
    }
    if passenger_id:
        params["passenger_key"] = f"eq.{passenger_id}"
    if name:
        params["full_name"] = f"ilike.*{name}*"
    resp = requests.get(url.rstrip("/") + "/rest/v1/data_mart", headers=headers, params=params)
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=f"Supabase data_mart query failed: {resp.text}")
    return resp.json()


app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.options("/api/run-cleanser")
def run_cleanser_options():
    return JSONResponse({"ok": True})


@app.post("/api/run-cleanser")
async def run_cleanser(
    file: UploadFile,
    profile: str = Form(...),
    script: str = Form(...),
    target: str = Form(...),
):
    """
    Execute the requested Python cleanser with the uploaded file.
    """
    script_path = (BASE_DIR / script).resolve()
    if not script_path.exists():
        raise HTTPException(status_code=400, detail=f"Script not found: {script_path}")

    with tempfile.NamedTemporaryFile(delete=False, suffix=Path(file.filename).suffix) as tmp:
        shutil.copyfileobj(file.file, tmp)
        tmp_path = tmp.name

    cmd = [sys.executable, str(script_path), tmp_path]
    env = dict(os.environ)
    env.setdefault("PYTHONIOENCODING", "utf-8")
    env.setdefault("PYTHONUTF8", "1")
    # Inject profile-specific .env values so cleaners can reach Supabase
    profile_env = env_for_profile(profile)
    env.update(profile_env)
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=script_path.parent, env=env)

    return {
        "profile": profile,
        "script": str(script_path),
        "target": target,
        "returncode": proc.returncode,
        "logs": (proc.stdout or "").splitlines(),
        "stderr": proc.stderr,
    }


@app.options("/api/load-to-supabase")
def load_options():
    return JSONResponse({"ok": True})


@app.post("/api/load-to-supabase")
def load_to_supabase(payload: LoadRequest):
    """
    Insert rows into Supabase via REST using the profile's .env creds.
    """
    env = env_for_profile(payload.profile)
    supabase_url = env.get("SUPABASE_URL") or env.get("SUPABASE_URL ".strip())
    supabase_key = env.get("SUPABASE_SERVICE_KEY") or env.get("SUPABASE_KEY")
    if not supabase_url or not supabase_key:
        raise HTTPException(status_code=400, detail="Supabase credentials missing in .env for profile")

    # Best-effort table creation to avoid 404s on first load
    RPC_CREATE_MAP = {
        "dim_airline": "create_dim_airline_if_not_exists",
        "dim_airports": "create_dim_airports_if_not_exists",
        "dim_flights": "create_dim_flights_if_not_exists",
        "dim_passenger": "create_dim_passenger_if_not_exists",
        "dim_date": "create_dim_date_if_not_exists",
        "fact_sales": "create_fact_sales_if_not_exists",
    }

    def ensure_table(table_name: str):
        rpc_name = RPC_CREATE_MAP.get(table_name)
        if not rpc_name:
            return
        rpc_url = supabase_url.rstrip("/") + f"/rest/v1/rpc/{rpc_name}"
        headers = {
            "apikey": supabase_key,
            "Authorization": f"Bearer {supabase_key}",
            "Content-Type": "application/json",
        }
        try:
            requests.post(rpc_url, headers=headers, json={}, timeout=5)
        except Exception:
            pass

    # Prefer cleaned output saved by the Python cleaner (if available)
    cleaned_rows = rows_from_clean_file(payload.profile)
    source = "clean_file" if cleaned_rows else "payload"
    rows = cleaned_rows or payload.rows
    if not rows:
        raise HTTPException(status_code=400, detail="No rows to load.")

    # Normalize keys on every row to snake_case to match Supabase columns
    normalized_rows: List[Dict] = []
    for row in rows:
        norm_row: Dict[str, str] = {}
        for k, v in row.items():
            norm_row[to_snake(k)] = v
        normalized_rows.append(norm_row)

    # Fill derived fields for specific tables when missing
    if payload.table == "dim_date":
        for r in normalized_rows:
            semi = r.get("semi_annual")
            if semi in (None, "", "null", "None"):
                semi_val = None
                # Try month number
                try:
                    m = int(str(r.get("month", "")).strip())
                    if 1 <= m <= 12:
                        semi_val = 1 if m <= 6 else 2
                except Exception:
                    pass
                # Try full_date
                if semi_val is None:
                    fd = r.get("full_date")
                    if fd:
                        try:
                            m = int(str(fd)[5:7])
                            if 1 <= m <= 12:
                                semi_val = 1 if m <= 6 else 2
                        except Exception:
                            semi_val = None
                if semi_val is not None:
                    r["semi_annual"] = semi_val
    # Drop ETL-only metadata not present in warehouse tables
    strip_keys = {"processed_at", "quarantined_at", "quarantine_reason", "source_file"}
    for r in normalized_rows:
        for k in list(strip_keys):
            r.pop(k, None)

    table = payload.table
    ensure_table(table)
    url = supabase_url.rstrip("/") + f"/rest/v1/{table}"
    params = {}
    pk = TABLE_PK_MAP.get(table)
    if pk:
        params["on_conflict"] = pk  # let Supabase merge on primary key
        # Deduplicate within the batch on primary key to avoid ON CONFLICT double-hit
        dedup_map = {}
        for r in normalized_rows:
            key = r.get(pk)
            if key is None:
                continue
            dedup_map[key] = r  # keep last occurrence
        # keep rows without pk plus deduped pk rows (last wins)
        without_pk = [r for r in normalized_rows if r.get(pk) is None]
        normalized_rows = without_pk + list(dedup_map.values())
    headers = {
        "apikey": supabase_key,
        "Authorization": f"Bearer {supabase_key}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates,return=minimal",  # upsert instead of 409
    }
    resp = requests.post(url, headers=headers, params=params or None, json=normalized_rows)
    if not resp.ok:
        raise HTTPException(status_code=resp.status_code, detail=resp.text)
    return {
        "ok": True,
        "inserted": len(normalized_rows),
        "source": source,
        "rows_seen": len(rows),
        "rows_sent": len(normalized_rows),
    }


def run_kafka_search(payload: KafkaSearchRequest) -> Dict:
    """Core Kafka search logic reused by multiple endpoints."""
    if not payload.flight:
        raise HTTPException(status_code=400, detail="Flight number (flight_id) is required for validation.")
    consumer, topic = build_kafka_consumer()
    deadline = time.time() + max(2.0, min(payload.timeout_seconds or 0, 20.0))
    max_scan = max(1, min(payload.max_scan or 0, 5000))
    limit = max(1, min(payload.limit or 0, 20))

    matches: List[Dict] = []
    scanned = 0
    errors: List[str] = []
    try:
        while time.time() < deadline and scanned < max_scan and len(matches) < limit:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                errors.append(str(msg.error()))
                scanned += 1
                continue
            scanned += 1
            try:
                data = json.loads(msg.value().decode("utf-8"))
            except Exception:
                continue
            if not isinstance(data, dict):
                continue
            if not message_matches_payload(data, payload):
                continue

            eligible, reason, delay_minutes = evaluate_eligibility(
                data.get("status"), data.get("delay_minutes") or data.get("delay_min") or data.get("delay")
            )
            match = {
                "event_id": data.get("event_id") or data.get("id"),
                "flight_id": data.get("flight_id") or data.get("flight") or data.get("flight_number"),
                "passenger_id": data.get("passenger_id")
                or data.get("passengerid")
                or data.get("passenger_key")
                or data.get("customer_id"),
                "passenger_name": data.get("passenger_name")
                or data.get("full_name")
                or data.get("name")
                or data.get("customer_name"),
                "status": data.get("status"),
                "delay_minutes": delay_minutes,
                "update_time": data.get("update_time") or data.get("timestamp"),
                "eligible": eligible,
                "eligibility_reason": reason,
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "raw": data,
            }
            matches.append(match)
    finally:
        consumer.close()

    if not matches:
        return {
            "matches": [],
            "eligible": False,
            "eligibility_reason": "No matching records found in Kafka",
            "topic": topic,
            "scanned": scanned,
            "errors": errors,
        }

    best = matches[0]
    return {
        "matches": matches,
        "eligible": best["eligible"],
        "eligibility_reason": best["eligibility_reason"],
        "topic": topic,
        "scanned": scanned,
        "errors": errors,
    }


@app.post("/api/kafka/search")
def kafka_search(payload: KafkaSearchRequest):
    """
    Scan the Confluent Kafka topic for a matching record and determine insurance eligibility.
    """
    return run_kafka_search(payload)


@app.post("/api/validate-flight")
def validate_flight_only(payload: ValidateFlightOnlyRequest):
    """
    Flight-only validation: ensure the flight exists in data_mart, then evaluate Kafka eligibility.
    """
    flight_norm = normalize_flight_id(payload.flight)
    if not flight_norm:
        raise HTTPException(status_code=400, detail="Flight number (flight_id) is required.")

    passenger_norm = (payload.passenger_id or "").strip()
    exists, sample_row, dm_reason = flight_exists_in_data_mart(flight_norm, passenger_norm or None)
    if not exists:
        return {
            "flight": flight_norm,
            "passenger_id": passenger_norm or None,
            "data_mart": {"found": False, "sample": None, "reason": dm_reason},
            "kafka": None,
            "eligible": False,
            "eligibility_reason": dm_reason or "Flight not found in data_mart or has no passengers.",
        }

    kafka_result = run_kafka_search(
        KafkaSearchRequest(
            flight=flight_norm,
            passenger_id=passenger_norm or None,
            limit=payload.limit,
            max_scan=payload.max_scan,
            timeout_seconds=payload.timeout_seconds,
        )
    )
    return {
        "flight": flight_norm,
        "passenger_id": passenger_norm or None,
        "data_mart": {"found": True, "sample": sample_row},
        "kafka": kafka_result,
        "eligible": kafka_result["eligible"],
        "eligibility_reason": kafka_result["eligibility_reason"],
    }


@app.post("/api/validate-claim")
def validate_claim(payload: ValidateClaimRequest):
    """
    Validate a claim by checking passenger/flight in Supabase data_mart, then evaluating eligibility in Kafka.
    """
    if not payload.passenger_id and not payload.name:
        raise HTTPException(status_code=400, detail="Provide passenger_id or name to validate against data_mart.")

    mart_rows = query_data_mart(payload.flight, payload.passenger_id, payload.name)
    if not mart_rows:
        return {
            "data_mart": [],
            "kafka": None,
            "eligible": False,
            "eligibility_reason": "Passenger not found in data_mart for this flight.",
            "flight": payload.flight,
            "passenger_id": payload.passenger_id,
            "name": payload.name,
        }

    kafka_result = run_kafka_search(
        KafkaSearchRequest(
            flight=payload.flight,
            passenger_id=payload.passenger_id,
            name=payload.name,
            limit=payload.limit,
            max_scan=800,
            timeout_seconds=6.0,
        )
    )
    return {
        "data_mart": mart_rows,
        "kafka": kafka_result,
        "eligible": kafka_result["eligible"],
        "eligibility_reason": kafka_result["eligibility_reason"],
        "flight": payload.flight,
        "passenger_id": payload.passenger_id,
        "name": payload.name,
    }


@app.options("/api/auto-process")
def auto_process_options():
    return JSONResponse({"ok": True})


@app.post("/api/auto-process")
async def auto_process(file: UploadFile):
    """
    One-shot: detect profile from CSV headers, run its cleanser, then load the cleaned output to Supabase.
    """
    with tempfile.NamedTemporaryFile(delete=False, suffix=Path(file.filename).suffix) as tmp:
        shutil.copyfileobj(file.file, tmp)
        tmp_path = Path(tmp.name)

    try:
        headers = read_headers_from_csv(tmp_path)
        if not headers:
            raise HTTPException(status_code=400, detail="Could not read headers from uploaded CSV.")

        profile = detect_profile_from_headers(headers)
        if not profile:
            raise HTTPException(status_code=400, detail=f"No matching profile found for headers: {headers}")

        profile_name = profile["name"]
        script_rel = profile["script"]
        table = PROFILE_TABLE_MAP.get(profile_name)
        if not table:
            raise HTTPException(status_code=400, detail=f"No load table configured for profile {profile_name}")

        script_path = (BASE_DIR / script_rel).resolve()
        if not script_path.exists():
            raise HTTPException(status_code=400, detail=f"Script not found: {script_path}")

        env = dict(os.environ)
        env.setdefault("PYTHONIOENCODING", "utf-8")
        env.setdefault("PYTHONUTF8", "1")
        env.update(env_for_profile(profile_name))

        cmd = [sys.executable, str(script_path), str(tmp_path)]
        proc = subprocess.run(cmd, capture_output=True, text=True, cwd=script_path.parent, env=env)

        load_result = load_to_supabase(LoadRequest(table=table, rows=[], profile=profile_name))

        return {
            "profile": profile_name,
            "table": table,
            "script": script_rel,
            "headers": headers,
            "detect_overlap": profile.get("overlap"),
            "detect_coverage": profile.get("coverage"),
            "detect_score": profile.get("score"),
            "cleanser_returncode": proc.returncode,
            "logs": (proc.stdout or "").splitlines(),
            "stderr": proc.stderr,
            "load": load_result,
        }
    finally:
        tmp_path.unlink(missing_ok=True)


@app.get("/api/health")
def health():
    return {"ok": True, "message": "Backend alive"}
