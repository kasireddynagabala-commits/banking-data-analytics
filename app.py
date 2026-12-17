"""Cloud-Hosted Banking Data Analytics and Reporting System.

Technologies:
- Backend: Python + Flask
- AWS SDK: Boto3 (uses EC2 Instance IAM Role automatically; no hardcoded keys)
- Database: Amazon DynamoDB (with automatic in-memory demo fallback if run offline)

Tables in Amazon DynamoDB:
1. BankingCustomers    (Partition Key: customer_id [String])
2. BankingTransactions (Partition Key: transaction_id [String])
"""

from __future__ import annotations

from collections import defaultdict
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import io
import os
import re
import threading
from typing import Any
import uuid

import boto3
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError, PartialCredentialsError
from flask import Flask, Response, jsonify, render_template, request


# ---------------------------------------------------------------------------
# Application & AWS Configuration (Environment Variables — Never Hardcode Keys)
# ---------------------------------------------------------------------------
APP_NAME = "CloudBank Analytics"
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
CUSTOMERS_TABLE_NAME = os.environ.get("CUSTOMERS_TABLE", "BankingCustomers")
TRANSACTIONS_TABLE_NAME = os.environ.get("TRANSACTIONS_TABLE", "BankingTransactions")
# STORAGE_MODE: "auto" (try DynamoDB via IAM role, fallback to memory), "dynamodb", or "memory"
STORAGE_MODE = os.environ.get("STORAGE_MODE", "auto").strip().lower()
DYNAMODB_ENDPOINT_URL = os.environ.get("DYNAMODB_ENDPOINT_URL") or None

ACCOUNT_TYPES = ("Savings", "Checking", "Business")
CUSTOMER_STATUSES = ("Active", "Inactive")
TRANSACTION_TYPES = ("Deposit", "Withdrawal")
TRANSACTION_CATEGORIES = (
    "Payroll & Salary",
    "Business Revenue",
    "Branch Deposit",
    "Investment Credit",
    "Utilities & Cloud",
    "Vendor Payment",
    "Rent & Lease",
    "ATM & Cash",
    "Transfer",
    "Other",
)

EMAIL_REGEX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
PHONE_REGEX = re.compile(r"^[0-9+\-\s()]{7,20}$")

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "cloudbank-demo-secret-key-change-on-prod")


# ---------------------------------------------------------------------------
# Custom Exceptions & Utility Helpers
# ---------------------------------------------------------------------------
class ValidationError(ValueError):
    """Raised when incoming banking data fails validation rules."""


class NotFoundError(LookupError):
    """Raised when a requested customer or transaction record does not exist."""


def now_utc_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def today_utc_str() -> str:
    """Return current UTC date in YYYY-MM-DD format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def generate_id(prefix: str) -> str:
    """Generate a readable unique ID such as CUST-4A9F12 or TXN-8C2D10."""
    return f"{prefix}-{uuid.uuid4().hex[:6].upper()}"


def to_decimal(value: float | int | str | Decimal) -> Decimal:
    """Convert numbers to 2-decimal-place Decimal required by DynamoDB."""
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def serialize_for_dynamo(obj: Any) -> Any:
    """Recursively convert Python floats into DynamoDB-safe Decimal objects."""
    if isinstance(obj, list):
        return [serialize_for_dynamo(item) for item in obj]
    if isinstance(obj, dict):
        return {k: serialize_for_dynamo(v) for k, v in obj.items()}
    if isinstance(obj, float):
        return to_decimal(obj)
    return obj


def deserialize_from_dynamo(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values back into JSON-safe floats/ints."""
    if isinstance(obj, list):
        return [deserialize_from_dynamo(item) for item in obj]
    if isinstance(obj, dict):
        return {k: deserialize_from_dynamo(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def parse_amount(raw_amount: Any, allow_zero: bool = False) -> float:
    """Validate and round a monetary amount."""
    try:
        dec = Decimal(str(raw_amount)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        amount = float(dec)
    except Exception as exc:
        raise ValidationError("Amount must be a valid number.") from exc

    if allow_zero:
        if amount < 0:
            raise ValidationError("Amount cannot be negative.")
    elif amount <= 0:
        raise ValidationError("Amount must be greater than ₹0.00.")

    if amount > 10_000_000:
        raise ValidationError("Amount exceeds demonstration single-entry limit (₹10,000,000).")
    return amount


def validate_date_str(raw_date: str | None, default_today: bool = True) -> str:
    """Validate YYYY-MM-DD date string."""
    val = (raw_date or "").strip()[:10]
    if not val:
        if default_today:
            return today_utc_str()
        raise ValidationError("Date is required in YYYY-MM-DD format.")
    try:
        datetime.strptime(val, "%Y-%m-%d")
    except ValueError as exc:
        raise ValidationError("Date must be in YYYY-MM-DD format.") from exc
    return val


def safe_csv_cell(value: Any) -> Any:
    """Prevent spreadsheet formula injection in exported CSV files."""
    if isinstance(value, str) and value and value[0] in ("=", "+", "-", "@"):
        return f"'{value}"
    return value


# ---------------------------------------------------------------------------
# Sample Synthetic Banking Dataset (No Real Customer Data)
# ---------------------------------------------------------------------------
def _shift_months(base_dt: datetime, months_back: int, day: int = 12) -> str:
    year = base_dt.year
    month = base_dt.month - months_back
    while month <= 0:
        month += 12
        year -= 1
    safe_day = min(day, 28)
    return f"{year:04d}-{month:02d}-{safe_day:02d}"


def build_demo_dataset() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build synthetic demo customers and transactions spanning 6 months + recent days."""
    now = datetime.now(timezone.utc)
    today = now.strftime("%Y-%m-%d")
    d1 = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    d2 = (now - timedelta(days=2)).strftime("%Y-%m-%d")
    d3 = (now - timedelta(days=3)).strftime("%Y-%m-%d")
    d5 = (now - timedelta(days=5)).strftime("%Y-%m-%d")
    d8 = (now - timedelta(days=8)).strftime("%Y-%m-%d")
    d10 = (now - timedelta(days=10)).strftime("%Y-%m-%d")
    d12 = (now - timedelta(days=12)).strftime("%Y-%m-%d")

    customers_meta = [
        ("CUST-1001", "Aarav Sharma", "aarav.sharma@example.com", "+1-555-0101", "ACC-2001", "Savings", "Active", 5, 6),
        ("CUST-1002", "Elena Rostova", "elena.rostova@example.com", "+1-555-0102", "ACC-2002", "Business", "Active", 5, 14),
        ("CUST-1003", "Marcus Vance", "marcus.vance@example.com", "+1-555-0103", "ACC-2003", "Checking", "Active", 4, 9),
        ("CUST-1004", "Sophia Alverez", "sophia.alverez@example.com", "+1-555-0104", "ACC-2004", "Savings", "Active", 4, 18),
        ("CUST-1005", "Liam O'Connor", "liam.oconnor@example.com", "+1-555-0105", "ACC-2005", "Checking", "Active", 3, 5),
        ("CUST-1006", "Nadia Patel", "nadia.patel@example.com", "+1-555-0106", "ACC-2006", "Business", "Active", 3, 17),
        ("CUST-1007", "Daniel Kim", "daniel.kim@example.com", "+1-555-0107", "ACC-2007", "Savings", "Active", 2, 8),
        ("CUST-1008", "Hannah Brooks", "hannah.brooks@example.com", "+1-555-0108", "ACC-2008", "Checking", "Active", 2, 20),
        ("CUST-1009", "Omar Farooq", "omar.farooq@example.com", "+1-555-0109", "ACC-2009", "Business", "Active", 1, 10),
        ("CUST-1010", "Chloe Bennett", "chloe.bennett@example.com", "+1-555-0110", "ACC-2010", "Savings", "Inactive", 1, 21),
    ]

    customers_map: dict[str, dict[str, Any]] = {}
    for cid, name, email, phone, acc_no, acc_type, status, m_back, day in customers_meta:
        joined = min(_shift_months(now, m_back, day), today)
        ts = f"{joined}T09:00:00Z"
        customers_map[cid] = {
            "customer_id": cid,
            "full_name": name,
            "email": email,
            "phone": phone,
            "account_number": acc_no,
            "account_type": acc_type,
            "balance": 0.0,
            "status": status,
            "joined_date": joined,
            "created_at": ts,
            "updated_at": ts,
        }

    raw_transactions = [
        # 5 months ago
        ("CUST-1001", "Deposit", 18500.00, "Branch Deposit", "Opening savings wealth deposit", _shift_months(now, 5, 10)),
        ("CUST-1002", "Deposit", 42000.00, "Business Revenue", "Corporate treasury capitalization", _shift_months(now, 5, 16)),
        ("CUST-1002", "Withdrawal", 9200.00, "Vendor Payment", "Cloud server & equipment invoice", _shift_months(now, 5, 22)),
        ("CUST-1001", "Withdrawal", 1800.00, "ATM & Cash", "Personal travel withdrawal", _shift_months(now, 5, 26)),
        # 4 months ago
        ("CUST-1003", "Deposit", 6400.00, "Payroll & Salary", "Monthly salary direct deposit", _shift_months(now, 4, 10)),
        ("CUST-1004", "Deposit", 24000.00, "Investment Credit", "High-yield savings funding", _shift_months(now, 4, 19)),
        ("CUST-1002", "Deposit", 19500.00, "Business Revenue", "Enterprise client settlement", _shift_months(now, 4, 21)),
        ("CUST-1003", "Withdrawal", 1450.00, "Rent & Lease", "Apartment lease payment", _shift_months(now, 4, 24)),
        ("CUST-1002", "Withdrawal", 6800.00, "Utilities & Cloud", "AWS infrastructure billing", _shift_months(now, 4, 27)),
        # 3 months ago
        ("CUST-1005", "Deposit", 7200.00, "Payroll & Salary", "Checking opening & salary deposit", _shift_months(now, 3, 7)),
        ("CUST-1006", "Deposit", 52000.00, "Business Revenue", "Enterprise operating capital", _shift_months(now, 3, 18)),
        ("CUST-1006", "Withdrawal", 14500.00, "Payroll & Salary", "Bi-weekly staff payroll", _shift_months(now, 3, 21)),
        ("CUST-1001", "Deposit", 8200.00, "Investment Credit", "Quarterly portfolio dividend", _shift_months(now, 3, 24)),
        ("CUST-1004", "Withdrawal", 3100.00, "Transfer", "Brokerage account transfer", _shift_months(now, 3, 27)),
        # 2 months ago
        ("CUST-1007", "Deposit", 28500.00, "Branch Deposit", "Premium savings funding", _shift_months(now, 2, 9)),
        ("CUST-1008", "Deposit", 5100.00, "Payroll & Salary", "Monthly payroll ACH", _shift_months(now, 2, 21)),
        ("CUST-1006", "Deposit", 26500.00, "Business Revenue", "Q3 enterprise receivables", _shift_months(now, 2, 23)),
        ("CUST-1006", "Withdrawal", 11200.00, "Vendor Payment", "Supplier batch settlement", _shift_months(now, 2, 25)),
        ("CUST-1005", "Withdrawal", 1950.00, "Rent & Lease", "Monthly housing draft", _shift_months(now, 2, 27)),
        # 1 month ago
        ("CUST-1009", "Deposit", 61000.00, "Business Revenue", "Commercial account capitalization", _shift_months(now, 1, 11)),
        ("CUST-1010", "Deposit", 4200.00, "Branch Deposit", "Initial retail savings deposit", _shift_months(now, 1, 21)),
        ("CUST-1009", "Withdrawal", 16400.00, "Rent & Lease", "Warehouse lease & logistics", _shift_months(now, 1, 23)),
        ("CUST-1007", "Deposit", 6500.00, "Investment Credit", "Annual bonus deposit", _shift_months(now, 1, 25)),
        ("CUST-1008", "Withdrawal", 1650.00, "Utilities & Cloud", "Household utilities & internet", _shift_months(now, 1, 27)),
        # Recent days & weeks (for crisp Daily, Weekly, and Monthly charts)
        ("CUST-1002", "Deposit", 18400.00, "Business Revenue", "SaaS annual contract payment", d12),
        ("CUST-1003", "Withdrawal", 920.00, "ATM & Cash", "Branch ATM withdrawal", d10),
        ("CUST-1006", "Deposit", 21000.00, "Business Revenue", "Client milestone invoice #204", d8),
        ("CUST-1009", "Withdrawal", 8700.00, "Vendor Payment", "Regional supplier settlement", d8),
        ("CUST-1004", "Deposit", 5400.00, "Branch Deposit", "Branch counter cash deposit", d5),
        ("CUST-1005", "Withdrawal", 1150.00, "Utilities & Cloud", "Cloud hosting & utilities", d3),
        ("CUST-1001", "Deposit", 12500.00, "Transfer", "Inbound wire transfer", d2),
        ("CUST-1006", "Withdrawal", 6400.00, "Payroll & Salary", "Contractor disbursement", d1),
        ("CUST-1007", "Deposit", 4800.00, "Payroll & Salary", "Direct salary credit", d1),
        ("CUST-1009", "Deposit", 14200.00, "Business Revenue", "Wholesale order settlement", today),
        ("CUST-1002", "Withdrawal", 4950.00, "Vendor Payment", "AWS EC2 & DynamoDB ops bill", today),
        ("CUST-1008", "Deposit", 3200.00, "Branch Deposit", "Mobile check deposit", today),
    ]

    transactions: list[dict[str, Any]] = []
    for idx, (cid, tx_type, amount, category, desc, tx_date) in enumerate(raw_transactions, start=1):
        safe_date = min(tx_date, today)
        cust = customers_map[cid]
        if tx_type == "Deposit":
            cust["balance"] = round(cust["balance"] + amount, 2)
        else:
            cust["balance"] = round(max(0.0, cust["balance"] - amount), 2)

        hour = 9 + (idx % 9)
        minute = (idx * 11) % 60
        created_at = f"{safe_date}T{hour:02d}:{minute:02d}:00Z"
        tx_id = f"TXN-{3000 + idx}"

        transactions.append(
            {
                "transaction_id": tx_id,
                "customer_id": cid,
                "customer_name": cust["full_name"],
                "account_number": cust["account_number"],
                "account_type": cust["account_type"],
                "transaction_type": tx_type,
                "category": category,
                "amount": round(amount, 2),
                "balance_after": cust["balance"],
                "description": desc,
                "transaction_date": safe_date,
                "created_at": created_at,
                "updated_at": created_at,
            }
        )

    return list(customers_map.values()), transactions


# ---------------------------------------------------------------------------
# Data Access Layer: Amazon DynamoDB (Boto3 + IAM Role) & In-Memory Fallback
# ---------------------------------------------------------------------------
class BankingDataStore:
    """Manages Customers and Transactions using DynamoDB (via IAM Role) or in-memory demo store."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.mode = "memory"
        self.status_message = "Initialized"
        self._dynamodb = None
        self._client = None
        self._customers_table = None
        self._transactions_table = None
        self._mem_customers: dict[str, dict[str, Any]] = {}
        self._mem_transactions: dict[str, dict[str, Any]] = {}

        self._initialize_backend()

    def _initialize_backend(self) -> None:
        if STORAGE_MODE == "memory":
            self.mode = "memory"
            self.status_message = "Running in In-Memory Demo Mode (STORAGE_MODE=memory)."
            self.seed_demo_data(force=True)
            return

        try:
            kwargs: dict[str, Any] = {"region_name": AWS_REGION}
            if DYNAMODB_ENDPOINT_URL:
                kwargs["endpoint_url"] = DYNAMODB_ENDPOINT_URL

            # Boto3 automatically retrieves temporary credentials from the EC2 IAM Role (IMDSv2)
            self._dynamodb = boto3.resource("dynamodb", **kwargs)
            self._client = boto3.client("dynamodb", **kwargs)

            self._ensure_dynamodb_table(CUSTOMERS_TABLE_NAME, "customer_id")
            self._ensure_dynamodb_table(TRANSACTIONS_TABLE_NAME, "transaction_id")

            self._customers_table = self._dynamodb.Table(CUSTOMERS_TABLE_NAME)
            self._transactions_table = self._dynamodb.Table(TRANSACTIONS_TABLE_NAME)
            self.mode = "dynamodb"
            self.status_message = (
                f"Connected to Amazon DynamoDB ({AWS_REGION}) via EC2 IAM Role / Default Credential Chain."
            )

            # Seed sample banking records on first boot if DynamoDB tables are empty
            if self._is_dynamo_empty():
                self.seed_demo_data(force=True)

        except (NoCredentialsError, PartialCredentialsError) as exc:
            if STORAGE_MODE == "dynamodb":
                raise RuntimeError(
                    "AWS credentials / EC2 IAM Role not found while STORAGE_MODE=dynamodb."
                ) from exc
            self.mode = "memory"
            self.status_message = (
                "No AWS IAM Role detected locally — using In-Memory Demo Mode. "
                "Deploy on EC2 with an IAM Role for live DynamoDB persistence."
            )
            self.seed_demo_data(force=True)
        except (ClientError, BotoCoreError) as exc:
            if STORAGE_MODE == "dynamodb":
                raise RuntimeError(f"Failed to connect to DynamoDB: {exc}") from exc
            self.mode = "memory"
            self.status_message = f"DynamoDB unavailable ({exc.__class__.__name__}) — using In-Memory Demo Mode."
            self.seed_demo_data(force=True)

    def _ensure_dynamodb_table(self, table_name: str, pk_name: str) -> None:
        """Verify table exists; create it automatically with PAY_PER_REQUEST if missing."""
        try:
            self._client.describe_table(TableName=table_name)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code != "ResourceNotFoundException":
                raise
            self._client.create_table(
                TableName=table_name,
                KeySchema=[{"AttributeName": pk_name, "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": pk_name, "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )
            waiter = self._client.get_waiter("table_exists")
            waiter.wait(TableName=table_name)

    def _is_dynamo_empty(self) -> bool:
        resp = self._customers_table.scan(Limit=1)
        return len(resp.get("Items", [])) == 0

    def _scan_all_dynamo(self, table) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        resp = table.scan()
        items.extend(resp.get("Items", []))
        while "LastEvaluatedKey" in resp:
            resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(resp.get("Items", []))
        return [deserialize_from_dynamo(item) for item in items]

    def get_health(self) -> dict[str, Any]:
        customers = self.list_customers()
        transactions = self.list_transactions()
        return {
            "app_name": APP_NAME,
            "storage_mode": self.mode,
            "aws_region": AWS_REGION,
            "tables": {
                "customers": CUSTOMERS_TABLE_NAME,
                "transactions": TRANSACTIONS_TABLE_NAME,
            },
            "iam_auth": (
                "EC2 IAM Role (IMDSv2 / Default Boto3 Chain)"
                if self.mode == "dynamodb"
                else "Offline Demo Mode (No Hardcoded Keys)"
            ),
            "status_message": self.status_message,
            "record_counts": {
                "customers": len(customers),
                "transactions": len(transactions),
            },
        }

    def seed_demo_data(self, force: bool = True) -> dict[str, int]:
        """Reset and load synthetic banking demo records into active storage."""
        customers, transactions = build_demo_dataset()
        if self.mode == "dynamodb":
            if force:
                for old_c in self._scan_all_dynamo(self._customers_table):
                    self._customers_table.delete_item(Key={"customer_id": old_c["customer_id"]})
                for old_t in self._scan_all_dynamo(self._transactions_table):
                    self._transactions_table.delete_item(Key={"transaction_id": old_t["transaction_id"]})

            with self._customers_table.batch_writer() as batch:
                for c in customers:
                    batch.put_item(Item=serialize_for_dynamo(c))
            with self._transactions_table.batch_writer() as batch:
                for t in transactions:
                    batch.put_item(Item=serialize_for_dynamo(t))
        else:
            with self._lock:
                self._mem_customers = {c["customer_id"]: dict(c) for c in customers}
                self._mem_transactions = {t["transaction_id"]: dict(t) for t in transactions}

        return {"customers": len(customers), "transactions": len(transactions)}

    # ------------------------------------------------------------------
    # Customer CRUD Operations
    # ------------------------------------------------------------------
    def _validate_customer(self, payload: dict[str, Any], is_update: bool = False) -> dict[str, Any]:
        full_name = (payload.get("full_name") or "").strip()
        email = (payload.get("email") or "").strip().lower()
        phone = (payload.get("phone") or "").strip()
        account_type = (payload.get("account_type") or "Savings").strip()
        status = (payload.get("status") or "Active").strip()

        if len(full_name) < 2 or len(full_name) > 100:
            raise ValidationError("Customer full name must be between 2 and 100 characters.")
        if not EMAIL_REGEX.match(email):
            raise ValidationError("Please enter a valid email address.")
        if not PHONE_REGEX.match(phone):
            raise ValidationError("Please enter a valid phone number (7-20 digits/symbols).")
        if account_type not in ACCOUNT_TYPES:
            raise ValidationError(f"Account type must be one of: {', '.join(ACCOUNT_TYPES)}.")
        if status not in CUSTOMER_STATUSES:
            raise ValidationError(f"Status must be one of: {', '.join(CUSTOMER_STATUSES)}.")

        cleaned: dict[str, Any] = {
            "full_name": full_name,
            "email": email,
            "phone": phone,
            "account_type": account_type,
            "status": status,
        }
        if not is_update:
            cleaned["balance"] = parse_amount(payload.get("balance", 0), allow_zero=True)
            cleaned["joined_date"] = validate_date_str(payload.get("joined_date"), default_today=True)
        return cleaned

    def list_customers(
        self,
        search: str | None = None,
        account_type: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        if self.mode == "dynamodb":
            customers = self._scan_all_dynamo(self._customers_table)
        else:
            with self._lock:
                customers = [dict(c) for c in self._mem_customers.values()]

        q = (search or "").strip().lower()
        filtered = []
        for c in customers:
            if account_type and c.get("account_type") != account_type:
                continue
            if status and c.get("status") != status:
                continue
            if q:
                haystack = (
                    f"{c.get('customer_id', '')} {c.get('full_name', '')} "
                    f"{c.get('email', '')} {c.get('account_number', '')}"
                ).lower()
                if q not in haystack:
                    continue
            c["balance"] = round(float(c.get("balance", 0)), 2)
            filtered.append(c)

        filtered.sort(key=lambda item: item.get("created_at", ""), reverse=True)
        return filtered

    def get_customer(self, customer_id: str) -> dict[str, Any]:
        cid = (customer_id or "").strip()
        if not cid:
            raise NotFoundError("Customer ID is required.")

        if self.mode == "dynamodb":
            resp = self._customers_table.get_item(Key={"customer_id": cid})
            item = resp.get("Item")
            if not item:
                raise NotFoundError(f"Customer '{cid}' not found.")
            cust = deserialize_from_dynamo(item)
        else:
            with self._lock:
                item = self._mem_customers.get(cid)
                if not item:
                    raise NotFoundError(f"Customer '{cid}' not found.")
                cust = dict(item)

        cust["balance"] = round(float(cust.get("balance", 0)), 2)
        return cust

    def create_customer(self, payload: dict[str, Any]) -> dict[str, Any]:
        cleaned = self._validate_customer(payload, is_update=False)
        now = now_utc_iso()
        customer_id = (payload.get("customer_id") or "").strip() or generate_id("CUST")
        account_number = (payload.get("account_number") or "").strip() or generate_id("ACC")

        item = {
            "customer_id": customer_id,
            "full_name": cleaned["full_name"],
            "email": cleaned["email"],
            "phone": cleaned["phone"],
            "account_number": account_number,
            "account_type": cleaned["account_type"],
            "balance": cleaned["balance"],
            "status": cleaned["status"],
            "joined_date": cleaned["joined_date"],
            "created_at": now,
            "updated_at": now,
        }

        if self.mode == "dynamodb":
            try:
                self._customers_table.put_item(
                    Item=serialize_for_dynamo(item),
                    ConditionExpression="attribute_not_exists(customer_id)",
                )
            except ClientError as exc:
                if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                    raise ValidationError(f"Customer '{customer_id}' already exists.") from exc
                raise
        else:
            with self._lock:
                if customer_id in self._mem_customers:
                    raise ValidationError(f"Customer '{customer_id}' already exists.")
                self._mem_customers[customer_id] = item

        # If an opening balance > 0 was provided, record an opening deposit ledger entry
        if cleaned["balance"] > 0:
            tx_id = generate_id("TXN")
            opening_tx = {
                "transaction_id": tx_id,
                "customer_id": customer_id,
                "customer_name": item["full_name"],
                "account_number": account_number,
                "account_type": item["account_type"],
                "transaction_type": "Deposit",
                "category": "Branch Deposit",
                "amount": cleaned["balance"],
                "balance_after": cleaned["balance"],
                "description": f"Opening {item['account_type']} account deposit",
                "transaction_date": cleaned["joined_date"],
                "created_at": now,
                "updated_at": now,
            }
            if self.mode == "dynamodb":
                self._transactions_table.put_item(Item=serialize_for_dynamo(opening_tx))
            else:
                with self._lock:
                    self._mem_transactions[tx_id] = opening_tx

        return self.get_customer(customer_id)

    def update_customer(self, customer_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        cid = (customer_id or "").strip()
        existing = self.get_customer(cid)
        cleaned = self._validate_customer(payload, is_update=True)
        now = now_utc_iso()

        if self.mode == "dynamodb":
            self._customers_table.update_item(
                Key={"customer_id": cid},
                UpdateExpression=(
                    "SET full_name = :n, email = :e, phone = :p, "
                    "account_type = :at, #st = :st, updated_at = :u"
                ),
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={
                    ":n": cleaned["full_name"],
                    ":e": cleaned["email"],
                    ":p": cleaned["phone"],
                    ":at": cleaned["account_type"],
                    ":st": cleaned["status"],
                    ":u": now,
                },
            )
        else:
            with self._lock:
                cust = self._mem_customers[cid]
                cust.update(cleaned)
                cust["updated_at"] = now

        updated = dict(existing)
        updated.update(cleaned)
        updated["updated_at"] = now
        return updated

    def delete_customer(self, customer_id: str) -> dict[str, Any]:
        cid = (customer_id or "").strip()
        cust = self.get_customer(cid)
        linked_txs = self.list_transactions(customer_id=cid)

        if self.mode == "dynamodb":
            if linked_txs:
                with self._transactions_table.batch_writer() as batch:
                    for tx in linked_txs:
                        batch.delete_item(Key={"transaction_id": tx["transaction_id"]})
            self._customers_table.delete_item(Key={"customer_id": cid})
        else:
            with self._lock:
                for tx in linked_txs:
                    self._mem_transactions.pop(tx["transaction_id"], None)
                self._mem_customers.pop(cid, None)

        return {"deleted_customer": cust, "deleted_transactions_count": len(linked_txs)}

    # ------------------------------------------------------------------
    # Transaction CRUD Operations (with Atomic Balance Consistency)
    # ------------------------------------------------------------------
    def _validate_transaction_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        customer_id = (payload.get("customer_id") or "").strip()
        tx_type = (payload.get("transaction_type") or "").strip()
        category = (payload.get("category") or "Other").strip()
        description = (payload.get("description") or "").strip() or f"{tx_type} entry"
        tx_date = validate_date_str(payload.get("transaction_date"), default_today=True)

        if not customer_id:
            raise ValidationError("Please select a customer account.")
        if tx_type not in TRANSACTION_TYPES:
            raise ValidationError(f"Transaction type must be one of: {', '.join(TRANSACTION_TYPES)}.")
        if category not in TRANSACTION_CATEGORIES:
            category = "Other"

        amount = parse_amount(payload.get("amount"), allow_zero=False)
        return {
            "customer_id": customer_id,
            "transaction_type": tx_type,
            "category": category,
            "amount": amount,
            "description": description[:200],
            "transaction_date": tx_date,
        }

    def list_transactions(
        self,
        search: str | None = None,
        tx_type: str | None = None,
        customer_id: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> list[dict[str, Any]]:
        if self.mode == "dynamodb":
            txs = self._scan_all_dynamo(self._transactions_table)
        else:
            with self._lock:
                txs = [dict(t) for t in self._mem_transactions.values()]

        q = (search or "").strip().lower()
        results = []
        for tx in txs:
            tx_date = tx.get("transaction_date") or tx.get("created_at", "")[:10]
            if customer_id and tx.get("customer_id") != customer_id:
                continue
            if tx_type and tx.get("transaction_type") != tx_type:
                continue
            if start_date and tx_date < start_date:
                continue
            if end_date and tx_date > end_date:
                continue
            if q:
                haystack = (
                    f"{tx.get('transaction_id', '')} {tx.get('customer_id', '')} "
                    f"{tx.get('customer_name', '')} {tx.get('account_number', '')} "
                    f"{tx.get('category', '')} {tx.get('description', '')}"
                ).lower()
                if q not in haystack:
                    continue
            tx["amount"] = round(float(tx.get("amount", 0)), 2)
            tx["balance_after"] = round(float(tx.get("balance_after", 0)), 2)
            results.append(tx)

        results.sort(key=lambda t: (t.get("transaction_date", ""), t.get("created_at", "")), reverse=True)
        return results

    def get_transaction(self, transaction_id: str) -> dict[str, Any]:
        tid = (transaction_id or "").strip()
        if not tid:
            raise NotFoundError("Transaction ID is required.")

        if self.mode == "dynamodb":
            resp = self._transactions_table.get_item(Key={"transaction_id": tid})
            item = resp.get("Item")
            if not item:
                raise NotFoundError(f"Transaction '{tid}' not found.")
            tx = deserialize_from_dynamo(item)
        else:
            with self._lock:
                item = self._mem_transactions.get(tid)
                if not item:
                    raise NotFoundError(f"Transaction '{tid}' not found.")
                tx = dict(item)

        tx["amount"] = round(float(tx.get("amount", 0)), 2)
        tx["balance_after"] = round(float(tx.get("balance_after", 0)), 2)
        return tx

    def _apply_balance_delta(self, customer_id: str, delta: float, now: str) -> float:
        """Atomically add or subtract a balance delta on a customer account."""
        if delta == 0:
            return self.get_customer(customer_id)["balance"]

        if self.mode == "dynamodb":
            dec_abs = to_decimal(abs(delta))
            try:
                if delta > 0:
                    resp = self._customers_table.update_item(
                        Key={"customer_id": customer_id},
                        UpdateExpression="SET balance = balance + :amt, updated_at = :u",
                        ExpressionAttributeValues={":amt": dec_abs, ":u": now},
                        ReturnValues="ALL_NEW",
                    )
                else:
                    resp = self._customers_table.update_item(
                        Key={"customer_id": customer_id},
                        UpdateExpression="SET balance = balance - :amt, updated_at = :u",
                        ConditionExpression="balance >= :amt",
                        ExpressionAttributeValues={":amt": dec_abs, ":u": now},
                        ReturnValues="ALL_NEW",
                    )
                return round(float(deserialize_from_dynamo(resp["Attributes"]["balance"])), 2)
            except ClientError as exc:
                if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                    cust = self.get_customer(customer_id)
                    raise ValidationError(
                        f"Insufficient balance for {cust['full_name']} ({cust['account_number']}). "
                        f"Available: ₹{cust['balance']:,.2f}"
                    ) from exc
                raise

        with self._lock:
            cust = self._mem_customers.get(customer_id)
            if not cust:
                raise NotFoundError(f"Customer '{customer_id}' not found.")
            new_bal = round(float(cust.get("balance", 0)) + delta, 2)
            if new_bal < 0:
                raise ValidationError(
                    f"Insufficient balance for {cust['full_name']} ({cust['account_number']}). "
                    f"Available: ₹{float(cust.get('balance', 0)):,.2f}"
                )
            cust["balance"] = new_bal
            cust["updated_at"] = now
            return new_bal

    def create_transaction(self, payload: dict[str, Any]) -> dict[str, Any]:
        cleaned = self._validate_transaction_payload(payload)
        cust = self.get_customer(cleaned["customer_id"])
        if cust.get("status") != "Active":
            raise ValidationError(f"Customer '{cust['full_name']}' is Inactive and cannot transact.")

        now = now_utc_iso()
        delta = cleaned["amount"] if cleaned["transaction_type"] == "Deposit" else -cleaned["amount"]
        new_balance = self._apply_balance_delta(cust["customer_id"], delta, now)

        tx_id = generate_id("TXN")
        created_at = f"{cleaned['transaction_date']}T{now[11:]}"
        tx_item = {
            "transaction_id": tx_id,
            "customer_id": cust["customer_id"],
            "customer_name": cust["full_name"],
            "account_number": cust["account_number"],
            "account_type": cust["account_type"],
            "transaction_type": cleaned["transaction_type"],
            "category": cleaned["category"],
            "amount": cleaned["amount"],
            "balance_after": new_balance,
            "description": cleaned["description"],
            "transaction_date": cleaned["transaction_date"],
            "created_at": created_at,
            "updated_at": now,
        }

        if self.mode == "dynamodb":
            self._transactions_table.put_item(Item=serialize_for_dynamo(tx_item))
        else:
            with self._lock:
                self._mem_transactions[tx_id] = tx_item

        return tx_item

    def update_transaction(self, transaction_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        old_tx = self.get_transaction(transaction_id)
        cleaned = self._validate_transaction_payload(payload)
        new_cust = self.get_customer(cleaned["customer_id"])
        now = now_utc_iso()

        old_delta = (
            float(old_tx["amount"])
            if old_tx["transaction_type"] == "Deposit"
            else -float(old_tx["amount"])
        )
        new_delta = (
            cleaned["amount"] if cleaned["transaction_type"] == "Deposit" else -cleaned["amount"]
        )

        if old_tx["customer_id"] == cleaned["customer_id"]:
            net_delta = round(new_delta - old_delta, 2)
            new_balance = self._apply_balance_delta(cleaned["customer_id"], net_delta, now)
        else:
            # Verify both customer accounts remain non-negative before mutating
            old_cust = self.get_customer(old_tx["customer_id"])
            if round(old_cust["balance"] - old_delta, 2) < 0:
                raise ValidationError(
                    f"Cannot reassign transaction: reversing it would leave {old_cust['full_name']} with a negative balance."
                )
            if round(new_cust["balance"] + new_delta, 2) < 0:
                raise ValidationError(
                    f"Insufficient balance in {new_cust['full_name']}'s account for this withdrawal."
                )
            self._apply_balance_delta(old_tx["customer_id"], -old_delta, now)
            new_balance = self._apply_balance_delta(cleaned["customer_id"], new_delta, now)

        updated_tx = {
            "transaction_id": old_tx["transaction_id"],
            "customer_id": new_cust["customer_id"],
            "customer_name": new_cust["full_name"],
            "account_number": new_cust["account_number"],
            "account_type": new_cust["account_type"],
            "transaction_type": cleaned["transaction_type"],
            "category": cleaned["category"],
            "amount": cleaned["amount"],
            "balance_after": new_balance,
            "description": cleaned["description"],
            "transaction_date": cleaned["transaction_date"],
            "created_at": f"{cleaned['transaction_date']}T{old_tx.get('created_at', now)[11:]}",
            "updated_at": now,
        }

        if self.mode == "dynamodb":
            self._transactions_table.put_item(Item=serialize_for_dynamo(updated_tx))
        else:
            with self._lock:
                self._mem_transactions[old_tx["transaction_id"]] = updated_tx

        return updated_tx

    def delete_transaction(self, transaction_id: str) -> dict[str, Any]:
        tx = self.get_transaction(transaction_id)
        now = now_utc_iso()
        reversal_delta = -float(tx["amount"]) if tx["transaction_type"] == "Deposit" else float(tx["amount"])

        try:
            self.get_customer(tx["customer_id"])
            self._apply_balance_delta(tx["customer_id"], reversal_delta, now)
        except NotFoundError:
            # Customer already deleted; safe to delete orphaned transaction
            pass

        if self.mode == "dynamodb":
            self._transactions_table.delete_item(Key={"transaction_id": tx["transaction_id"]})
        else:
            with self._lock:
                self._mem_transactions.pop(tx["transaction_id"], None)

        return tx


db = BankingDataStore()


# ---------------------------------------------------------------------------
# Analytics & Financial Reporting Engine
# ---------------------------------------------------------------------------
def _summarize_txs(txs: list[dict[str, Any]]) -> dict[str, Any]:
    deposits = [float(t.get("amount", 0)) for t in txs if t.get("transaction_type") == "Deposit"]
    withdrawals = [float(t.get("amount", 0)) for t in txs if t.get("transaction_type") == "Withdrawal"]
    total_income = round(sum(deposits), 2)
    total_exp = round(sum(withdrawals), 2)
    net_flow = round(total_income - total_exp, 2)
    retention_pct = round((net_flow / total_income) * 100, 1) if total_income > 0 else 0.0
    return {
        "transaction_count": len(txs),
        "income_count": len(deposits),
        "expenditure_count": len(withdrawals),
        "total_deposits": total_income,
        "total_withdrawals": total_exp,
        "total_volume": round(total_income + total_exp, 2),
        "net_cash_flow": net_flow,
        "retention_rate_pct": retention_pct,
    }


def _month_label(ym: str) -> str:
    try:
        return datetime.strptime(ym, "%Y-%m").strftime("%b %Y")
    except ValueError:
        return ym


def build_dashboard_summary() -> dict[str, Any]:
    customers = db.list_customers()
    transactions = db.list_transactions()
    summary = _summarize_txs(transactions)
    total_balance = round(sum(float(c.get("balance", 0)) for c in customers), 2)

    monthly_map: dict[str, dict[str, float]] = defaultdict(lambda: {"deposits": 0.0, "withdrawals": 0.0})
    for tx in transactions:
        ym = (tx.get("transaction_date") or tx.get("created_at", ""))[:7]
        if len(ym) != 7:
            continue
        amt = float(tx.get("amount", 0))
        if tx.get("transaction_type") == "Deposit":
            monthly_map[ym]["deposits"] += amt
        else:
            monthly_map[ym]["withdrawals"] += amt

    months = sorted(monthly_map.keys())[-6:]
    current_ym = today_utc_str()[:7]
    current_month_txs = [
        t for t in transactions if (t.get("transaction_date") or "")[:7] == current_ym
    ]

    return {
        "kpis": {
            "total_customers": len(customers),
            "active_customers": sum(1 for c in customers if c.get("status") == "Active"),
            "total_balance": total_balance,
            "total_transactions": summary["transaction_count"],
            "total_transaction_amount": summary["total_volume"],
            "total_deposits": summary["total_deposits"],
            "deposit_count": summary["income_count"],
            "total_withdrawals": summary["total_withdrawals"],
            "withdrawal_count": summary["expenditure_count"],
            "net_cash_flow": summary["net_cash_flow"],
        },
        "recent_transactions": transactions[:8],
        "monthly_overview": {
            "labels": [_month_label(m) for m in months],
            "deposits": [round(monthly_map[m]["deposits"], 2) for m in months],
            "withdrawals": [round(monthly_map[m]["withdrawals"], 2) for m in months],
        },
        "current_month_report": {
            "month_label": _month_label(current_ym),
            "summary": _summarize_txs(current_month_txs),
        },
    }


def build_analytics_payload() -> dict[str, Any]:
    customers = db.list_customers()
    transactions = db.list_transactions()
    now = datetime.now(timezone.utc).date()

    # 1. Daily Analytics (last 14 days)
    daily_keys = [(now - timedelta(days=offset)).strftime("%Y-%m-%d") for offset in range(13, -1, -1)]
    daily_map = {k: {"deposits": 0.0, "withdrawals": 0.0, "count": 0} for k in daily_keys}

    # 2. Weekly Analytics (last 8 ISO weeks)
    weekly_keys: list[str] = []
    seen_weeks = set()
    for offset in range(55, -1, -1):
        dt = now - timedelta(days=offset)
        iso = dt.isocalendar()
        wk = f"{iso[0]}-W{iso[1]:02d}"
        if wk not in seen_weeks:
            seen_weeks.add(wk)
            weekly_keys.append(wk)
    weekly_keys = weekly_keys[-8:]
    weekly_map = {k: {"deposits": 0.0, "withdrawals": 0.0, "count": 0} for k in weekly_keys}

    # 3. Monthly Analytics (all months present)
    monthly_map: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"deposits": 0.0, "withdrawals": 0.0, "count": 0}
    )

    # 4. Category & Customer aggregates
    category_map: dict[str, dict[str, float]] = defaultdict(lambda: {"deposits": 0.0, "withdrawals": 0.0})
    cust_vol_map: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"deposits": 0.0, "withdrawals": 0.0, "count": 0}
    )

    for tx in transactions:
        tx_date = (tx.get("transaction_date") or tx.get("created_at", ""))[:10]
        amt = float(tx.get("amount", 0))
        is_dep = tx.get("transaction_type") == "Deposit"
        cat = tx.get("category") or "Other"
        cid = tx.get("customer_id", "")

        if tx_date in daily_map:
            daily_map[tx_date]["count"] += 1
            daily_map[tx_date]["deposits" if is_dep else "withdrawals"] += amt

        try:
            iso = datetime.strptime(tx_date, "%Y-%m-%d").date().isocalendar()
            wk = f"{iso[0]}-W{iso[1]:02d}"
            if wk in weekly_map:
                weekly_map[wk]["count"] += 1
                weekly_map[wk]["deposits" if is_dep else "withdrawals"] += amt
        except ValueError:
            pass

        ym = tx_date[:7]
        if len(ym) == 7:
            monthly_map[ym]["count"] += 1
            monthly_map[ym]["deposits" if is_dep else "withdrawals"] += amt

        category_map[cat]["deposits" if is_dep else "withdrawals"] += amt
        cust_vol_map[cid]["count"] += 1
        cust_vol_map[cid]["deposits" if is_dep else "withdrawals"] += amt

    def _series_from_map(keys: list[str], source: dict[str, dict[str, Any]], label_fn=None) -> dict[str, Any]:
        return {
            "labels": [label_fn(k) if label_fn else k for k in keys],
            "deposits": [round(source[k]["deposits"], 2) for k in keys],
            "withdrawals": [round(source[k]["withdrawals"], 2) for k in keys],
            "net_flow": [round(source[k]["deposits"] - source[k]["withdrawals"], 2) for k in keys],
            "counts": [source[k]["count"] for k in keys],
        }

    month_keys = sorted(monthly_map.keys())
    acct_type_stats = {t: {"customers": 0, "balance": 0.0} for t in ACCOUNT_TYPES}
    cust_lookup = {c["customer_id"]: c for c in customers}
    for c in customers:
        at = c.get("account_type", "Savings")
        bucket = acct_type_stats.setdefault(at, {"customers": 0, "balance": 0.0})
        bucket["customers"] += 1
        bucket["balance"] = round(bucket["balance"] + float(c.get("balance", 0)), 2)

    top_customers = []
    for cid, stats in cust_vol_map.items():
        c = cust_lookup.get(cid, {})
        vol = round(stats["deposits"] + stats["withdrawals"], 2)
        top_customers.append(
            {
                "customer_id": cid,
                "full_name": c.get("full_name", "Removed Customer"),
                "account_number": c.get("account_number", "--"),
                "account_type": c.get("account_type", "--"),
                "tx_count": stats["count"],
                "deposits": round(stats["deposits"], 2),
                "withdrawals": round(stats["withdrawals"], 2),
                "volume": vol,
                "balance": round(float(c.get("balance", 0)), 2),
            }
        )
    top_customers.sort(key=lambda x: x["volume"], reverse=True)

    sorted_cats = sorted(
        category_map.keys(),
        key=lambda c: category_map[c]["deposits"] + category_map[c]["withdrawals"],
        reverse=True,
    )

    overall = _summarize_txs(transactions)
    total_vol = overall["total_volume"]

    return {
        "periods": {
            "daily": _series_from_map(daily_keys, daily_map, lambda d: d[5:]),
            "weekly": _series_from_map(weekly_keys, weekly_map),
            "monthly": _series_from_map(month_keys, monthly_map, _month_label),
        },
        "deposit_vs_withdrawal": {
            "total_deposits": overall["total_deposits"],
            "total_withdrawals": overall["total_withdrawals"],
            "deposit_count": overall["income_count"],
            "withdrawal_count": overall["expenditure_count"],
            "avg_deposit": round(overall["total_deposits"] / overall["income_count"], 2)
            if overall["income_count"]
            else 0.0,
            "avg_withdrawal": round(overall["total_withdrawals"] / overall["expenditure_count"], 2)
            if overall["expenditure_count"]
            else 0.0,
            "deposit_share_pct": round((overall["total_deposits"] / total_vol) * 100, 1) if total_vol else 0.0,
            "withdrawal_share_pct": round((overall["total_withdrawals"] / total_vol) * 100, 1)
            if total_vol
            else 0.0,
        },
        "categories": {
            "labels": sorted_cats,
            "deposits": [round(category_map[c]["deposits"], 2) for c in sorted_cats],
            "withdrawals": [round(category_map[c]["withdrawals"], 2) for c in sorted_cats],
        },
        "account_types": {
            "labels": list(acct_type_stats.keys()),
            "customer_counts": [acct_type_stats[t]["customers"] for t in acct_type_stats],
            "balances": [acct_type_stats[t]["balance"] for t in acct_type_stats],
        },
        "top_customers": top_customers[:6],
    }


def build_report(
    report_type: str,
    report_date: str | None = None,
    year_month: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    customer_id: str | None = None,
) -> dict[str, Any]:
    """Generate Daily, Weekly, Monthly, or Income & Expenditure financial reports."""
    rtype = (report_type or "monthly").strip().lower()
    cid = (customer_id or "").strip() or None

    if rtype == "daily":
        target = validate_date_str(report_date, default_today=True)
        txs = db.list_transactions(customer_id=cid, start_date=target, end_date=target)
        return {
            "report_type": "daily",
            "period_label": target,
            "summary": _summarize_txs(txs),
            "rows": txs,
        }

    if rtype == "weekly":
        anchor_str = validate_date_str(report_date, default_today=True)
        anchor = datetime.strptime(anchor_str, "%Y-%m-%d").date()
        week_start = (anchor - timedelta(days=6)).strftime("%Y-%m-%d")
        txs = db.list_transactions(customer_id=cid, start_date=week_start, end_date=anchor_str)
        return {
            "report_type": "weekly",
            "period_label": f"{week_start} to {anchor_str} (7-Day Window)",
            "summary": _summarize_txs(txs),
            "rows": txs,
        }

    if rtype == "monthly":
        ym = (year_month or "").strip() or today_utc_str()[:7]
        try:
            parsed = datetime.strptime(ym, "%Y-%m")
        except ValueError as exc:
            raise ValidationError("Month must be in YYYY-MM format.") from exc
        all_txs = db.list_transactions(customer_id=cid)
        txs = [t for t in all_txs if (t.get("transaction_date") or "").startswith(ym)]
        return {
            "report_type": "monthly",
            "period_label": parsed.strftime("%B %Y"),
            "year_month": ym,
            "summary": _summarize_txs(txs),
            "rows": txs,
        }

    if rtype == "income_expenditure":
        txs = db.list_transactions(customer_id=cid, start_date=start_date or None, end_date=end_date or None)
        cat_map: dict[str, dict[str, Any]] = defaultdict(
            lambda: {"category": "", "income": 0.0, "expenditure": 0.0, "count": 0}
        )
        for tx in txs:
            cat = tx.get("category") or "Other"
            cat_map[cat]["category"] = cat
            cat_map[cat]["count"] += 1
            amt = float(tx.get("amount", 0))
            if tx.get("transaction_type") == "Deposit":
                cat_map[cat]["income"] = round(cat_map[cat]["income"] + amt, 2)
            else:
                cat_map[cat]["expenditure"] = round(cat_map[cat]["expenditure"] + amt, 2)

        breakdown = []
        for entry in cat_map.values():
            entry["net"] = round(entry["income"] - entry["expenditure"], 2)
            breakdown.append(entry)
        breakdown.sort(key=lambda r: r["income"] + r["expenditure"], reverse=True)

        range_label = (
            f"{start_date or 'Start'} to {end_date or 'Present'}"
            if (start_date or end_date)
            else "All Recorded Periods"
        )
        return {
            "report_type": "income_expenditure",
            "period_label": range_label,
            "summary": _summarize_txs(txs),
            "breakdown": breakdown,
            "rows": txs,
        }

    raise ValidationError("Invalid report type. Choose daily, weekly, monthly, or income_expenditure.")


# ---------------------------------------------------------------------------
# Flask Routes & REST JSON API
# ---------------------------------------------------------------------------
@app.errorhandler(ValidationError)
def handle_validation_error(exc: ValidationError):
    return jsonify({"error": str(exc)}), 400


@app.errorhandler(NotFoundError)
def handle_not_found_error(exc: NotFoundError):
    return jsonify({"error": str(exc)}), 404


@app.errorhandler(500)
def handle_server_error(exc: Exception):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Unexpected server error occurred."}), 500
    return f"<h3>Internal Server Error</h3><p>{exc}</p>", 500


@app.route("/")
def index():
    return render_template(
        "index.html",
        app_name=APP_NAME,
        today=today_utc_str(),
        current_month=today_utc_str()[:7],
        account_types=ACCOUNT_TYPES,
        customer_statuses=CUSTOMER_STATUSES,
        transaction_types=TRANSACTION_TYPES,
        transaction_categories=TRANSACTION_CATEGORIES,
    )


@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify(db.get_health())


@app.route("/api/dashboard", methods=["GET"])
def api_dashboard():
    return jsonify(build_dashboard_summary())


@app.route("/api/customers", methods=["GET"])
def api_list_customers():
    customers = db.list_customers(
        search=request.args.get("search"),
        account_type=request.args.get("account_type"),
        status=request.args.get("status"),
    )
    return jsonify({"customers": customers})


@app.route("/api/customers", methods=["POST"])
def api_create_customer():
    payload = request.get_json(silent=True) or {}
    customer = db.create_customer(payload)
    return jsonify({"message": "Demo customer created successfully.", "customer": customer}), 201


@app.route("/api/customers/<customer_id>", methods=["GET"])
def api_get_customer(customer_id: str):
    cust = db.get_customer(customer_id)
    txs = db.list_transactions(customer_id=customer_id)
    return jsonify({"customer": cust, "transactions": txs})


@app.route("/api/customers/<customer_id>", methods=["PUT"])
def api_update_customer(customer_id: str):
    payload = request.get_json(silent=True) or {}
    customer = db.update_customer(customer_id, payload)
    return jsonify({"message": "Customer updated successfully.", "customer": customer})


@app.route("/api/customers/<customer_id>", methods=["DELETE"])
def api_delete_customer(customer_id: str):
    res = db.delete_customer(customer_id)
    return jsonify(
        {
            "message": (
                f"Deleted customer {res['deleted_customer']['full_name']} "
                f"and {res['deleted_transactions_count']} linked transaction(s)."
            )
        }
    )


@app.route("/api/transactions", methods=["GET"])
def api_list_transactions():
    txs = db.list_transactions(
        search=request.args.get("search"),
        tx_type=request.args.get("type"),
        customer_id=request.args.get("customer_id"),
        start_date=request.args.get("start_date"),
        end_date=request.args.get("end_date"),
    )
    return jsonify({"transactions": txs})


@app.route("/api/transactions", methods=["POST"])
def api_create_transaction():
    payload = request.get_json(silent=True) or {}
    tx = db.create_transaction(payload)
    return jsonify({"message": f"{tx['transaction_type']} recorded successfully.", "transaction": tx}), 201


@app.route("/api/transactions/<transaction_id>", methods=["PUT"])
def api_update_transaction(transaction_id: str):
    payload = request.get_json(silent=True) or {}
    tx = db.update_transaction(transaction_id, payload)
    return jsonify({"message": f"Transaction {tx['transaction_id']} updated successfully.", "transaction": tx})


@app.route("/api/transactions/<transaction_id>", methods=["DELETE"])
def api_delete_transaction(transaction_id: str):
    tx = db.delete_transaction(transaction_id)
    return jsonify({"message": f"Transaction {tx['transaction_id']} deleted and balance adjusted."})


@app.route("/api/analytics", methods=["GET"])
def api_analytics():
    return jsonify(build_analytics_payload())


@app.route("/api/reports", methods=["GET"])
def api_reports():
    report = build_report(
        report_type=request.args.get("type", "monthly"),
        report_date=request.args.get("date"),
        year_month=request.args.get("month"),
        start_date=request.args.get("start_date"),
        end_date=request.args.get("end_date"),
        customer_id=request.args.get("customer_id"),
    )
    return jsonify(report)


@app.route("/api/reports/export", methods=["GET"])
def api_reports_export():
    report = build_report(
        report_type=request.args.get("type", "monthly"),
        report_date=request.args.get("date"),
        year_month=request.args.get("month"),
        start_date=request.args.get("start_date"),
        end_date=request.args.get("end_date"),
        customer_id=request.args.get("customer_id"),
    )
    output = io.StringIO()
    writer = csv.writer(output)

    if report["report_type"] == "income_expenditure":
        writer.writerow(["Category", "Transactions", "Income / Deposits (INR)", "Expenditure / Withdrawals (INR)", "Net Flow (INR)"])
        for row in report["breakdown"]:
            writer.writerow(
                [
                    safe_csv_cell(row["category"]),
                    row["count"],
                    f"{row['income']:.2f}",
                    f"{row['expenditure']:.2f}",
                    f"{row['net']:.2f}",
                ]
            )
    else:
        writer.writerow(
            [
                "Transaction ID",
                "Date",
                "Customer ID",
                "Customer Name",
                "Account Number",
                "Type",
                "Category",
                "Amount (INR)",
                "Balance After (INR)",
                "Description",
            ]
        )
        for tx in report["rows"]:
            writer.writerow(
                [
                    safe_csv_cell(tx.get("transaction_id")),
                    safe_csv_cell(tx.get("transaction_date")),
                    safe_csv_cell(tx.get("customer_id")),
                    safe_csv_cell(tx.get("customer_name")),
                    safe_csv_cell(tx.get("account_number")),
                    safe_csv_cell(tx.get("transaction_type")),
                    safe_csv_cell(tx.get("category")),
                    f"{float(tx.get('amount', 0)):.2f}",
                    f"{float(tx.get('balance_after', 0)):.2f}",
                    safe_csv_cell(tx.get("description")),
                ]
            )

    s = report["summary"]
    writer.writerow([])
    writer.writerow(["Period", "Total Income (Deposits)", "Total Expenditure (Withdrawals)", "Net Cash Flow", "Transactions"])
    writer.writerow(
        [
            safe_csv_cell(report["period_label"]),
            f"{s['total_deposits']:.2f}",
            f"{s['total_withdrawals']:.2f}",
            f"{s['net_cash_flow']:.2f}",
            s["transaction_count"],
        ]
    )

    filename = f"cloudbank_{report['report_type']}_report.csv"
    return Response(
        output.getvalue(),
        mimetype="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.route("/api/system/seed", methods=["POST"])
def api_seed_data():
    counts = db.seed_demo_data(force=True)
    return jsonify(
        {
            "message": f"Sample dataset restored ({counts['customers']} customers, {counts['transactions']} transactions)."
        }
    )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    debug = os.environ.get("FLASK_DEBUG", "false").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug)
