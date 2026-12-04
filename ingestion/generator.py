"""Deterministic synthetic multi-partner event and segment generator."""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import random
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

logger = logging.getLogger(__name__)

PARTNERS = ("PARTNER_ALPHA", "PARTNER_BETA", "PARTNER_GAMMA")
SEGMENTS = ("HIGH_VALUE_RETAIL", "CHURN_RISK", "NEW_SUBSCRIBER", "SMALL_COHORT_VIP")
EVENT_TYPES = ("impression", "click", "conversion")
CAMPAIGNS = ("CMP_2026_Q4_A", "CMP_2026_Q4_B")


@dataclass(frozen=True, slots=True)
class PartnerEvent:
    """Normalized partner telemetry event ready for JSONL landing."""

    event_id: str
    partner_id: str
    user_email: str
    event_type: str
    campaign_id: str
    revenue_usd: float | None
    event_ts_utc: str


@dataclass(frozen=True, slots=True)
class CustomerSegment:
    """Partner customer segment record with explicit consent flag."""

    partner_id: str
    customer_email: str
    segment_name: str
    consent_opt_in: bool
    updated_at_utc: str


def deterministic_user_email(user_idx: int) -> str:
    """Create a deterministic synthetic email address for overlap simulation."""
    digest = hashlib.sha1(f"user-{user_idx}".encode()).hexdigest()[:8]
    return f"User.{user_idx}.{digest}@example-partner.test"


def generate_datasets(
    output_dir: Path,
    *,
    num_users: int = 240,
    num_events: int = 900,
    seed: int = 42,
    base_time: datetime | None = None,
) -> tuple[Path, Path]:
    """Generate JSONL partner events and CSV customer segments.

    Args:
        output_dir: Destination directory for landing files.
        num_users: Total synthetic user pool shared across partners.
        num_events: Number of event records to generate.
        seed: PRNG seed for reproducible outputs.
        base_time: Reference UTC timestamp for event generation.

    Returns:
        Tuple of ``(events_jsonl_path, segments_csv_path)``.
    """
    if num_users <= 0 or num_events <= 0:
        raise ValueError("num_users and num_events must be positive integers.")

    output_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    ref_ts = base_time or datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

    user_emails = [deterministic_user_email(i) for i in range(num_users)]
    segments: list[CustomerSegment] = []

    for idx, email in enumerate(user_emails):
        # Assign overlapping segments across PARTNER_ALPHA and PARTNER_BETA
        # while keeping SMALL_COHORT_VIP below k=50 to test privacy thresholding.
        segment = "SMALL_COHORT_VIP" if idx < 15 else SEGMENTS[(idx % (len(SEGMENTS) - 1))]
        consent = idx % 10 != 0  # 90% opted in
        for partner in ("PARTNER_ALPHA", "PARTNER_BETA"):
            if partner == "PARTNER_BETA" and idx % 3 == 0:
                continue
            segments.append(
                CustomerSegment(
                    partner_id=partner,
                    customer_email=email,
                    segment_name=segment,
                    consent_opt_in=consent,
                    updated_at_utc=(ref_ts - timedelta(days=idx % 7)).isoformat(),
                )
            )

    events: list[PartnerEvent] = []
    for i in range(num_events):
        email = user_emails[rng.randrange(num_users)]
        partner = PARTNERS[i % len(PARTNERS)]
        event_type = EVENT_TYPES[rng.randrange(len(EVENT_TYPES))]
        revenue = round(rng.uniform(15.0, 250.0), 2) if event_type == "conversion" else None
        event_ts = ref_ts - timedelta(hours=rng.randrange(0, 96))
        event_id = hashlib.sha256(f"{seed}:{i}:{partner}:{email}".encode()).hexdigest()[:24]
        events.append(
            PartnerEvent(
                event_id=event_id,
                partner_id=partner,
                user_email=email,
                event_type=event_type,
                campaign_id=CAMPAIGNS[i % len(CAMPAIGNS)],
                revenue_usd=revenue,
                event_ts_utc=event_ts.isoformat(),
            )
        )

    events_path = output_dir / "partner_events.jsonl"
    with events_path.open("w", encoding="utf-8") as fh:
        for evt in events:
            fh.write(json.dumps(asdict(evt)) + "\n")

    segments_path = output_dir / "customer_segments.csv"
    with segments_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "partner_id",
                "customer_email",
                "segment_name",
                "consent_opt_in",
                "updated_at_utc",
            ],
        )
        writer.writeheader()
        for seg in segments:
            writer.writerow(asdict(seg))

    logger.info(
        "Generated %d events (%s) and %d segment rows (%s)",
        len(events),
        events_path,
        len(segments),
        segments_path,
    )
    return events_path, segments_path
