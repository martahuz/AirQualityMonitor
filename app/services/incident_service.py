from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from sqlalchemy import select, text
from sqlalchemy.orm import Session
from app.database import SessionLocal
from app.models.air_quality import AirQualityRecord
from app.models.incident import PollutionIncident
from app.models.threshold import ThresholdStandard
from app.models.station import MonitoringStation

POLLUTANTS = ("pm2_5", "pm10", "no2", "o3")
SMOG_THRESHOLD = Decimal("2")

@dataclass
class IncidentData:
    detected_at: datetime
    measured_value: Decimal
    threshold_value: Decimal
    resolved_at: datetime | None = None

def get_thresholds(session: Session) -> dict:
    rows = session.scalars(
        select(ThresholdStandard)
    ).all()

    thresholds = {
        row.pollutant: row for row in rows
    }

    if not set(POLLUTANTS).issubset(thresholds):
        raise ValueError("Missing threshold standards")

    thresholds = {
        pollutant: thresholds[pollutant]
        for pollutant in POLLUTANTS
    }

    for row in thresholds.values():
        if not 0 <= row.warning_threshold < row.critical_threshold:
            raise ValueError(
                f"Invalid thresholds: {row.pollutant}"
            )

    return thresholds

def detect_smog(record, thresholds: dict) -> Decimal | None:
    critical = 0
    missing = 0

    for pollutant, threshold in thresholds.items():
        value = getattr(record, pollutant)

        if value is None:
            missing += 1

        elif value >= threshold.critical_threshold:
            critical += 1

    if critical < SMOG_THRESHOLD <= critical + missing:
        return None

    return Decimal(critical)

def get_records(session: Session, station_id: int) -> list:
    return list(
        session.scalars(
            select(AirQualityRecord)
            .where(
                AirQualityRecord.station_id == station_id
            )
            .order_by(AirQualityRecord.recorded_at)
        ).all()
    )

def build_incidents(
    samples,
    threshold,
    previous=None
) -> list[IncidentData]:

    incidents = []
    active = None

    if previous is not None:
        active = IncidentData(
            detected_at=previous.detected_at,
            measured_value=previous.measured_value,
            threshold_value=previous.threshold_value
        )

        incidents.append(active)

    for recorded_at, value in samples:

        if value is None:
            continue

        if value >= threshold:

            if active is None:
                active = IncidentData(
                    detected_at=recorded_at,
                    measured_value=value,
                    threshold_value=threshold
                )

                incidents.append(active)

            else:
                active.measured_value = max(
                    active.measured_value,
                    value
                )

        elif active is not None:
            active.resolved_at = recorded_at
            active = None

    return incidents

def _overlaps(old, new) -> bool:

    if (
        old.resolved_at is not None
        and old.resolved_at <= old.detected_at
    ):
        return False

    if (
        new.resolved_at is not None
        and new.resolved_at <= new.detected_at
    ):
        return False

    return (
        (
            old.resolved_at is None
            or new.detected_at < old.resolved_at
        )
        and
        (
            new.resolved_at is None
            or old.detected_at < new.resolved_at
        )
    )

def synchronize_incidents(
    session,
    station_id,
    pollutant,
    samples,
    threshold,
    statistics
):
    if not samples or all(
        value is None for _, value in samples
    ):
        return

    first = samples[0][0]

    existing = session.scalars(
        select(PollutionIncident)
        .where(
            PollutionIncident.station_id == station_id,
            PollutionIncident.pollutant == pollutant
        )
        .order_by(
            PollutionIncident.detected_at,
            PollutionIncident.id
        )
    ).all()

    def report_conflict(reason):
        statistics["conflicts"].append({
            "station_id": station_id,
            "pollutant": pollutant,
            "reason": reason
        })

    relevant = [
        row for row in existing
        if row.resolved_at is None
           or (
                   row.resolved_at > first
                   and row.resolved_at > row.detected_at
           )
    ]

    preceding = [
        row for row in relevant
        if row.detected_at < first
    ]

    previous = None

    if len(preceding) == 1:
        previous = preceding[0]
    elif len(preceding) > 1:
        report_conflict(
            "overlapping historical incidents"
        )

    detected = build_incidents(
        samples,
        threshold,
        previous
    )

    matches = {}
    used = set()

    for i, data in enumerate(detected):

        exact = [
            row for row in relevant
            if row.id not in used
            and row.detected_at == data.detected_at
        ]

        if len(exact) == 1:
            matches[i] = exact[0]
            used.add(exact[0].id)

    for i, data in enumerate(detected):

        if i in matches:
            continue

        candidates = []

        for row in relevant:
            if row.id in used or not _overlaps(row, data):
                continue
            same_end = (
                    row.resolved_at is not None
                    and row.resolved_at == data.resolved_at
            )

            separated = any(
                row.detected_at <= recorded_at < data.detected_at
                and value is not None
                and value < threshold
                for recorded_at, value in samples
            )

            if same_end or not separated:
                candidates.append(row)

        if len(candidates) == 1:
            matches[i] = candidates[0]
            used.add(candidates[0].id)
    for row in relevant:

        if row.id in used:
            continue

        report_conflict(
            f"historical incident {row.id} requires review"
        )

        if row.resolved_at is None:

            resolved_at = next(
                (
                    recorded_at
                    for recorded_at, value in samples
                    if recorded_at >= row.detected_at
                    and value is not None
                    and value < threshold
                ),
                None
            )

            if resolved_at is not None:
                row.resolved_at = resolved_at
                statistics["resolved"] += 1
                statistics["updated"] += 1

    session.flush()

    ordered = sorted(
        enumerate(detected),
        key=lambda item: item[1].resolved_at is None
    )

    for i, data in ordered:

        row = matches.get(i)
        conflicting = [
            other for other in existing
            if other is not row
            and _overlaps(other, data)
        ]

        if conflicting:
            report_conflict(
                "incident overlaps an existing historical incident"
            )
            continue

        if row is None:

            row = PollutionIncident(
                station_id=station_id,
                pollutant=pollutant,
                detected_at=data.detected_at,
                resolved_at=data.resolved_at,
                measured_value=data.measured_value,
                threshold_value=data.threshold_value
            )

            session.add(row)
            existing.append(row)

            statistics["created"] += 1
            if pollutant == "smog":
                statistics["smog_created"] += 1

        elif (
            row.detected_at != data.detected_at
            or row.resolved_at != data.resolved_at
            or row.measured_value != data.measured_value
            or row.threshold_value != data.threshold_value
        ):

            if (
                row.resolved_at is None
                and data.resolved_at is not None
            ):
                statistics["resolved"] += 1

            row.detected_at = data.detected_at
            row.resolved_at = data.resolved_at
            row.measured_value = data.measured_value
            row.threshold_value = data.threshold_value

            statistics["updated"] += 1

        session.flush()

def _lock(session: Session) -> None:
    session.execute(
        text("SELECT pg_advisory_xact_lock(5005)")
    )

def detect_incidents(
    station_ids: list[int] | None = None,
    session: Session | None = None
) -> dict:

    owns_session = session is None
    db = SessionLocal() if owns_session else session

    statistics = {
        "processed": 0,
        "created": 0,
        "updated": 0,
        "resolved": 0,
        "smog_created": 0,
        "conflicts": []
    }

    try:
        _lock(db)

        thresholds = get_thresholds(db)

        if station_ids is None:
            station_ids = list(
                db.scalars(
                    select(
                        AirQualityRecord.station_id
                    ).distinct()
                ).all()
            )

        for station_id in sorted(set(station_ids)):
            records = get_records(db, station_id)
            statistics["processed"] += len(records)
            for pollutant, threshold in thresholds.items():
                samples = [
                    (
                        record.recorded_at,
                        getattr(record, pollutant)
                    )
                    for record in records
                ]
                synchronize_incidents(
                    db,
                    station_id,
                    pollutant,
                    samples,
                    threshold.critical_threshold,
                    statistics
                )
            samples = [
                (
                    record.recorded_at,
                    detect_smog(record, thresholds)
                )
                for record in records
            ]
            synchronize_incidents(
                db,
                station_id,
                "smog",
                samples,
                SMOG_THRESHOLD,
                statistics
            )

        if owns_session:
            db.commit()

        return statistics

    except Exception:

        if owns_session:
            db.rollback()

        raise

    finally:

        if owns_session:
            db.close()
