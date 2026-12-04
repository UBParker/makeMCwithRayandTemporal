"""Campaign catalog: campaigns, step attempts, output files with lineage, flags and checks."""

from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    TypeDecorator,
    UniqueConstraint,
    create_engine,
    delete,
    event,
    select,
)
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

FLAGS = ("needs_you", "cancelled")
SQLITE_BUSY_TIMEOUT_MS = 30_000


def _now() -> datetime:
    return datetime.now(UTC)


class _UTCDateTime(TypeDecorator):
    """Timezone-aware UTC datetimes on every backend (SQLite drops the timezone)."""

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value, dialect):
        return value.astimezone(UTC) if value is not None else None

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


# Row types handed to callers.


@dataclass(frozen=True)
class CampaignRow:
    name: str
    recipe_name: str
    recipe_hash: str
    image: str
    jobs: int
    events_per_job: int
    seed: int
    created_at: datetime


@dataclass(frozen=True)
class AttemptRow:
    id: int
    campaign: str
    job: int
    step: str
    attempt: int
    seed: int
    ok: bool | None  # None while unfinished
    wall_s: float | None
    cpu_s: float | None
    error: str | None
    log_tail: str | None
    started_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class ArtifactRow:
    campaign: str
    job: int
    step: str
    name: str
    path: str
    checksum: str
    size: int
    events: int | None
    attempt_id: int
    lineage: dict


@dataclass(frozen=True)
class CheckRow:
    campaign: str
    job: int | None  # None for campaign-level checks
    name: str
    ok: bool
    detail: dict


# Tables.


class _Base(DeclarativeBase):
    pass


class _Campaign(_Base):
    __tablename__ = "campaigns"
    name: Mapped[str] = mapped_column(String, primary_key=True)
    recipe_name: Mapped[str] = mapped_column(String)
    recipe_hash: Mapped[str] = mapped_column(String)
    image: Mapped[str] = mapped_column(String)
    jobs: Mapped[int] = mapped_column(Integer)
    events_per_job: Mapped[int] = mapped_column(Integer)
    seed: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(_UTCDateTime())


class _Attempt(_Base):
    # No unique key on (campaign, job, step, attempt): a manual retry starts a
    # new series whose attempt numbers begin again at 1.
    __tablename__ = "attempts"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    campaign: Mapped[str] = mapped_column(ForeignKey("campaigns.name"), index=True)
    job: Mapped[int] = mapped_column(Integer)
    step: Mapped[str] = mapped_column(String)
    attempt: Mapped[int] = mapped_column(Integer)
    seed: Mapped[int] = mapped_column(Integer)
    ok: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    wall_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    cpu_s: Mapped[float | None] = mapped_column(Float, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    log_tail: Mapped[str | None] = mapped_column(Text, nullable=True)
    started_at: Mapped[datetime] = mapped_column(_UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(_UTCDateTime(), nullable=True)


class _Artifact(_Base):
    __tablename__ = "artifacts"
    __table_args__ = (UniqueConstraint("campaign", "job", "name"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    campaign: Mapped[str] = mapped_column(ForeignKey("campaigns.name"))
    job: Mapped[int] = mapped_column(Integer)
    step: Mapped[str] = mapped_column(String)
    name: Mapped[str] = mapped_column(String)
    path: Mapped[str] = mapped_column(String)
    checksum: Mapped[str] = mapped_column(String)
    size: Mapped[int] = mapped_column(BigInteger)  # ROOT files can pass 2 GiB
    events: Mapped[int | None] = mapped_column(Integer, nullable=True)
    attempt_id: Mapped[int] = mapped_column(ForeignKey("attempts.id"))
    lineage: Mapped[dict] = mapped_column(JSON)


class _Flag(_Base):
    __tablename__ = "flags"
    __table_args__ = (UniqueConstraint("campaign", "job", "step"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    campaign: Mapped[str] = mapped_column(ForeignKey("campaigns.name"))
    job: Mapped[int] = mapped_column(Integer)
    step: Mapped[str] = mapped_column(String)
    flag: Mapped[str] = mapped_column(String)


class _Check(_Base):
    __tablename__ = "checks"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    campaign: Mapped[str] = mapped_column(ForeignKey("campaigns.name"), index=True)
    job: Mapped[int | None] = mapped_column(Integer, nullable=True)
    name: Mapped[str] = mapped_column(String)
    ok: Mapped[bool] = mapped_column(Boolean)
    detail: Mapped[dict] = mapped_column(JSON)


def _campaign_row(r: _Campaign) -> CampaignRow:
    return CampaignRow(
        name=r.name,
        recipe_name=r.recipe_name,
        recipe_hash=r.recipe_hash,
        image=r.image,
        jobs=r.jobs,
        events_per_job=r.events_per_job,
        seed=r.seed,
        created_at=r.created_at,
    )


def _attempt_row(r: _Attempt) -> AttemptRow:
    return AttemptRow(
        id=r.id,
        campaign=r.campaign,
        job=r.job,
        step=r.step,
        attempt=r.attempt,
        seed=r.seed,
        ok=r.ok,
        wall_s=r.wall_s,
        cpu_s=r.cpu_s,
        error=r.error,
        log_tail=r.log_tail,
        started_at=r.started_at,
        finished_at=r.finished_at,
    )


def _artifact_row(r: _Artifact) -> ArtifactRow:
    return ArtifactRow(
        campaign=r.campaign,
        job=r.job,
        step=r.step,
        name=r.name,
        path=r.path,
        checksum=r.checksum,
        size=r.size,
        events=r.events,
        attempt_id=r.attempt_id,
        lineage=r.lineage,
    )


def _check_row(r: _Check) -> CheckRow:
    return CheckRow(campaign=r.campaign, job=r.job, name=r.name, ok=r.ok, detail=r.detail)


def _make_engine(url: str):
    parsed = make_url(url)
    if parsed.get_backend_name() != "sqlite":
        return create_engine(url)
    engine = create_engine(url, connect_args={"timeout": SQLITE_BUSY_TIMEOUT_MS / 1000})
    in_memory = parsed.database in (None, "", ":memory:")

    # Several processes (worker, web app) share one file: WAL lets readers run
    # alongside a writer, and the busy timeout makes writers wait instead of failing.
    @event.listens_for(engine, "connect")
    def _sqlite_pragmas(dbapi_conn, _record):
        cur = dbapi_conn.cursor()
        if not in_memory:
            cur.execute("PRAGMA journal_mode=WAL")
        cur.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
        cur.execute("PRAGMA foreign_keys=ON")
        cur.close()

    return engine


class Catalog:
    def __init__(self, url: str):
        self.engine = _make_engine(url)
        _Base.metadata.create_all(self.engine)

    def create_campaign(
        self,
        name: str,
        recipe_name: str,
        recipe_hash: str,
        image: str,
        jobs: int,
        events_per_job: int,
        seed: int,
    ) -> None:
        try:
            with Session(self.engine) as s, s.begin():
                s.add(
                    _Campaign(
                        name=name,
                        recipe_name=recipe_name,
                        recipe_hash=recipe_hash,
                        image=image,
                        jobs=jobs,
                        events_per_job=events_per_job,
                        seed=seed,
                        created_at=_now(),
                    )
                )
        except IntegrityError as e:
            raise ValueError(f"campaign {name!r} already exists") from e

    def list_campaigns(self) -> list[CampaignRow]:
        with Session(self.engine) as s:
            rows = s.scalars(select(_Campaign).order_by(_Campaign.created_at, _Campaign.name))
            return [_campaign_row(r) for r in rows]

    def get_campaign(self, name: str) -> CampaignRow | None:
        with Session(self.engine) as s:
            r = s.get(_Campaign, name)
            return _campaign_row(r) if r else None

    def start_attempt(self, campaign: str, job: int, step: str, attempt: int, seed: int) -> int:
        with Session(self.engine) as s, s.begin():
            row = _Attempt(
                campaign=campaign, job=job, step=step, attempt=attempt, seed=seed, started_at=_now()
            )
            s.add(row)
            s.flush()
            return row.id

    def finish_attempt(
        self,
        attempt_id: int,
        *,
        ok: bool,
        wall_s: float,
        cpu_s: float,
        error: str | None,
        log_tail: str,
    ) -> None:
        with Session(self.engine) as s, s.begin():
            row = s.get(_Attempt, attempt_id)
            if row is None:
                raise KeyError(f"no attempt with id {attempt_id}")
            row.ok = ok
            row.wall_s = wall_s
            row.cpu_s = cpu_s
            row.error = error
            row.log_tail = log_tail
            row.finished_at = _now()

    def record_artifact(
        self,
        campaign: str,
        job: int,
        step: str,
        name: str,
        path: str,
        checksum: str,
        size: int,
        events: int | None,
        attempt_id: int,
        lineage: dict,
    ) -> None:
        """Insert, or replace the existing row for (campaign, job, name)."""
        with Session(self.engine) as s, s.begin():
            row = s.scalars(
                select(_Artifact).filter_by(campaign=campaign, job=job, name=name)
            ).one_or_none()
            if row is None:
                row = _Artifact(campaign=campaign, job=job, name=name)
                s.add(row)
            row.step = step
            row.path = path
            row.checksum = checksum
            row.size = size
            row.events = events
            row.attempt_id = attempt_id
            row.lineage = lineage

    def get_artifact(self, campaign: str, job: int, name: str) -> ArtifactRow | None:
        with Session(self.engine) as s:
            row = s.scalars(
                select(_Artifact).filter_by(campaign=campaign, job=job, name=name)
            ).one_or_none()
            return _artifact_row(row) if row else None

    def delete_artifact(self, campaign: str, job: int, name: str) -> None:
        with Session(self.engine) as s, s.begin():
            s.execute(delete(_Artifact).filter_by(campaign=campaign, job=job, name=name))

    def set_flag(self, campaign: str, job: int, step: str, flag: str | None) -> None:
        """Set the cell's flag ("needs_you" or "cancelled"), or clear it with None."""
        if flag is not None and flag not in FLAGS:
            raise ValueError(f"unknown flag {flag!r}; expected one of {FLAGS} or None")
        with Session(self.engine) as s, s.begin():
            row = s.scalars(
                select(_Flag).filter_by(campaign=campaign, job=job, step=step)
            ).one_or_none()
            if flag is None:
                if row is not None:
                    s.delete(row)
            elif row is None:
                s.add(_Flag(campaign=campaign, job=job, step=step, flag=flag))
            else:
                row.flag = flag

    def record_check(
        self, campaign: str, job: int | None, name: str, ok: bool, detail: dict
    ) -> None:
        """Insert, or replace the earlier result for (campaign, job, name)."""
        with Session(self.engine) as s, s.begin():
            # filter_by(job=None) becomes "job IS NULL", so campaign-level checks match too.
            row = s.scalars(
                select(_Check).filter_by(campaign=campaign, job=job, name=name)
            ).one_or_none()
            if row is None:
                row = _Check(campaign=campaign, job=job, name=name)
                s.add(row)
            row.ok = ok
            row.detail = detail

    def attempts(self, campaign: str) -> list[AttemptRow]:
        """All attempts of the campaign, ordered by id."""
        with Session(self.engine) as s:
            rows = s.scalars(select(_Attempt).filter_by(campaign=campaign).order_by(_Attempt.id))
            return [_attempt_row(r) for r in rows]

    def flags(self, campaign: str) -> dict[tuple[int, str], str]:
        with Session(self.engine) as s:
            rows = s.scalars(select(_Flag).filter_by(campaign=campaign))
            return {(r.job, r.step): r.flag for r in rows}

    def checks(self, campaign: str) -> list[CheckRow]:
        with Session(self.engine) as s:
            rows = s.scalars(select(_Check).filter_by(campaign=campaign).order_by(_Check.id))
            return [_check_row(r) for r in rows]

    def artifacts(self, campaign: str) -> list[ArtifactRow]:
        with Session(self.engine) as s:
            rows = s.scalars(
                select(_Artifact).filter_by(campaign=campaign).order_by(_Artifact.id)
            )
            return [_artifact_row(r) for r in rows]
