"""Alert database archive functions and ORM."""

from __future__ import annotations

import datetime
import os
from collections.abc import Sequence
from contextlib import contextmanager
from typing import Any, Generator, List, Optional, Protocol, runtime_checkable

from astropy.time import Time
from gototile.skymap import SkyMap
from gtecs.common.database import get_session as get_session_common
from gtecs.obs.database.models import (
    Base,
    Survey,
    Target,
    _NullableTimestampProperty,
    _TimestampProperty,
)
from sqlalchemy import DateTime, ForeignKey, Integer, LargeBinary, String, func
from sqlalchemy.orm import Mapped, Session, backref, mapped_column, relationship

from . import params
from .notices import Notice as EventNotice

__all__ = [
    "get_session",
    "session_manager",
    "Event",
    "Notice",
]

SCHEMA = "alert"


@runtime_checkable
class _SurveyWithNotices(Protocol):
    """A survey with the alert notice back-reference configured."""

    @property
    def notices(self) -> Sequence[Notice]:
        """Return the notices linked to the survey."""
        ...


@runtime_checkable
class _SurveyWithEvent(Protocol):
    """A survey with the alert event back-reference configured."""

    @property
    def event(self) -> Event | None:
        """Return the event linked to the survey, if any."""
        ...


@runtime_checkable
class _TargetWithNotice(Protocol):
    """A target with the alert notice back-reference configured."""

    @property
    def notice(self) -> Notice | None:
        """Return the notice linked to the target, if any."""
        ...


def get_session(
    user: str | None = None,
    password: str | None = None,
    host: str | None = None,
    echo: bool | None = None,
    pool_pre_ping: bool | None = None,
) -> Session:
    """Create a database connection session.

    All arguments are passed to `gtecs.common.database.get_session()`,
    with the defaults taken from the module parameters.

    Note it is generally better to use the session_manager() context manager,
    which will automatically commit or rollback changes when done.
    """
    # This means the user doesn't need to worry about the params, but can overwrite if needed.
    if user is None:
        user = params.DATABASE_USER
    if password is None:
        password = params.DATABASE_PASSWORD
    if host is None:
        host = params.DATABASE_HOST
    if echo is None:
        echo = params.DATABASE_ECHO
    if pool_pre_ping is None:
        pool_pre_ping = params.DATABASE_PRE_PING
    session = get_session_common(
        user=user,
        password=password,
        host=host,
        echo=echo,
        pool_pre_ping=pool_pre_ping,
    )
    return session


@contextmanager
def session_manager(**kwargs: Any) -> Generator[Session, None, None]:
    """Create a session context manager connection to the database."""
    session = get_session(**kwargs)
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


class Event(Base):
    """A class to represent a transient detection of an astrophysical Event.

    Events can be linked to Notices, with a specific event (e.g. GW170817)
    potentially producing multiple Notices as the skymap is updated.

    Parameters
    ----------
    name : string
        a unique, human-readable identifier for the event
    type : string
        the type of event, e.g. GW, GRB
    origin : string
        the group that produced the event, e.g. LVC, Fermi, GAIA

    time : string, `astropy.time.Time` or datetime.datetime, optional
        time the event occurred (or at least was first detected)

    When created the instance can be linked to the following other tables as parameters,
    otherwise they are populated when it is added to the database:

    Primary relationships
    ---------------------
    notices : list of `Notice`, optional
        the Notices relating to this Event, if any
    coincidence : `Coincidence`, optional
        the Coincidence group for this Event, if any

    Attributes
    ----------
    db_id : int
        primary database key
        only populated when the instance is added to the database

    Secondary relationships
    -----------------------
    surveys : list of `gtecs.obs.database.Survey`
        the Surveys relating to this Event, if any

    """

    # Set corresponding SQL table name
    __tablename__ = "events"
    __table_args__ = {"schema": SCHEMA}

    # Primary key
    db_id: Mapped[int] = mapped_column("id", Integer, primary_key=True)

    # Columns
    name: Mapped[str] = mapped_column(String(255), nullable=False, unique=True, index=True)
    type: Mapped[str] = mapped_column(String(255), nullable=False, index=True)  # noqa: A003
    origin: Mapped[str] = mapped_column(String(255), nullable=False)
    _time: Mapped[Optional[datetime.datetime]] = mapped_column(
        "time", DateTime, nullable=True, default=None
    )

    # Foreign keys
    coincidence_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("alert.coincidences.id"), nullable=True
    )

    # Update timestamp
    ts: Mapped[datetime.datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now()
    )

    # Foreign relationships
    notices: Mapped[List[Notice]] = relationship(
        "Notice",
        order_by="Notice.db_id",
        back_populates="event",
    )
    coincidence: Mapped[Optional[Coincidence]] = relationship(
        "Coincidence",
        order_by="Coincidence.db_id",
        back_populates="events",
    )

    # Secondary relationships
    surveys: Mapped[List[Survey]] = relationship(
        "Survey",
        order_by="Survey.db_id",
        secondary=f"{SCHEMA}.notices",
        primaryjoin="Notice.event_id == Event.db_id",
        secondaryjoin="Survey.db_id == Notice.survey_id",
        backref=backref(  # NB Use legacy backref to add corresponding relationship to Surveys
            "event",
            uselist=False,
        ),
        viewonly=True,
    )

    def __repr__(self) -> str:
        """Return a string representation of the Event."""
        strings = [
            f"db_id={self.db_id}",
            f"name={self.name}",
            f"type={self.type}",
            f"origin={self.origin}",
            f"time={self.time}",
        ]
        return "Event({})".format(", ".join(strings))

    @_NullableTimestampProperty
    def time(self) -> Optional[datetime.datetime]:
        """Return the event time."""
        return self._time

    @time.inplace.setter
    def _set_time(self, value: Optional[datetime.datetime]) -> None:
        self._time = value


class Notice(Base):
    """An alert Notice relating to an astrophysical Event.

    Parameters
    ----------
    ivorn : string
        The Notice IVORN (IVOA Resource Name).
    received : string, `astropy.time.Time` or datetime.datetime, optional
        The time the Notice was received; defaults to the database time.
    payload : bytes
        The VOEvent payload in JSON format, stored as binary data.

    skymap : `gototile.skymap.Skymap`, optional
        The skymap associated with this Notice, if any.
        The skymap is stored in the database as binary data.

    When created the instance can be linked to the following other tables as parameters,
    otherwise they are populated when it is added to the database:

    Primary relationships
    ---------------------
    event : `Event`, optional
        the Event this Notice is related to, if any
        can also be added with the event_id parameter
    survey : `gtecs.obs.database.Survey`, optional
        the Survey created from this Notice, if any
        can also be added with the survey_id parameter

    Attributes
    ----------
    db_id : int
        primary database key
        only populated when the instance is added to the database

    Secondary relationships
    -----------------------
    targets : list of `gtecs.obs.database.Target`
        the Targets created from this Notice, if any

    """

    # Set corresponding SQL table name
    __tablename__ = "notices"
    __table_args__ = {"schema": SCHEMA}

    # Primary key
    db_id: Mapped[int] = mapped_column("id", Integer, primary_key=True)

    # Columns
    ivorn: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    _received: Mapped[datetime.datetime] = mapped_column(
        "received", DateTime, nullable=False, index=True, server_default=func.now()
    )
    payload: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    skymap: Mapped[Optional[bytes]] = mapped_column(LargeBinary, nullable=True)

    # Foreign keys
    event_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey(f"{SCHEMA}.events.id"), nullable=True
    )
    survey_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("obs.surveys.id"), nullable=True
    )

    # Update timestamp
    ts: Mapped[datetime.datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now()
    )

    # Foreign relationships
    event: Mapped[Optional[Event]] = relationship(
        "Event",
        uselist=False,
        back_populates="notices",
    )
    survey: Mapped[Optional[Survey]] = relationship(
        "Survey",
        uselist=False,
        backref=backref(  # NB Use legacy backref to add corresponding relationship to Surveys
            "notices",
            order_by="Notice.db_id",
        ),
    )

    # Secondary relationships
    targets: Mapped[List[Target]] = relationship(
        "Target",
        order_by="Target.db_id",
        secondary="obs.surveys",
        primaryjoin="Survey.db_id == Notice.survey_id",
        secondaryjoin="Survey.db_id == Target.survey_id",
        backref=backref(  # NB Use legacy backref to add corresponding relationship to Targets
            "notice",
            uselist=False,
        ),
        viewonly=True,
    )
    coincidence: Mapped[List[Coincidence]] = relationship(
        "Coincidence",
        order_by="Coincidence.db_id",
        secondary="alert.events",
        primaryjoin="Event.db_id == Notice.event_id",
        secondaryjoin="Coincidence.db_id == Event.coincidence_id",
        back_populates="notices",
        viewonly=True,
    )

    def __repr__(self) -> str:
        """Return a string representation of the Notice."""
        strings = [
            f"ivorn={self.ivorn}",
            f"received={self.received}",
            f"event_id={self.event_id}",
            f"survey_id={self.survey_id}",
        ]
        return "Notice({})".format(", ".join(strings))

    @_TimestampProperty
    def received(self) -> datetime.datetime:
        """Return the notice reception time."""
        return self._received

    @received.inplace.setter
    def _set_received(self, value: datetime.datetime) -> None:
        self._received = value

    @classmethod
    def from_gcn(cls, notice: EventNotice) -> Notice:
        """Create a database-linked Notice entry from a transient notice message."""
        if notice.skymap is None:
            notice.get_skymap()

        if notice.skymap is None:
            # Can't raise an error, it could be a retraction
            skymap_bytes = None
        elif notice.source == "LVC" and notice.skymap_url is None:
            # IGWN JSON/Avro alerts contain the encoded skymap embedded in the payload.
            # We don't want to save it twice, so leave the 'skymap' column blank.
            # (The alternative is to remove the skymap from the payload and save it under the
            # 'skymap' column, but then it gets complicated re-creating the Notice from the
            # database. If we split off a separate table for supplementary files like skymaps,
            # then we could revisit it.)
            # (Also combined skymaps for external coincidences are also embedded, so that
            # gets extra complicated.)
            skymap_bytes = None
        else:
            # TODO: Base64 encode the FITS file, like the IGWN alerts do
            # TODO: Actually, it would be better to have a separate table for supplementary files
            #       like skymaps and GWSkyNet files.
            if notice.skymap_file is None:
                # We created our own Skymap (probably a Gaussian)
                # So we have to save it to a file and read it back in, which is awkward..
                path = f"/tmp/skymap_{Time.now().isot}.fits"  # noqa: S108
                notice.skymap.save(path)
            else:
                # The skymap was downloaded to a temp file, so we need to check if it still exists
                if not os.path.exists(notice.skymap_file):
                    # We'll need to redownload it
                    notice.get_skymap()
                path = notice.skymap_file
            # Now open the file and read the bytes
            with open(path, "rb") as f:
                skymap_bytes = f.read()

        db_notice = cls(
            ivorn=notice.ivorn,
            received=notice.creation_time,
            payload=notice.payload,
            skymap=skymap_bytes,
        )
        return db_notice

    @property
    def gcn(self) -> EventNotice:
        """Create a gtecs.alert.notices.Notice class (or subclass) from this Notice."""
        notice = EventNotice.from_payload(self.payload)
        if self.skymap is not None and notice.skymap is None:
            notice.skymap = SkyMap.from_fits(self.skymap)
        return notice


class Coincidence(Base):
    """A class to represent a coincidental link between multiple Events.

    While Events are linked to a specific origin (e.g. LVC, Fermi, IceCube),
    Coincidences are used to link multiple Events from different origins together.
    For instance a GRB could be detected by multiple satellites (Fermi, Swift, GECAM, etc).

    Attributes
    ----------
    db_id : int
        primary database key
        only populated when the instance is added to the database

    Secondary relationships
    -----------------------
    events : list of `gtecs.alert.database.Event`
        the Events relating to this Coincidence, if any
    notices : list of `gtecs.alert.database.Notice`
        the Notices relating to this Coincidence, if any

    """

    # Set corresponding SQL table name
    __tablename__ = "coincidences"
    __table_args__ = {"schema": "alert"}

    # Primary key
    db_id: Mapped[int] = mapped_column("id", Integer, primary_key=True)

    # Update timestamp
    ts: Mapped[datetime.datetime] = mapped_column(
        DateTime, nullable=False, server_default=func.now()
    )

    # Foreign relationships
    events: Mapped[List[Event]] = relationship(
        "Event",
        order_by="Event.db_id",
        back_populates="coincidence",
    )

    # Secondary relationships
    notices: Mapped[List[Notice]] = relationship(
        "Notice",
        order_by="Notice.db_id",
        secondary="alert.events",
        primaryjoin="Event.coincidence_id == Coincidence.db_id",
        secondaryjoin="Notice.event_id == Event.db_id",
        back_populates="coincidence",
        viewonly=True,
        uselist=True,
    )

    def __repr__(self) -> str:
        """Return a string representation of the Coincidence."""
        strings = [
            f"db_id={self.db_id}",
        ]
        return "Coincidence({})".format(", ".join(strings))


# Registries for other entities
# Note: These are created in the database via alembic-utils
functions = {}
triggers = {}

# Define ts update function and triggers for tracking changes
ts_function = "update_ts()"
ts_function_sql = """RETURNS TRIGGER
LANGUAGE plpgsql AS
$function$
BEGIN
    NEW.ts := now();
    RETURN NEW;
END
$function$;
"""
functions[ts_function] = {
    "schema": SCHEMA,
    "signature": ts_function,
    "definition": ts_function_sql,
}
tables_with_ts = [
    table
    for table in Base.metadata.tables.values()
    if table.schema == SCHEMA and "ts" in table.columns
]
for table in tables_with_ts:
    ts_trigger = f"trig_update_ts_{table.name}"
    ts_trigger_sql = f"""BEFORE UPDATE ON {SCHEMA}.{table.name}
    FOR EACH ROW EXECUTE FUNCTION {SCHEMA}.update_ts();
    """
    triggers[ts_trigger] = {
        "schema": SCHEMA,
        "signature": ts_trigger,
        "on_entity": f"{SCHEMA}.{table.name}",
        "definition": ts_trigger_sql,
    }
