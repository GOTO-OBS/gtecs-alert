"""Tests for alert model mappings without an external database."""

import datetime
import unittest

from astropy.time import Time
from gtecs.obs.database.models import Base, Survey, Target, User
from sqlalchemy import create_engine, select, update
from sqlalchemy.orm import Session

from gtecs.alert.database import (
    Coincidence,
    Event,
    Notice,
    _SurveyWithEvent,
    _SurveyWithNotices,
    _TargetWithNotice,
)


class AlertModelMappingTests(unittest.TestCase):
    """Exercise alert timestamps and their ORM mappings."""

    def test_timestamp_assignments(self) -> None:
        """Normalize supported timestamps and enforce column nullability."""
        event = Event(time="2024-01-01 01:02:03.123456")
        notice = Notice(received=Time("2024-01-02T03:04:05"))
        self.assertEqual(event.time, datetime.datetime(2024, 1, 1, 1, 2, 3, 123456))
        self.assertEqual(notice.received, datetime.datetime(2024, 1, 2, 3, 4, 5))

        event.time = Time("2024-02-01")
        notice.received = datetime.datetime(2024, 2, 2, 0, 0, 0, 654321)
        self.assertEqual(event.time, datetime.datetime(2024, 2, 1))
        self.assertEqual(notice.received, datetime.datetime(2024, 2, 2, 0, 0, 0, 654321))

        event.time = None
        self.assertIsNone(event.time)
        with self.assertRaises(TypeError):
            Notice(received=None)
        with self.assertRaises(ValueError):
            event.time = "not a timestamp"
        with self.assertRaises(ValueError):
            notice.received = "not a timestamp"

    def test_relationships_and_timestamp_round_trip(self) -> None:
        """Preserve relationships and SQL expressions through persistence."""
        engine = create_engine("sqlite://")
        try:
            with engine.begin() as connection:
                connection.exec_driver_sql("ATTACH DATABASE ':memory:' AS obs")
                connection.exec_driver_sql("ATTACH DATABASE ':memory:' AS alert")
                Base.metadata.create_all(connection)

            with Session(engine) as session:
                event = Event(
                    name="event",
                    type="GRB",
                    origin="test",
                    time="2024-01-01T00:00:00.123456",
                    coincidence=Coincidence(),
                )
                notice = Notice(
                    ivorn="test:notice",
                    payload=b"payload",
                    received="2024-01-02T00:00:00.654321",
                    event=event,
                    survey=Survey(name="test survey"),
                )
                target = Target(
                    name="test target",
                    ra=0.0,
                    dec=0.0,
                    user=User("test", "", "Test"),
                    survey=notice.survey,
                )
                session.add(notice)
                session.add(target)
                session.commit()
                event_id, notice_id = event.db_id, notice.db_id

            with Session(engine) as session:
                event = session.get(Event, event_id)
                notice = session.get(Notice, notice_id)
                if event is None or notice is None:
                    self.fail("Event or notice was not persisted")
                self.assertEqual(event.time, datetime.datetime(2024, 1, 1, 0, 0, 0, 123456))
                self.assertEqual(notice.received, datetime.datetime(2024, 1, 2, 0, 0, 0, 654321))
                self.assertEqual(notice.event, event)
                self.assertEqual(event.notices, [notice])
                self.assertEqual(event.surveys, [notice.survey])
                survey = notice.survey
                assert isinstance(survey, _SurveyWithNotices)
                self.assertEqual(survey.notices, [notice])
                assert isinstance(survey, _SurveyWithEvent)
                self.assertEqual(survey.event, event)
                target = survey.targets[0]
                assert isinstance(target, _TargetWithNotice)
                self.assertEqual(target.notice, notice)
                unlinked_survey = Survey(name="unlinked")
                assert isinstance(unlinked_survey, _SurveyWithEvent)
                self.assertIsNone(unlinked_survey.event)
                unlinked_target = Target(name="unlinked", ra=0.0, dec=0.0)
                assert isinstance(unlinked_target, _TargetWithNotice)
                self.assertIsNone(unlinked_target.notice)
                self.assertEqual(notice.coincidence, [event.coincidence])
                self.assertEqual(
                    session.scalar(select(Notice.received).where(Notice.db_id == notice_id)),
                    notice.received,
                )
                self.assertEqual(
                    session.scalar(
                        select(Event).where(Event.time >= datetime.datetime(2024, 1, 1))
                    ),
                    event,
                )
                session.execute(
                    update(Event)
                    .where(Event.db_id == event_id)
                    .values(time=datetime.datetime(2024, 1, 3))
                )
                session.commit()
                self.assertEqual(event.time, datetime.datetime(2024, 1, 3))
        finally:
            engine.dispose()

    def test_received_server_default(self) -> None:
        """An omitted reception time is filled by the database."""
        engine = create_engine("sqlite://")
        try:
            with engine.begin() as connection:
                connection.exec_driver_sql("ATTACH DATABASE ':memory:' AS obs")
                connection.exec_driver_sql("ATTACH DATABASE ':memory:' AS alert")
                Base.metadata.create_all(connection)
            with Session(engine) as session:
                notice = Notice(ivorn="test:default", payload=b"payload")
                session.add(notice)
                session.commit()
                self.assertIsInstance(notice.received, datetime.datetime)
        finally:
            engine.dispose()
