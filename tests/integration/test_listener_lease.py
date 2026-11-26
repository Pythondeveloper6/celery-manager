"""The listener lease on a real database engine.

SQLite serialises writers with its database lock, so only a server engine
shows whether the conditional UPDATE lets two owners hold the lease at once.
Set CM_TEST_DB_URL to a disposable database (the app_settings table is
created if missing; only the lease row is touched).
"""
import os
import threading
import time
import uuid

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager.db.models import AppSetting
from celery_manager.events.lease import acquire, holder, release, renew

pytestmark = pytest.mark.skipif(not os.environ.get("CM_TEST_DB_URL"), reason="needs CM_TEST_DB_URL (a server database)")


@pytest.fixture
def sessions():
    engine = create_engine(os.environ["CM_TEST_DB_URL"])
    AppSetting.__table__.create(engine, checkfirst=True)
    yield sessionmaker(bind=engine, expire_on_commit=False)
    engine.dispose()


def test_only_one_owner_holds_the_lease(sessions):
    name = f"test_lease_{uuid.uuid4().hex[:12]}"
    owners = [f"listener-{i}" for i in range(16)]
    winners, start = [], threading.Barrier(len(owners))

    def contend(owner):
        start.wait(timeout=10)
        with sessions() as session:
            if acquire(session, name, owner, 30):
                winners.append(owner)

    threads = [threading.Thread(target=contend, args=(owner,)) for owner in owners]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    try:
        assert len(winners) == 1
        with sessions() as session:
            assert holder(session, name) == winners[0]
            loser = next(owner for owner in owners if owner != winners[0])
            assert not renew(session, name, loser, 30) and not acquire(session, name, loser, 30)
            assert renew(session, name, winners[0], 30)
            assert release(session, name, winners[0])
            assert acquire(session, name, loser, 30)  # released: a standby takes it at once
        # An expired lease is taken over by the next owner.
        with sessions() as session:
            assert acquire(session, name, "short", 1) is False  # `loser` holds it for 30 s
            release(session, name, loser)
            assert acquire(session, name, "short", 1)
        time.sleep(2.5)
        with sessions() as session:
            assert acquire(session, name, "next", 30)
    finally:
        with sessions() as session:
            session.query(AppSetting).filter(AppSetting.key == name).delete()
            session.commit()
