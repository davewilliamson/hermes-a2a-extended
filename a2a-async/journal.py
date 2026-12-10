"""Profile-local journals; never persist request text, replies or TLS material."""

import os
import sqlite3
import stat


def private_db(path):
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    try:
        fd = os.open(path, flags, 0o600)
    except FileExistsError:
        info = os.lstat(path)
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
            raise OSError("journal must be a private regular file")
    else:
        os.close(fd)
    return sqlite3.connect(path, timeout=0.25)


def client_journal(home):
    db = private_db(home / "a2a-async.sqlite3")
    try:
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS submission (sid TEXT PRIMARY KEY, peer TEXT, mid TEXT, digest TEXT, "
                       "task TEXT, context TEXT, received TEXT)")
            db.execute("CREATE TABLE IF NOT EXISTS watch (sid TEXT PRIMARY KEY, peer TEXT, task TEXT, context TEXT, "
                       "policy TEXT, target TEXT, created REAL, next_poll REAL, attempts INTEGER, settled TEXT, "
                       "delivered INTEGER DEFAULT 0)")
            db.execute("CREATE TABLE IF NOT EXISTS wake_rate (session TEXT, admitted REAL)")
            if "delivered" not in {column[1] for column in db.execute("PRAGMA table_info(watch)")}:
                db.execute("ALTER TABLE watch ADD COLUMN delivered INTEGER DEFAULT 0")
        return db
    except BaseException:
        db.close()
        raise


def new_receipts(path):
    db = private_db(path)
    try:
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS receipt (task TEXT PRIMARY KEY, context TEXT, received TEXT)")
            # The execution owner is process-local. Never replay a prior process's tasks.
            db.execute("DELETE FROM receipt")
        return db
    except BaseException:
        db.close()
        raise
