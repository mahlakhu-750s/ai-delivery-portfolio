"""Atomic, ordered event processing for a per-stream counter projection."""
import json
import sqlite3


class InvalidEvent(ValueError):
    pass


class SequenceGap(Exception):
    pass


def open_store(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=15)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS events(stream TEXT, seq INTEGER, delta INTEGER NOT NULL,
            PRIMARY KEY(stream, seq));
        CREATE TABLE IF NOT EXISTS totals(stream TEXT PRIMARY KEY, seq INTEGER, total INTEGER);
    """)
    return db


def apply(db, body):
    if len(body)>8192:
        raise InvalidEvent("oversized")
    try:
        e = json.loads(body)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise InvalidEvent("malformed") from exc
    if not isinstance(e,dict) or set(e)!={"stream","seq","delta"}:
        raise InvalidEvent("unexpected fields")
    stream, seq, delta = e["stream"], e["seq"], e["delta"]
    if not isinstance(stream,str) or not 1<=len(stream)<=100 or type(seq)!=int or not 1<=seq<=10**9 or type(delta)!=int or abs(delta)>10**8:
        raise InvalidEvent("invalid values")
    db.execute("BEGIN IMMEDIATE")
    try:
        prior = db.execute("SELECT delta FROM events WHERE stream=? AND seq=?", (stream,seq)).fetchone()
        if prior is not None:
            if prior[0]!=delta:
                raise InvalidEvent("sequence collision")
            outcome="duplicate"
        else:
            current=db.execute("SELECT seq,total FROM totals WHERE stream=?", (stream,)).fetchone() or (0,0)
            if seq!=current[0]+1:
                raise SequenceGap("missing predecessor")
            db.execute("INSERT INTO events VALUES (?,?,?)",(stream,seq,delta))
            db.execute("INSERT OR REPLACE INTO totals VALUES (?,?,?)",(stream,seq,current[1]+delta))
            outcome="applied"
        db.commit()
        return outcome
    except BaseException:
        db.rollback()
        raise
