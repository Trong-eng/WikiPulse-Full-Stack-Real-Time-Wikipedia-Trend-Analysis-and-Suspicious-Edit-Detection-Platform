"""Opt-in policy-2 dispatcher; source provenance is not yet implemented."""
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ingestion.collector.app.history_bridge import Bridge


@dataclass(frozen=True)
class Claim:
    wiki: str
    epoch: int
    tx: int
    gap_start: int
    gap_end: int
    start: int
    end: int
    attempt: str


def _datetime(us):
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=us)


class PageAdapter(ABC):
    """Boundary for a real source page; no production implementation exists."""

    @abstractmethod
    def fetch(self, wiki, start, end, cursor):
        """Return rows and next cursor, or raise without clearing in-flight."""


class Policy2Worker:
    """Provider must gate claims and commit; default cannot dispatch."""

    def __init__(self, directory, session, *, provider=None, gate=None, page_adapter=None, clock=None):
        if provider is not None and gate is not None:
            raise ValueError('worker modes cannot be combined')
        if page_adapter is not None and not isinstance(page_adapter, PageAdapter):
            raise ValueError('invalid page adapter')
        if clock is not None and not callable(clock):
            raise ValueError('invalid worker clock')
        self.directory, self.session, self.provider = Path(directory), session, provider
        self.gate, self.page_adapter, self.clock = gate, page_adapter, clock

    def step(self, wiki, *, now_us):
        if self.gate is not None:
            return self._dispatch_step(wiki, now_us)
        if self.provider is None:
            return 'unknown'
        claim = self.provider.claim(wiki, now_us)
        if claim in ('unknown', 'wait'):
            return claim
        if (type(claim) is not Claim or claim.wiki != wiki or claim.start != claim.tx
                or claim.gap_start != claim.tx or not claim.start < claim.end <= claim.gap_end
                or claim.end - claim.start > 300_000_000 or claim.end > now_us
                or len(claim.attempt) != 32 or any(c not in '0123456789abcdef' for c in claim.attempt)):
            raise ValueError('invalid policy-2 claim')
        self.directory.mkdir(parents=True, exist_ok=True)
        path = self.directory / ('policy2-' + claim.attempt + '.sqlite')
        if (any(part.is_symlink() for part in (path, *path.parents))
                or self.directory.resolve() != getattr(self.provider, 'stage_root', None)):
            raise ValueError('invalid policy-2 stage directory')
        state = self.provider.prepare_stage(claim)
        if state not in {'new', 'resume'} or (state == 'new' and path.exists()) or (state == 'resume' and not path.is_file()):
            raise ValueError('missing or unexpected policy-2 stage')
        with Bridge(path, wiki, _datetime(claim.start), _datetime(claim.end), self.session,
                    track_conflicts=True) as bridge:
            if bridge.conflicted:
                raise ValueError('policy-2 stage conflict')
            if not bridge.complete and not bridge.step():
                return 'pending'
            if bridge.counts()[1]:
                raise ValueError('policy-2 stage missing revision')
            if self.provider.commit(claim, path) is not True:
                raise ValueError('policy-2 commit refused')
        return 'repaired'

    def _dispatch_step(self, wiki, now_us):
        if self.page_adapter is None or self.clock is None:
            return 'unknown'
        job = self.gate.db.execute('SELECT attempt,cursor FROM dispatch_job WHERE id=1').fetchone()
        if job is None:
            planned = self.gate.plan_gap(wiki, now=now_us)
            if planned in ('wait', 'unknown'):
                return planned
            if planned is None:
                return 'unknown'
            job = self.gate.db.execute('SELECT attempt,cursor FROM dispatch_job WHERE id=1').fetchone()
        if job:
            status = self.gate.job_wait_status(wiki)
            if status is not None:
                return status
        if job and job[1] is None:
            self.gate.commit_job(wiki, job[0], now=now_us)
            return 'repaired'
        token = self.gate.begin_page(wiki, now=now_us)
        if token is None:
            return 'unknown'
        flight = self.gate.validate_flight(wiki, token)
        rows, next_cursor = self.page_adapter.fetch(wiki, flight[1], flight[2], flight[3])
        completed_at = self.clock()
        if type(completed_at) is not int or completed_at < now_us:
            raise ValueError('worker clock moved backwards')
        self.gate.finish_page(wiki, token, rows, next_cursor=next_cursor, now=completed_at)
        if next_cursor is None:
            self.gate.commit_job(wiki, flight[0], now=completed_at)
            return 'repaired'
        return 'pending'
