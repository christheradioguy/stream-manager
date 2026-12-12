"""XMLTV ingest, channel matching and guide generation.

Each EPG source is fetched to a cache file on disk and indexed for its channel
list. The served guide is built from those files once, whenever its inputs
change, rewriting each programme's ``channel`` attribute to the id the playlist
advertises so a client only ever sees ids it can match. Requests are answered
from that built file rather than by re-parsing the sources each time.

Parsing runs in a separate worker process, never a thread. A guide can be
hundreds of megabytes, and a thread parsing it holds the GIL for so much of the
time that the event loop is starved: every stream stops being read for as long
as the parse takes, long enough to trip the stall timeouts on all of them.

Keeping the raw XMLTV on disk rather than in memory matters: a fortnight of
listings for a few hundred channels is tens of megabytes, and it would otherwise
be resident for the life of the process.
"""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import logging
import multiprocessing
import os
import re
import shlex
import shutil
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, Optional
from xml.sax.saxutils import escape, quoteattr

from .models import Channel, EpgSource, Settings

log = logging.getLogger(__name__)

GZIP_MAGIC = b"\x1f\x8b"
FETCH_TIMEOUT = 120
MAX_FETCH_BYTES = 512 * 1024 * 1024

# XMLTV times look like "20260818120000 +0100"; the offset is optional.
XMLTV_TIME = re.compile(r"^(\d{14})(?:\s*([+-]\d{4}))?")

# The past/future trimming window moves with the clock. It is rounded to this
# step so a built guide stays current for a while instead of being rebuilt on
# every request; when the step rolls over, the old guide keeps being served
# while the new one is built.
GUIDE_WINDOW_STEP = 3600

# Worker processes for parsing. Each runs one job and exits, so the memory a
# large parse touches goes back to the system instead of staying with the
# server for good.
WORKERS = 2


def parse_xmltv_time(value: str) -> Optional[float]:
    """Unix timestamp for an XMLTV timestamp, or None if unparseable."""
    if not value:
        return None
    match = XMLTV_TIME.match(value.strip())
    if not match:
        return None
    stamp, offset = match.groups()
    try:
        parts = (
            int(stamp[0:4]), int(stamp[4:6]), int(stamp[6:8]),
            int(stamp[8:10]), int(stamp[10:12]), int(stamp[12:14]),
        )
    except ValueError:
        return None
    import calendar
    import datetime as _dt

    try:
        naive = _dt.datetime(*parts)
    except ValueError:
        return None
    seconds = calendar.timegm(naive.timetuple())
    if offset:
        sign = 1 if offset[0] == "+" else -1
        seconds -= sign * (int(offset[1:3]) * 3600 + int(offset[3:5]) * 60)
    return float(seconds)


def normalise(text: str) -> str:
    """Squash a channel name to something comparable across providers."""
    text = text.lower()
    text = re.sub(r"\b(hd|uhd|4k|fhd|sd|tv|channel|dt)\b", " ", text)
    return re.sub(r"[^a-z0-9]+", "", text)


@dataclass
class EpgChannel:
    """A channel discovered in an upstream XMLTV file."""

    id: str
    display_names: list[str] = field(default_factory=list)
    icon: str = ""
    source_id: str = ""
    programmes: int = 0

    @property
    def label(self) -> str:
        return self.display_names[0] if self.display_names else self.id


@dataclass
class SourceStatus:
    id: str
    last_refresh: Optional[float] = None
    last_error: str = ""
    channels: int = 0
    programmes: int = 0
    bytes: int = 0
    refreshing: bool = False

    def as_dict(self) -> dict:
        return {
            "id": self.id,
            "last_refresh": self.last_refresh,
            "age_seconds": (time.time() - self.last_refresh) if self.last_refresh else None,
            "last_error": self.last_error,
            "channels": self.channels,
            "programmes": self.programmes,
            "bytes": self.bytes,
            "refreshing": self.refreshing,
        }


# ---------------------------------------------------------------------------
# Worker-process jobs. Module-level so they can be sent to the pool; they must
# not touch EpgStore state, only their arguments and the files they name.
# ---------------------------------------------------------------------------


def index_file(path: str, source_id: str) -> tuple[dict[str, EpgChannel], int]:
    """Read a cached file for its channel list and programme counts."""
    channels: dict[str, EpgChannel] = {}
    programmes = 0
    for _, elem in ET.iterparse(path, events=("end",)):
        if elem.tag == "channel":
            cid = (elem.get("id") or "").strip()
            if cid:
                entry = channels.setdefault(cid, EpgChannel(id=cid, source_id=source_id))
                entry.display_names = [
                    (d.text or "").strip() for d in elem.findall("display-name") if d.text
                ]
                icon = elem.find("icon")
                if icon is not None:
                    entry.icon = icon.get("src", "")
            elem.clear()
        elif elem.tag == "programme":
            cid = (elem.get("channel") or "").strip()
            if cid:
                entry = channels.setdefault(cid, EpgChannel(id=cid, source_id=source_id))
                entry.programmes += 1
                programmes += 1
            elem.clear()
    return channels, programmes


def build_guide(
    out_path: str,
    header: list[tuple[str, str, Optional[int], str]],
    remap: dict[str, list[str]],
    sources: list[tuple[str, str]],
    oldest: Optional[float],
    newest: Optional[float],
) -> list[str]:
    """Write the merged guide to ``out_path``, atomically.

    ``header`` is (guide id, name, number, logo) for each channel element,
    ``sources`` is (source id, cache path) for each file to take programmes
    from. Returns warnings for the caller to log, since a worker process has no
    logging set up of its own.
    """
    warnings: list[str] = []
    tmp = out_path + ".tmp"
    try:
        with open(tmp, "wb") as out:
            out.write(b'<?xml version="1.0" encoding="UTF-8"?>\n')
            out.write(b'<!DOCTYPE tv SYSTEM "xmltv.dtd">\n')
            out.write(b'<tv generator-info-name="streams-manager">\n')

            # Channel elements come from our own config, so the names and icons
            # match the playlist exactly rather than whatever the upstream guide
            # called them.
            for guide_id, name, number, logo in header:
                out.write(
                    (
                        f"  <channel id={quoteattr(guide_id)}>\n"
                        f"    <display-name>{escape(name)}</display-name>\n"
                    ).encode()
                )
                if number is not None:
                    out.write(f"    <display-name>{number}</display-name>\n".encode())
                if logo:
                    out.write(f"    <icon src={quoteattr(logo)} />\n".encode())
                out.write(b"  </channel>\n")

            for source_id, path in sources:
                try:
                    for chunk in _programmes(path, remap, oldest, newest):
                        out.write(chunk)
                except ET.ParseError as exc:
                    warnings.append(f"EPG {source_id} is malformed, skipping: {exc}")

            out.write(b"</tv>\n")
        os.replace(tmp, out_path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise
    return warnings


def _programmes(
    path: str,
    remap: dict[str, list[str]],
    oldest: Optional[float],
    newest: Optional[float],
) -> Iterator[bytes]:
    for _, elem in ET.iterparse(path, events=("end",)):
        if elem.tag != "programme":
            if elem.tag == "channel":
                elem.clear()
            continue
        targets = remap.get((elem.get("channel") or "").strip())
        if not targets:
            elem.clear()
            continue

        if oldest is not None:
            stop = parse_xmltv_time(elem.get("stop", ""))
            if stop is not None and stop < oldest:
                elem.clear()
                continue
        if newest is not None:
            start = parse_xmltv_time(elem.get("start", ""))
            if start is not None and start > newest:
                elem.clear()
                continue

        for target in targets:
            elem.set("channel", target)
            yield ET.tostring(elem, encoding="unicode").encode("utf-8")
            yield b"\n"
        elem.clear()


def _log_build_failure(task: asyncio.Task) -> None:
    if not task.cancelled() and task.exception() is not None:
        log.error("building the XMLTV guide failed", exc_info=task.exception())


class EpgStore:
    def __init__(self, cache_dir: Path):
        self.cache_dir = cache_dir
        self.status: dict[str, SourceStatus] = {}
        self.channels: dict[str, EpgChannel] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._pool: Optional[ProcessPoolExecutor] = None
        # Inputs the guide file on disk was built from: (content, window).
        self._guide_built: Optional[tuple] = None
        self._guide_task: Optional[asyncio.Task] = None

    # -- paths -------------------------------------------------------------

    def cache_path(self, source_id: str) -> Path:
        return self.cache_dir / f"{source_id}.xml"

    def _status(self, source_id: str) -> SourceStatus:
        return self.status.setdefault(source_id, SourceStatus(id=source_id))

    def _lock(self, source_id: str) -> asyncio.Lock:
        return self._locks.setdefault(source_id, asyncio.Lock())

    def guide_path(self) -> Path:
        # A subdirectory, so prune() and disk_usage() - which look at *.xml in
        # the cache dir as per-source files - leave it alone.
        return self.cache_dir / "guide" / "xmltv.xml"

    # -- worker processes --------------------------------------------------

    async def _in_worker(self, fn, *args):
        """Run a parsing job in a worker process, off this process's GIL."""
        if self._pool is None:
            self._pool = ProcessPoolExecutor(
                max_workers=WORKERS,
                # Not fork: this process has threads, and a forked child can
                # inherit a lock one of them was holding.
                mp_context=multiprocessing.get_context("spawn"),
                max_tasks_per_child=1,
            )
        pool = self._pool
        try:
            return await asyncio.get_running_loop().run_in_executor(pool, fn, *args)
        except BrokenProcessPool as exc:
            # A worker died (killed, out of memory). Start a fresh pool next time.
            if self._pool is pool:
                self._pool = None
                pool.shutdown(wait=False, cancel_futures=True)
            raise RuntimeError("EPG worker process died") from exc

    def shutdown(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=False, cancel_futures=True)
            self._pool = None

    # -- lifecycle ---------------------------------------------------------

    async def load_cached(self, sources: list[EpgSource]) -> None:
        """Rebuild the channel index from cache files left by a previous run."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.channels = {}
        for source in sources:
            path = self.cache_path(source.id)
            if not path.exists():
                continue
            status = self._status(source.id)
            try:
                channels, programmes = await self._in_worker(index_file, str(path), source.id)
            except Exception as exc:  # noqa: BLE001
                log.warning("could not read cached EPG for %s: %s", source.id, exc)
                continue
            self._merge_channels(channels)
            status.last_refresh = path.stat().st_mtime
            status.channels = len(channels)
            status.programmes = programmes
            status.bytes = path.stat().st_size
            log.info(
                "EPG %s: %d channels, %d programmes from cache",
                source.id, len(channels), programmes,
            )

    def forget(self, source_id: str) -> None:
        self.status.pop(source_id, None)
        self._locks.pop(source_id, None)
        with contextlib.suppress(OSError):
            self.cache_path(source_id).unlink()
        self.channels = {c.id: c for c in self.channels.values() if c.source_id != source_id}
        self._guide_built = None

    def due(self, source: EpgSource) -> bool:
        status = self.status.get(source.id)
        if status is None or status.last_refresh is None:
            return True
        return (time.time() - status.last_refresh) >= source.refresh_hours * 3600

    # -- refresh -----------------------------------------------------------

    async def refresh(self, source: EpgSource, settings: Settings) -> SourceStatus:
        status = self._status(source.id)
        async with self._lock(source.id):
            status.refreshing = True
            tmp = self.cache_path(source.id).with_suffix(".tmp")
            try:
                self.cache_dir.mkdir(parents=True, exist_ok=True)
                raw = await self._fetch(source)
                if not raw:
                    raise RuntimeError("source produced no data")
                if raw[:2] == GZIP_MAGIC:
                    raw = await asyncio.to_thread(gzip.decompress, raw)
                # Hundreds of megabytes: written from a thread so the event
                # loop is not held up while the kernel takes it.
                await asyncio.to_thread(tmp.write_bytes, raw)

                channels, programmes = await self._in_worker(index_file, str(tmp), source.id)
                if not channels and not programmes:
                    raise RuntimeError("no <channel> or <programme> elements found")

                os.replace(tmp, self.cache_path(source.id))
                # Drop this source's old entries before merging the new ones.
                self.channels = {
                    c.id: c for c in self.channels.values() if c.source_id != source.id
                }
                self._merge_channels(channels)
                status.last_refresh = time.time()
                status.last_error = ""
                status.channels = len(channels)
                status.programmes = programmes
                status.bytes = len(raw)
                log.info(
                    "EPG %s refreshed: %d channels, %d programmes, %.1f MB",
                    source.id, len(channels), programmes, len(raw) / 1e6,
                )
            except Exception as exc:  # noqa: BLE001 - surfaced in the GUI
                status.last_error = str(exc)
                log.warning("EPG %s refresh failed: %s", source.id, exc)
                with contextlib.suppress(OSError):
                    await asyncio.to_thread(tmp.unlink)
            finally:
                status.refreshing = False
        return status

    async def _fetch(self, source: EpgSource) -> bytes:
        if source.kind == "command":
            return await self._run_command(source)
        if source.kind == "file":
            path = Path(source.path).expanduser()
            if not path.exists():
                raise FileNotFoundError(f"no such file: {path}")
            return await asyncio.to_thread(path.read_bytes)
        return await asyncio.to_thread(self._download, source.url)

    @staticmethod
    def _download(url: str) -> bytes:
        request = urllib.request.Request(
            url,
            headers={"User-Agent": "streams-manager/1.0", "Accept-Encoding": "gzip"},
        )
        try:
            with urllib.request.urlopen(request, timeout=FETCH_TIMEOUT) as resp:
                data = resp.read(MAX_FETCH_BYTES + 1)
                if len(data) > MAX_FETCH_BYTES:
                    raise RuntimeError("guide exceeds 512 MB")
                if resp.headers.get("Content-Encoding") == "gzip" and data[:2] == GZIP_MAGIC:
                    data = gzip.decompress(data)
                return data
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"HTTP {exc.code} {exc.reason}") from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(f"could not fetch: {exc.reason}") from exc

    @staticmethod
    async def _run_command(source: EpgSource) -> bytes:
        if source.use_shell:
            proc = await asyncio.create_subprocess_shell(
                source.command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                stdin=asyncio.subprocess.DEVNULL,
                start_new_session=True,
            )
        else:
            proc = await asyncio.create_subprocess_exec(
                *shlex.split(source.command),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                stdin=asyncio.subprocess.DEVNULL,
                start_new_session=True,
            )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=FETCH_TIMEOUT)
        except asyncio.TimeoutError as exc:
            # proc.pid is the group id (start_new_session=True), and unlike
            # os.getpgid() it still works once the child has been reaped.
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, 9)
            raise RuntimeError(f"command timed out after {FETCH_TIMEOUT}s") from exc

        if proc.returncode:
            detail = stderr.decode("utf-8", "replace").strip().splitlines()
            tail = detail[-1] if detail else ""
            raise RuntimeError(f"command exited {proc.returncode}{': ' + tail if tail else ''}")
        return stdout

    def _merge_channels(self, channels: dict[str, EpgChannel]) -> None:
        for cid, entry in channels.items():
            existing = self.channels.get(cid)
            if existing is None:
                self.channels[cid] = entry
            else:
                # Same id from two sources: keep the richer metadata, sum counts.
                existing.programmes += entry.programmes
                if not existing.display_names:
                    existing.display_names = entry.display_names
                if not existing.icon:
                    existing.icon = entry.icon

    # -- matching ----------------------------------------------------------

    def suggest(self, channel: Channel) -> Optional[str]:
        """Best guess at the upstream XMLTV id for one of our channels.

        Tried in descending confidence: the configured tvg-id, our channel id,
        then a normalised name comparison.
        """
        for exact in (channel.tvg_id, channel.id):
            if exact and exact in self.channels:
                return exact

        wanted = {normalise(channel.name), normalise(channel.id)}
        if channel.tvg_id:
            wanted.add(normalise(channel.tvg_id))
        wanted.discard("")

        for cid, entry in self.channels.items():
            if normalise(cid) in wanted:
                return cid
            for name in entry.display_names:
                if normalise(name) in wanted:
                    return cid
        return None

    def resolve(self, channels: list[Channel]) -> dict[str, str]:
        """channel.id -> upstream XMLTV id, for channels that have a match."""
        resolved: dict[str, str] = {}
        for channel in channels:
            if not channel.enabled or not channel.epg_enabled:
                continue
            upstream = self.suggest(channel) if channel.epg_auto else channel.epg_channel
            if upstream and upstream in self.channels:
                resolved[channel.id] = upstream
        return resolved

    # -- the served guide ---------------------------------------------------

    def _guide_plan(
        self, channels: list[Channel], settings: Settings, sources: list[EpgSource]
    ) -> tuple[tuple, float, tuple]:
        """What the guide is built from: (content key, window, build_guide args).

        The content key covers everything that changes what the guide says -
        mappings, names, logos, numbers, trimming settings and the cache files
        themselves - so a change to any of them is seen on the next request.
        """
        resolved = self.resolve(channels)
        by_id = {c.id: c for c in channels}

        # One upstream channel may feed several of ours (e.g. an HD and SD entry).
        remap: dict[str, list[str]] = {}
        for channel_id, upstream in resolved.items():
            remap.setdefault(upstream, []).append(by_id[channel_id].guide_id())
        header = [
            (c.guide_id(), c.name, c.channel_number, c.logo)
            for c in (by_id[channel_id] for channel_id in resolved)
        ]

        files: list[tuple[str, str]] = []
        stamps: list[tuple[int, int]] = []
        for source in sources:
            if not source.enabled:
                continue
            path = self.cache_path(source.id)
            try:
                st = path.stat()
            except OSError:
                continue
            files.append((source.id, str(path)))
            stamps.append((st.st_mtime_ns, st.st_size))

        content = (
            tuple(header),
            tuple(sorted((k, tuple(v)) for k, v in remap.items())),
            tuple(files),
            tuple(stamps),
            settings.epg_past_hours,
            settings.epg_future_days,
        )
        window = (time.time() // GUIDE_WINDOW_STEP) * GUIDE_WINDOW_STEP
        oldest = window - settings.epg_past_hours * 3600 if settings.epg_past_hours else None
        newest = (
            window + GUIDE_WINDOW_STEP + settings.epg_future_days * 86400
            if settings.epg_future_days
            else None
        )
        return content, window, (header, remap, files, oldest, newest)

    def schedule_guide_build(
        self, channels: list[Channel], settings: Settings, sources: list[EpgSource]
    ) -> asyncio.Task:
        """Start building the guide in the background, unless a build is running.

        Only one build runs at a time, and it is never cancelled by whoever was
        waiting on it, so two can never be writing the same file.
        """
        if self._guide_task is None or self._guide_task.done():
            self._guide_task = asyncio.create_task(
                self._build_guide(channels, settings, sources), name="epg-guide-build"
            )
            self._guide_task.add_done_callback(_log_build_failure)
        return self._guide_task

    async def _build_guide(
        self, channels: list[Channel], settings: Settings, sources: list[EpgSource]
    ) -> None:
        content, window, args = self._guide_plan(channels, settings, sources)
        path = self.guide_path()
        if self._guide_built == (content, window) and path.exists():
            return
        await asyncio.to_thread(path.parent.mkdir, parents=True, exist_ok=True)
        started = time.monotonic()
        warnings = await self._in_worker(build_guide, str(path), *args)
        for warning in warnings:
            log.warning("%s", warning)
        self._guide_built = (content, window)
        log.info(
            "XMLTV guide built: %d channels in %.1fs", len(args[0]), time.monotonic() - started
        )

    async def guide(
        self, channels: list[Channel], settings: Settings, sources: list[EpgSource]
    ) -> Optional[Path]:
        """Path of a built guide for these inputs, building it first if needed.

        Returns None only when no guide could be built and none exists.
        """
        path = self.guide_path()
        # A build already running may have started from older inputs, so look
        # again once it finishes; a couple of rounds is plenty in practice.
        for _ in range(3):
            content, window, _args = self._guide_plan(channels, settings, sources)
            built = self._guide_built
            if built is not None and built[0] == content and path.exists():
                if built[1] != window:
                    # Only the trimming window has moved on. The guide on disk
                    # is still right apart from its edges: serve it and catch up
                    # in the background.
                    self.schedule_guide_build(channels, settings, sources)
                return path
            try:
                await asyncio.shield(self.schedule_guide_build(channels, settings, sources))
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - logged by the task's callback
                break
        # Inputs keep changing under us, or the build failed: an older guide is
        # better than none.
        return path if path.exists() else None

    # -- housekeeping ------------------------------------------------------

    def prune(self, keep: set[str]) -> None:
        """Delete cache files for sources that no longer exist."""
        if not self.cache_dir.exists():
            return
        for path in self.cache_dir.glob("*.xml"):
            if path.stem not in keep:
                with contextlib.suppress(OSError):
                    path.unlink()
                    log.info("removed stale EPG cache %s", path.name)

    def disk_usage(self) -> int:
        if not self.cache_dir.exists():
            return 0
        return sum(p.stat().st_size for p in self.cache_dir.glob("*.xml"))

    def clear(self) -> None:
        with contextlib.suppress(OSError):
            shutil.rmtree(self.cache_dir)
        self.channels = {}
        self.status = {}
        self._guide_built = None
