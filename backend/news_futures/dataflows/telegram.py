"""Pull channel differences from application-owned pts, with push notifications as wakeups."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
import getpass
import json
import logging
import os
from pathlib import Path
import re
import sys
from typing import Any, Protocol
from uuid import uuid4

from sqlalchemy.exc import DBAPIError

from news_futures.credentials import load_credentials
from news_futures.storage.publications import Archive
from news_futures.simulation import process_publication
from news_futures.common.errors import CredentialsError
from news_futures.common.paths import PACKAGE
from news_futures.dataflows.publications import Publication, utc_now


@dataclass(frozen=True)
class Source:
    channel_id: int
    username: str

    @property
    def id(self) -> str:
        return f'telegram:{self.channel_id}'


@dataclass(frozen=True)
class Difference:
    pts: int
    publications: list[Publication]
    final: bool = True
    too_long: bool = False
    timeout: int = 5


class Transport(Protocol):
    async def resolve(self, username: str) -> Source: ...
    async def current_pts(self, source: Source) -> int: ...
    async def history(self, source: Source, since: datetime, until: datetime) -> list[Publication]: ...
    async def difference(self, source: Source, pts: int) -> Difference: ...


def configured_channels(path: Path) -> list[str]:
    return validate_channels(json.loads(path.read_text(encoding='utf-8'))['channels'])


def validate_channels(channels: object) -> list[str]:
    if (not isinstance(channels, list) or not channels
            or any(not isinstance(name, str) or not re.fullmatch(r'[a-zA-Z][a-zA-Z0-9_]{4,31}', name)
                   for name in channels)):
        raise ValueError('Config must contain a nonempty channels list of Telegram usernames')
    names = [name.lower() for name in channels]
    if len(set(names)) != len(names):
        raise ValueError('Duplicate Telegram source')
    return names


class ChannelCollector:
    def __init__(
        self, transport: Transport, archive: Archive, username: str, once: bool, *,
        first_poll: asyncio.Event | None = None,
        on_source: Callable[[str, bool, int], None] | None = None,
        live_since: datetime | None = None,
    ) -> None:
        self._transport = transport
        self._archive = archive
        self._username = username
        self._once = once
        self._first_poll = first_poll
        self._on_source = on_source
        self._live_since = live_since
        self._source: Source | None = None
        self._wake = asyncio.Event()

    def wake(self, channel_id: int | None) -> None:
        if self._source is not None and self._source.channel_id == channel_id:
            self._wake.set()

    async def _initialize_cursor(self, source: Source) -> dict[str, Any]:
        pts = await self._transport.current_pts(source)
        until = utc_now()
        since = until - timedelta(days=7)
        history = await self._transport.history(source, since, until)
        history.sort(key=lambda item: item.edited_at or item.published_at)
        self._archive.save_batch(
            source.id, pts, history, historical=self._live_since is None, checked_at=until,
            history_since=since, history_before=self._live_since,
            notices=('initial_history_available_only_7_days', 'prior_and_intermediate_editions_unavailable'),
        )
        state = self._archive.cursor(source.id)
        assert state is not None
        return state

    async def _recover_history(
        self, source: Source, history_since: str, publications: list[Publication],
    ) -> tuple[int, list[Publication]]:
        # Snapshot before scanning, so updates during recovery remain replayable.
        pts = await self._transport.current_pts(source)
        history = await self._transport.history(source, datetime.fromisoformat(history_since), utc_now())
        return pts, sorted(history + publications, key=lambda item: item.edited_at or item.published_at)

    async def collect(self) -> int:
        if self._source is None:
            self._source = await self._transport.resolve(self._username)
        source = self._source
        self._wake.clear()
        state = self._archive.cursor(source.id)
        if state is None:
            state = await self._initialize_cursor(source)
        while True:
            requested_at = utc_now()
            difference = await self._transport.difference(source, state['pts'])
            notices: tuple[str, ...] = ()
            publications = difference.publications
            if difference.too_long:
                pts, publications = await self._recover_history(
                    source, state['history_since'], publications,
                )
                notices = ('channel_difference_too_long', 'history_available_only',
                           'intermediate_editions_and_deleted_posts_unrecoverable')
            else:
                pts = difference.pts
            if pts == state['pts'] and (not difference.final or difference.too_long):
                raise ValueError('channel_cursor_stalled')
            checkpoint_time = (requested_at if difference.final and not difference.too_long
                               else datetime.fromisoformat(state['checked_at']))
            self._archive.save_batch(
                source.id, pts, publications,
                history_before=checkpoint_time.replace(microsecond=0) if difference.too_long else None,
                notices=notices, checked_at=checkpoint_time,
            )
            state = self._archive.cursor(source.id)
            assert state is not None
            if difference.final and not difference.too_long:
                return max(1, difference.timeout)

    async def watch(self) -> bool:
        while True:
            delay = 5
            ok = False
            try:
                delay = await self.collect()
                ok = True
                assert self._source is not None
                print(json.dumps({'source': self._source.id, 'status': 'received'}, ensure_ascii=False), flush=True)
            except Exception as error:
                # Exception messages can contain phone numbers, requests or session material.
                code = type(error.orig if isinstance(error, DBAPIError) else error).__name__
                identity = self._source.id if self._source else f'telegram:@{self._username}'
                try:
                    self._archive.notice(identity, code)
                except Exception:
                    pass  # Storage can be unavailable too; stderr remains an independent signal.
                print(json.dumps({'source': identity, 'error': code}), file=sys.stderr, flush=True)
                delay = max(5, int(getattr(error, 'seconds', 5)))
            if self._on_source is not None:
                self._on_source(self._username, ok, delay)
            if self._once:
                return ok
            if self._first_poll is not None:
                self._first_poll.set()
            if ok:
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=delay)
                except TimeoutError:
                    pass
            else:
                await asyncio.sleep(delay)


async def process_queue(process: Callable[[], Awaitable[None]]) -> None:
    while True:
        try:
            await process()
        except Exception as error:
            print(json.dumps({'worker': 'publications', 'error': type(error).__name__}),
                  file=sys.stderr, flush=True)
        await asyncio.sleep(1)


def default_session() -> Path:
    base = Path(os.environ.get('LOCALAPPDATA') or os.environ.get('XDG_STATE_HOME')
                or str(Path.home() / '.local' / 'state'))
    return base / 'news-futures' / 'telegram' / 'user.session'


def session_path(path: Path) -> Path:
    path = path.resolve()
    repository = PACKAGE.parents[1]
    if path.is_relative_to(repository):
        raise ValueError('MTProto session must be outside the repository')
    return path if path.suffix == '.session' else Path(str(path) + '.session')


class TelethonTransport:
    def __init__(self, client: Any):
        self.client = client
        self.entities: dict[int, Any] = {}

    async def resolve(self, username: str) -> Source:
        from telethon import types
        entity = await self.client.get_entity(username)
        if not isinstance(entity, types.Channel) or not entity.broadcast:
            raise ValueError('Configured source must be a broadcast channel')
        if entity.left:
            raise ValueError('Join the configured channel in Telegram before collecting')
        self.entities[entity.id] = entity
        return Source(entity.id, username)

    async def current_pts(self, source: Source) -> int:
        from telethon import functions
        full = await self.client(functions.channels.GetFullChannelRequest(self.entities[source.channel_id]))
        return int(full.full_chat.pts)

    def publication(self, source: Source, message: Any, change: str = 'new') -> Publication | None:
        from telethon import types
        if not isinstance(message, types.Message) or message.date is None:
            return None
        if not isinstance(message.peer_id, types.PeerChannel) or message.peer_id.channel_id != source.channel_id:
            raise ValueError('Message from an unconfigured channel')
        links = tuple(dict.fromkeys(entity.url for entity in message.entities or []
                                    if isinstance(entity, types.MessageEntityTextUrl)
                                    and entity.url.startswith(('https://', 'http://')) and len(entity.url) <= 300))[:12]
        return Publication(
            source=source.id, external_id=str(message.id),
            url=f'https://t.me/{source.username}/{message.id}',
            text=message.message or '', published_at=message.date, received_at=utc_now(),
            edited_at=message.edit_date,
            unread_media=message.media is not None and not isinstance(message.media, types.MessageMediaEmpty),
            change=change if change == 'delete' else ('edit' if message.edit_date else change),
            cited_urls=links,
        )

    async def history(self, source: Source, since: datetime, until: datetime) -> list[Publication]:
        publications = []
        async for message in self.client.iter_messages(
            self.entities[source.channel_id], offset_date=until + timedelta(seconds=1), limit=None,
        ):
            if message.date < since:
                break
            if message.date > until:
                continue
            publication = self.publication(source, message)
            if publication:
                publications.append(publication)
        return publications

    async def difference(self, source: Source, pts: int) -> Difference:
        from telethon import functions, types
        result = await self.client(functions.updates.GetChannelDifferenceRequest(
            channel=self.entities[source.channel_id], filter=types.ChannelMessagesFilterEmpty(),
            pts=pts, limit=100, force=True,
        ))
        publications = []
        too_long = isinstance(result, types.updates.ChannelDifferenceTooLong)
        messages = result.messages if too_long else getattr(result, 'new_messages', [])
        for message in messages:
            publication = self.publication(source, message)
            if publication:
                publications.append(publication)
        for update in getattr(result, 'other_updates', []):
            if isinstance(update, types.UpdateEditChannelMessage):
                publication = self.publication(source, update.message, 'edit')
                if publication:
                    publications.append(publication)
            elif isinstance(update, types.UpdateDeleteChannelMessages):
                if update.channel_id != source.channel_id:
                    raise ValueError('Deletion from an unconfigured channel')
                for message_id in update.messages:
                    now = utc_now()
                    publications.append(Publication(
                        source.id, str(message_id), f'https://t.me/{source.username}/{message_id}',
                        '', now, now, change='delete',
                    ))
        next_pts = result.dialog.pts if too_long else result.pts
        return Difference(int(next_pts), publications, bool(result.final), too_long,
                          getattr(result, 'timeout', None) or 5)


async def open_client(path: Path, login: bool) -> Any:
    from telethon import TelegramClient, errors
    credentials = load_credentials('telegram')
    api_id = credentials.get('api_id')
    api_hash = credentials.get('api_hash')
    if (type(api_id) is not int or api_id <= 0 or not isinstance(api_hash, str)
            or not re.fullmatch(r'[a-fA-F0-9]{32}', api_hash)):
        raise CredentialsError('Заполните telegram.api_id и telegram.api_hash в .local/credentials.toml.')
    path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger('news_futures.telethon')
    logger.handlers = [logging.NullHandler()]
    logger.propagate = False
    client = TelegramClient(str(path), api_id, api_hash, receive_updates=False,
                            flood_sleep_threshold=0, base_logger=logger)
    try:
        await client.connect()
        if not await client.is_user_authorized():
            if not login:
                raise ValueError('Run telegram-login locally first')
            if not sys.stdin.isatty():
                raise ValueError('Authorization requires a local interactive terminal')
            phone = getpass.getpass('Telegram phone (hidden): ')
            await client.send_code_request(phone)
            try:
                await client.sign_in(phone, getpass.getpass('Telegram code (hidden): '))
            except errors.SessionPasswordNeededError:
                await client.sign_in(password=getpass.getpass('Telegram 2FA password: '))
        me = await client.get_me()
        if me.bot:
            raise ValueError('A Telegram user session is required')
        return client
    except BaseException:
        await client.disconnect()
        raise


async def run_telegram(
    config: Path | list[str], database: Path, path: Path, once: bool, *,
    process: Callable[[], Awaitable[None]] | None = None,
    on_source: Callable[[str, bool, int], None] | None = None,
    live_since: datetime | None = None,
) -> int:
    channels = configured_channels(config) if isinstance(config, Path) else config
    path = session_path(path)
    client = await open_client(path, login=False)
    archive: Archive | None = None
    try:
        from telethon import events, functions, types
        identity_path = path.with_suffix('.identity')
        if not identity_path.exists():
            with identity_path.open('x', encoding='utf-8') as identity:
                identity.write(str(uuid4()))
        archive = Archive(database)
        state = await client(functions.updates.GetStateRequest())
        archive.bind_session(identity_path.read_text(encoding='utf-8'), (await client.get_me()).id, {
            'pts': state.pts, 'qts': state.qts, 'seq': state.seq, 'date': state.date.isoformat(),
        })
        transport = TelethonTransport(client)
        ready = [asyncio.Event() for _ in channels]
        collectors = [ChannelCollector(transport, archive, name, once, first_poll=polled,
                                       on_source=on_source, live_since=live_since)
                      for name, polled in zip(channels, ready)]

        async def channel_update(update: Any) -> None:
            channel_id = (getattr(update.message.peer_id, 'channel_id', None)
                          if isinstance(update, (types.UpdateNewChannelMessage, types.UpdateEditChannelMessage))
                          else update.channel_id)
            for collector in collectors:
                collector.wake(channel_id)

        if not once:
            client.add_event_handler(channel_update, events.Raw(types=(
                types.UpdateNewChannelMessage, types.UpdateEditChannelMessage,
                types.UpdateDeleteChannelMessages, types.UpdateChannelTooLong,
            )))
            await client.set_receive_updates(True)

        async def simulate() -> None:
            assert archive is not None
            archive.process_pending(process_publication)

        consume = process if process is not None else simulate
        async with asyncio.TaskGroup() as tasks:
            watchers = [tasks.create_task(collector.watch()) for collector in collectors]
            if not once:
                await asyncio.gather(*(polled.wait() for polled in ready))
                tasks.create_task(process_queue(consume))
        await consume()
        return 0 if all(watcher.result() for watcher in watchers) else 1
    finally:
        if archive:
            archive.db.close()
        await client.disconnect()


async def login_telegram(path: Path) -> int:
    client = await open_client(session_path(path), login=True)
    await client.disconnect()
    print('Telegram user session authorized locally.')
    return 0
