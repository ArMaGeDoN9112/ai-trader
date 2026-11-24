from datetime import datetime, timedelta
import os
from typing import Any

from celery import Celery
from celery.app.task import Task

from news_futures.common.errors import error_code
from news_futures.config import RuntimeSettings
from news_futures.dataflows.publications import TEST_SOURCE, utc_now
from news_futures.llm_clients.quota import QuotaWait
from news_futures.startup import runtime_clients
from news_futures.storage.delivery import LANES, RevisionQueue
from news_futures.storage.locks import exclusive_operation
from news_futures.storage.publications import Archive
from news_futures.workflow import StageFailure


app = Celery('publications', broker=os.environ.get('CELERY_BROKER_URL', 'amqp://localhost//'))
app.conf.update(task_queues={lane: {'routing_key': lane, 'durable': True} for lane in LANES},
                task_default_delivery_mode='persistent', broker_transport_options={'confirm_publish': True},
                broker_connection_timeout=3, task_acks_late=True, task_reject_on_worker_lost=True,
                task_ignore_result=True, worker_prefetch_multiplier=1, task_serializer='json', accept_content=['json'])


class RevisionConsumer(Task):  # type: ignore[misc]
    name = 'publications.process_revision'

    def run(self, profile: str, run_id: str, revision: str, lane: str, token: str) -> None:
        settings = RuntimeSettings.model_validate_json(profile)
        with exclusive_operation(settings.publications, revision) as acquired:
            if not acquired:
                return
            with Archive(settings.publications) as archive:
                queue = RevisionQueue(archive)
                row = queue.claim(revision, lane, token, run_id, settings.mode)
                if not row:
                    return
                self._process_claimed(settings, archive, queue, row, run_id, revision, lane)

    def _process_claimed(self, settings: RuntimeSettings, archive: Archive, queue: RevisionQueue, row: dict[str, Any],
                         run_id: str, revision: str, lane: str) -> None:
        publication, result = row['publication'], row['result']

        def applied(**controls: Any) -> None:
            queue.record_controls(run_id, controls)

        try:
            with runtime_clients(settings, run_id=run_id, lane=lane,
                                 revision=revision, on_controls=applied) as (runtime, _):
                with runtime.storage.events() as events:
                    if runtime.broker and publication['source'] != TEST_SOURCE:
                        reconciliation = runtime.account.reconcile(events, runtime.broker)
                        if reconciliation and reconciliation['status'] == 'blocked':
                            queue.defer(revision, utc_now() + timedelta(seconds=5), lane, 'reconcile')
                            return
                    if lane == 'fresh' or publication['source'] == TEST_SOURCE:
                        runtime.position, _ = runtime.account.position(events)
                runtime.process_revision(archive, publication, result, historical=lane == 'history')
        except QuotaWait as wait:
            now = utc_now()
            if lane == 'fresh' and (wait.daily or wait.until >= datetime.fromisoformat(result['deadline_at'])):
                queue.defer(revision, now, 'history', 'ready')
            else:
                queue.defer(revision, wait.until, lane, 'quota', wait.version)
            return
        except Exception as error:
            result.update(status='failed', reason=error_code(error))
            if isinstance(error, StageFailure):
                result['stage'] = error.stage
        result['latency_ms'] = round((utc_now() - datetime.fromisoformat(publication['received_at'])).total_seconds() * 1000)
        if result['status'] == 'failed':
            reason = result['reason']
            transient = (reason in ('service_unavailable', 'OperationalError', 'APIConnectionError',
                                    'InternalServerError', 'ConnectError', 'RemoteProtocolError', 'ReadError',
                                    'WriteError', 'ConnectionError', 'http_408', 'http_429', 'RateLimitError') or 'timeout' in reason.lower()
                         or reason.startswith('http_5'))
            queue.record_failure(result, transient)
            return
        archive.save_result(result)


class RevisionProducer:
    def __init__(self, settings: RuntimeSettings, run_id: str, task: RevisionConsumer) -> None:
        self._settings = settings
        self._run_id = run_id
        self._task = task

    def publish_pending(self) -> dict[str, Any] | None:
        settings = self._settings
        with Archive(settings.publications) as archive:
            queue = RevisionQueue(archive)
            queue.set_timeout(settings.signal_timeout_seconds)
            messages = queue.reserve()
            for index, (revision, lane, token) in enumerate(messages):
                try:
                    self._task.apply_async(
                        args=(settings.model_dump_json(), self._run_id, revision, lane, token),
                        queue=lane, retry=False, expires=30, confirm_timeout=3,
                    )
                except Exception:
                    queue.release_unpublished([pending_token for _, _, pending_token in messages[index:]])
                    raise
            return queue.applied_controls(self._run_id)


revision_task = RevisionConsumer()
app.register_task(revision_task)
