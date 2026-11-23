"""Validate and apply local operator profile edits."""

from collections.abc import Iterator
from contextlib import contextmanager
import json
from typing import Any

from news_futures.agents.routing import DecisionsSettings, RoutingModel
from news_futures.credentials import load_token
from news_futures.storage.database import has_table, read_archive
from news_futures.storage.locks import exclusive_operation
from news_futures.storage.operator_state import OperatorState
from news_futures.storage.trades import active_cycles
from news_futures.brokers.tbank import TBankReader, sandbox_client
from news_futures.dataflows.telegram import validate_channels
from news_futures.config import CHAT_ROLES, RuntimeSettings, cycle_inputs, groq_models, role_models
from news_futures.common.errors import CredentialsError
from news_futures.dataflows.publications import utc_now


def profile_view(settings: RuntimeSettings) -> dict[str, Any]:
    return settings.model_dump(include={'mode', 'account_id'})


class Preferences:
    def __init__(self, settings: RuntimeSettings, channels: list[str], state: OperatorState):
        self.base = settings
        self.state = state
        inputs = cycle_inputs(settings)
        models = role_models(inputs)
        models.pop('decisions')
        routing = DecisionsSettings.model_validate_json(inputs['decisions'])
        self.default: dict[str, Any] = {'mode': settings.mode, 'channels': channels,
                                       'models': models, 'aggregator': settings.chat_aggregator,
                                       'routing': routing.model_dump(include={'model', 'transport'}),
                                       'groq_models': groq_models(settings)}
        self.active = self.initial_active(self.saved())
        self.profile_at: str | None = None
        self.models_at: str | None = None

    def initial_active(self, values: dict[str, Any]) -> dict[str, Any]:
        if values['aggregator'] == 'groq':
            models = values['groq_models']
            return values | {'models': models, 'routing': {'model': models['decisions'], 'transport': 'chat'}}
        return values | {'models': values['models'] | {'decisions': values['routing']['model']}}

    def saved(self, values: dict[str, Any] | None = None) -> dict[str, Any]:
        if values is None:
            values = self.state.saved()
        if values.get('account_id') != self.base.account_id:
            values = {}
        saved = {key: values.get(key, default) for key, default in self.default.items()}
        for key in ('models', 'groq_models'):
            saved[key] = {role: saved[key].get(role, model) for role, model in self.default[key].items()}
        return saved

    def view(self) -> dict[str, Any]:
        stored = self.state.saved()
        changed_at = stored.get('changed_at') if stored.get('account_id') == self.base.account_id else None
        return {'saved': self.saved(stored), 'active': self.active, 'changed_at': changed_at,
                'models_at': self.models_at, 'profile_at': self.profile_at}

    def runtime(self, values: dict[str, Any]) -> RuntimeSettings:
        return self.base.model_copy(update={'mode': values['mode'], 'chat_aggregator': values['aggregator']})

    def prepare(self) -> tuple[dict[str, Any], list[str], bytes]:
        values = self.saved()
        runtime = self.runtime(values)
        self.active = self.initial_active(values)
        self.models_at = None
        self.profile_at = None
        return profile_view(runtime), values['channels'], json.dumps({
            'settings': runtime.model_dump(mode='json'), 'channels': values['channels'],
        }).encode()

    @contextmanager
    def exclusive_profile(self) -> Iterator[None]:
        with exclusive_operation(self.base.data_dir / 'runtime-lock') as runtime:
            if not runtime:
                raise ValueError('account_unconfirmed')
            with exclusive_operation(self.base.events, 'sandbox') as execution:
                if not execution:
                    raise ValueError('account_unconfirmed')
                yield

    def require_flat(self, settings: RuntimeSettings) -> None:
        with read_archive(settings.events) as db:
            if db is not None:
                if active_cycles(db, settings.account_id):
                    raise ValueError('account_has_operations')
                if has_table(db, 'entry_reservations') and db.exec_driver_sql(
                    'SELECT 1 FROM entry_reservations WHERE account_id = %s', (settings.account_id,),
                ).mappings().fetchone():
                    raise ValueError('account_has_operations')
        try:
            with sandbox_client(settings.ca_file, read_only=True) as client:
                position, orders = TBankReader(client, settings.account_id, '', None).account_activity()
        except Exception as error:
            raise ValueError('account_unconfirmed') from error
        if position or orders:
            raise ValueError('account_has_position' if position else 'account_has_operations')

    def save(self, body: dict[str, Any], *, stopped: bool) -> None:
        stored = self.state.saved()
        saved = self.saved(stored)
        if body.get('base') != saved:
            raise ValueError('settings_conflict')
        mode = body.get('mode')
        if mode not in ('sandbox', 'observation'):
            raise ValueError('invalid_mode')
        try:
            channels = validate_channels(body.get('channels'))
        except ValueError as error:
            raise ValueError('invalid_channels') from error
        aggregator = body.get('aggregator', saved['aggregator'])
        if aggregator not in ('openrouter', 'groq'):
            raise ValueError('invalid_aggregator')
        models = body.get('models')
        groq_models = body.get('groq_models', saved['groq_models'])
        for choices, roles in ((models, set(CHAT_ROLES)), (groq_models, {*CHAT_ROLES, 'decisions'})):
            if (not isinstance(choices, dict) or choices.keys() != roles
                    or not all(isinstance(model, str) and len(model) <= 200 for model in choices.values())):
                raise ValueError('invalid_models')
        try:
            routing = RoutingModel.model_validate(body.get('routing', saved['routing']))
            if routing.aggregator != 'openrouter':
                raise ValueError('invalid_routing')
        except ValueError as error:
            raise ValueError('invalid_routing') from error
        values = {'mode': mode, 'channels': channels, 'models': models,
                  'routing': routing.model_dump(exclude={'aggregator'}),
                  'aggregator': aggregator, 'groq_models': groq_models, 'account_id': self.base.account_id}
        candidate = self.runtime(values)
        try:
            cycle_inputs(candidate, models, aggregator='openrouter', routing=routing)
            cycle_inputs(candidate, groq_models, aggregator='groq')
        except ValueError as error:
            raise ValueError('invalid_models') from error
        if aggregator != saved['aggregator']:
            try:
                load_token(aggregator, 'api_key')
            except CredentialsError as error:
                raise ValueError(f'invalid_{aggregator}_credentials') from error
        mode_changed = mode != saved['mode']
        if mode_changed and not stopped:
            raise ValueError('mode_requires_stop')
        if mode_changed:
            # Changing the execution profile requires a broker check with no concurrent local executor.
            with self.exclusive_profile():
                self.require_flat(self.runtime(self.active))
                self.state.save_settings(values, expected=stored)
        else:
            self.state.save_settings(values, expected=stored)
        if mode_changed:
            self.active = self.active | {'mode': mode}
            self.profile_at = utc_now().isoformat()
