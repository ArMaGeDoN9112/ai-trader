import { useState } from 'react';
import { Bot, Radio, Save, SlidersHorizontal } from 'lucide-react';
import { label, time } from './api';
import { Empty, Facts, Notice, Panel } from './ui';

const roles = [['analyst', 'Аналитик'], ['critic', 'Критик']];
const aggregators = { openrouter: 'OpenRouter', groq: 'Groq' };
const routingTransports = { decisions: 'System One', chat: 'Chat Completions' };
const lines = value => value.split('\n').map(line => line.trim()).filter(Boolean);

export function Settings({ settings, status, online, busy, command, error }) {
  const [draft, setDraft] = useState(null);
  if (!settings) return <Panel title="Конфигурация" icon={SlidersHorizontal}><Empty>Загрузка настроек…</Empty></Panel>;
  const { saved, active, changed_at, models_at, profile_at } = settings;
  const values = draft || { mode: saved.mode, channels: saved.channels.join('\n'),
    aggregator: saved.aggregator, models: saved.models, groq_models: saved.groq_models, routing: saved.routing };
  const set = (field, value) => setDraft({ ...values, base: draft?.base || saved, [field]: value });
  const setRouting = (field, value) => set('routing', { ...values.routing, [field]: value });
  const isGroq = values.aggregator === 'groq';
  const modelField = isGroq ? 'groq_models' : 'models';
  const setModel = (role, value) => set(modelField, { ...values[modelField], [role]: value.trim() });
  const restart = JSON.stringify(active.channels) !== JSON.stringify(saved.channels);
  const activeModels = roles.map(([id, name]) => [name, <span className="mono">{active.models[id]}</span>]);
  return <form className="stack" onSubmit={async event => {
    event.preventDefault();
    const result = await command('settings', { base: draft?.base || saved, mode: values.mode, channels: lines(values.channels),
      aggregator: values.aggregator, models: values.models, groq_models: values.groq_models, routing: values.routing });
    if (result) setDraft(null);
  }}>
    <div className="settings-grid">
      <Panel title="Режим работы" icon={SlidersHorizontal}>
        <Facts rows={[['Счёт', status.account_id || '—'], ['Активный режим', label(active.mode)],
          ['Применено', time(profile_at)]]} />
        <label className="field">Сохранённый режим<select value={values.mode}
          disabled={!['stopped', 'failed'].includes(status.worker) || !online || busy}
          onChange={event => set('mode', event.target.value)}>
          <option value="observation">Наблюдение</option><option value="sandbox">Песочница</option>
        </select></label>
        <p className="muted">Смена режима требует остановки обработчика и сверки свободного счёта.</p>
        {values.mode === 'sandbox' && <p className="muted">Заявки по предложениям отправляются вручную.</p>}
      </Panel>
      <Panel title="Источники Telegram" icon={Radio}>
        <Facts rows={[['Активные каналы', active.channels.map(name => '@' + name).join(', ') || '—']]} />
        <label className="field">Сохранённые каналы<textarea rows={5} spellCheck={false} aria-invalid={error === 'invalid_channels'}
          value={values.channels} onChange={event => set('channels', event.target.value)} /></label>
        <p className="muted">По одному имени канала в строке. Изменения вступают в силу после перезапуска.</p>
        {restart && <Notice>Настройки профиля сохранены. Для применения перезапустите обработчик.</Notice>}
      </Panel>
    </div>
    <Panel title="Провайдер и модели" icon={Bot} hint="Настройки моделей применяются со следующей редакции без перезапуска">
      <div className="settings-grid">
        <div><h3 className="subheading">Применённые модели</h3><Facts rows={[
          ['Провайдер моделей', models_at ? aggregators[active.aggregator] : '—'],
          ['Маршрутизация', <span className="mono">{active.routing.model}</span>],
          ['API маршрутизации', `${aggregators[active.aggregator]} · ${routingTransports[active.routing.transport]}`],
          ...activeModels, ['Применено', time(models_at)],
        ]} /></div>
        <div className="stack compact">
          <label className="field">Провайдер моделей<select id="chat-aggregator" value={values.aggregator}
            aria-invalid={['invalid_aggregator', 'invalid_groq_credentials', 'invalid_openrouter_credentials'].includes(error)}
            onChange={event => set('aggregator', event.target.value)}>
            {Object.entries(aggregators).map(([id, name]) => <option key={id} value={id}>{name}</option>)}
          </select></label>
          {isGroq ? <p className="muted">API маршрутизации · Groq Chat Completions</p>
            : <label className="field">API маршрутизации OpenRouter<select id="routing-transport"
            value={values.routing.transport} aria-invalid={error === 'invalid_routing'}
            onChange={event => setRouting('transport', event.target.value)}>
            {Object.entries(routingTransports).map(([id, name]) => <option key={id} value={id}>{name}</option>)}
          </select></label>}
          <label className="field">Модель маршрутизации
            <input id="routing-model" spellCheck={false} value={isGroq ? values.groq_models.decisions : values.routing.model}
              required maxLength={200} aria-invalid={error === (isGroq ? 'invalid_models' : 'invalid_routing')}
              onChange={event => isGroq ? setModel('decisions', event.target.value) : setRouting('model', event.target.value.trim())} />
          </label>
          {(isGroq || values.routing.transport === 'chat') && <p className="muted">Укажите ID модели с поддержкой JSON Schema.</p>}
          {roles.map(([id, name]) => <label className="field" key={id}>{name}
            <input spellCheck={false} value={values[modelField][id]} required aria-invalid={error === 'invalid_models'}
              onChange={event => setModel(id, event.target.value)} />
          </label>)}
        </div>
      </div>
    </Panel>
    <div className="save-bar"><small>Последнее сохранение · {time(changed_at)}</small>
      {draft && <button className="button secondary" type="button" onClick={() => setDraft(null)}>Сбросить правки</button>}
      <button className="button primary" disabled={busy || !online || !draft}><Save size={16} />Сохранить настройки</button>
    </div>
  </form>;
}
