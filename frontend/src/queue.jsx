import { useState } from 'react';
import { Activity, CheckCheck, ChevronDown, CircleAlert, Clock3, ExternalLink, Gauge, History, Inbox, ListOrdered, Pause, Play, Trash2 } from 'lucide-react';
import { label, query, time, useResource } from './api';
import { Metric } from './overview';
import { Badge, Empty, Notice, Panel } from './ui';

const number = new Intl.NumberFormat('ru-RU');

function PublicationCard({ item, status, companies, footer, claimed }) {
  const preview = item.text.replace(/\s+/gu, ' ').trim();
  const channel = item.url?.match(/^https:\/\/t\.me\/([a-zA-Z][\w]{3,})\//)?.[1];
  const source = channel ? '@' + channel : item.source === 'manual:test' ? 'Тестовая новость' : item.source;
  return <li className={'queue-post' + (claimed ? ' claimed' : '')}>
    <details>
      <summary>
        <span className="queue-meta"><strong>{source}</strong><time dateTime={item.published_at}>{time(item.published_at)}</time>
          {status}
        </span>
        {companies}
        <span className="queue-preview">{preview.length > 160 ? preview.slice(0, 160).trimEnd() + '…' : preview}</span>
        <span className="queue-toggle"><ChevronDown size={16} /><span className="when-closed">Раскрыть пост</span><span className="when-open">Свернуть пост</span></span>
      </summary>
      <p className="queue-text">{item.text}</p>
    </details>
    <div className="queue-footer">
      {item.url && <a href={item.url} target="_blank" rel="noreferrer">Источник <ExternalLink size={13} /></a>}
      {footer}
    </div>
  </li>;
}

function QueuePost({ item, running, disabled, command }) {
  return <PublicationCard item={item} claimed={item.processing}
    status={<Badge tone={item.processing ? (running ? 'green' : 'amber') : 'neutral'}>
      {item.lane === 'fresh' ? 'Свежие' : 'История'} · {item.processing ? (running ? 'В обработке' : 'Ожидает возобновления')
        : item.delivery === 'quota' ? 'Ожидает квоту' : item.delivery === 'reconcile' ? 'На сверке' : 'В очереди'}
    </Badge>}
    footer={item.processing
        ? item.started_at && <small>Начало обработки · {time(item.started_at)}</small>
        : <button type="button" disabled={disabled} onClick={() => command('queue/remove', { revision: item.revision })}>
          <Trash2 size={15} />Удалить из очереди
        </button>} />;
}

const bindingTypes = { direct: 'Прямая связь', inferred: 'Гипотеза', uncertain: 'Неуверенная связь' };

export function QueueHistory({ refresh, command, disabled }) {
  const [pages, setPages] = useState([null]);
  const before = pages.at(-1);
  const path = '/api/queue/history';
  const { data, error } = useResource(before === null ? path : query(path, { before }), refresh, before === null ? 5000 : 0);
  return <Panel title="История обработки" icon={History} hint="Недавно обработанные публикации и их связи с компаниями">
    {error && <Notice error>{label(error)}</Notice>}
    {!data && !error && <Empty icon={Clock3}>Загрузка истории…</Empty>}
    {data && !data.items.length && <Empty>{before === null ? 'Обработанных публикаций пока нет.' : 'На этой странице нет публикаций.'}</Empty>}
    <ol className="queue-list">{data?.items.map(item => <PublicationCard key={item.revision} item={item}
      status={<Badge value={item.status} />}
      companies={<span className="history-companies">
        {item.companies.length ? item.companies.map(company => <Badge key={company.id} tone={company.kind === 'direct' ? 'green' : 'purple'}>
          {company.name} · {bindingTypes[company.kind]}
        </Badge>) : <span>Нет сохранённой привязки к компании</span>}
      </span>}
      footer={<><small>Обработано · {time(item.at)}{item.reason && <> · {label(item.reason)}</>}</small>
        {item.status === 'failed' && <button disabled={disabled} onClick={() => command('queue/retry', { revision: item.revision })}>Повторить</button>}</>} />)}</ol>
    {(pages.length > 1 || data?.next) && <div className="actions queue-pages">
      <button className="button" disabled={before === null} onClick={() => setPages(pages.slice(0, -1))}>Назад</button>
      <small>Страница {pages.length}</small>
      <button className="button" disabled={!data?.next} onClick={() => setPages([...pages, data.next])}>Далее</button>
    </div>}
  </Panel>;
}

export function Queue({ refresh, online, busy, command, worker }) {
  const [pages, setPages] = useState([null]);
  const before = pages.at(-1);
  const path = '/api/queue';
  const { data, error } = useResource(before === null ? path : query(path, { before }), refresh, 5000);
  const running = online && worker === 'running';
  const stats = data?.stats;
  return <div className="stack">
    {error && <Notice error>{label(error)}</Notice>}
    {data && <>
      <div className="metrics queue-metrics">
        <Metric title="Ожидают" value={number.format(stats.waiting)} caption="Во всей очереди" icon={Inbox} />
        <Metric title="В обработке" value={online ? number.format(running ? stats.claimed : 0) : '—'}
          caption={!online ? 'Нет связи с обработчиком' : running ? (stats.claimed ? 'Идёт разбор публикации' : data.paused ? 'Очередь на паузе' : 'Обработчик свободен') : label(worker)}
          icon={Activity} tone={running ? 'green' : 'amber'} />
        <Metric title="Обработано за 24 ч" value={number.format(stats.completed)}
          caption={'Из них для контекста · ' + number.format(stats.context)} icon={CheckCheck} tone="green" />
        <Metric title="Ошибки за 24 ч" value={number.format(stats.failed)} caption="Неудачные обработки" icon={CircleAlert} tone="amber" />
      </div>
      <Panel title="Параллелизм очередей" icon={ListOrdered} hint="Значение 0 приостанавливает запуск новых задач.">
        <div className="queue-quotas">{Object.entries(data.lanes).map(([lane, { slots, active, unfinished }]) =>
          <form key={lane + slots} onSubmit={event => {
            event.preventDefault();
            command('queue/slots', { lane, slots: Number(new FormData(event.currentTarget).get('slots')) });
          }}>
            <strong>{lane === 'fresh' ? 'Свежие' : 'История'}</strong>
            <p>В работе · {active}　 Незавершённых · {unfinished}</p>
            <label>Параллельных задач<input type="number" name="slots" min="0" max="6" required defaultValue={slots} /></label>
            <button className="button" disabled={!online || busy}>Сохранить</button>
          </form>)}</div>
      </Panel>
      <Panel title="Запросы к OpenRouter" icon={Gauge} hint="Расход лимитов бесплатных моделей обработчиком">
        <div className="queue-quotas">{[['За минуту', data.quota.minute, data.quota.minute_limit], ['История за минуту', data.quota.history_minute_used, data.quota.history_minute], ['С начала суток UTC', data.quota.day, data.quota.fresh_day + data.quota.history_day]].map(([name, used, max]) =>
          <label key={name}><span>{name}<strong>{number.format(used)} / {number.format(max)}</strong></span>
            {max > 0 && <meter min={0} max={max} value={used} high={max * .9} optimum={0} aria-label={name} />}
            {used >= max && <small>Лимит исчерпан</small>}
          </label>)}</div>
        <p>Свежие · {data.quota.fresh_used}　 История · {data.quota.history_used}　 Заимствовано · {data.quota.borrowed}</p>
        <form key={[data.quota.minute_limit, data.quota.history_minute, data.quota.fresh_day, data.quota.history_day].join('-')}
          onSubmit={event => {
            event.preventDefault();
            command('queue/quota', Object.fromEntries(Array.from(new FormData(event.currentTarget), ([key, value]) => [key, Number(value)])));
          }}>
          <div className="queue-quotas">{Object.entries({ minute_limit: 'Общий предел за минуту', history_minute: 'История за минуту',
            fresh_day: 'Свежие за сутки', history_day: 'История за сутки' }).map(([key, title]) =>
            <label key={key}>{title}<input type="number" name={key} required min={key === 'minute_limit' ? 1 : 0}
              max="1000" defaultValue={data.quota[key]} /></label>)}</div>
          <button className="button" disabled={!online || busy}>Сохранить квоты</button>
        </form>
      </Panel>
    </>}
    <Panel title="Публикации" icon={ListOrdered} hint={data?.paused ? 'Очередь на паузе. Новые публикации продолжают поступать.' : 'Сначала самые новые по дате публикации'}
      actions={data && <button className="button" disabled={!online || busy || Boolean(error)}
        onClick={() => command('queue/pause', { paused: !data.paused })}>
        {data.paused ? <Play size={16} /> : <Pause size={16} />}
        {data.paused ? 'Продолжить обработку' : 'Приостановить обработку'}
      </button>}>
      {!data && !error && <Empty icon={Clock3}>Загрузка очереди…</Empty>}
      {data && !data.items.length && <Empty>{pages.length === 1 ? 'Очередь пуста.' : 'На этой странице больше нет новостей.'}</Empty>}
      <ol className="queue-list">{data?.items.map(item => <QueuePost key={item.revision} item={item}
        running={running} disabled={!online || busy || Boolean(error)} command={command} />)}</ol>
      {(pages.length > 1 || data?.next) && <div className="actions queue-pages">
        <button className="button" disabled={pages.length === 1} onClick={() => setPages(pages.slice(0, -1))}>Назад</button>
        <small>Страница {pages.length}</small>
        <button className="button" disabled={!data?.next} onClick={() => setPages([...pages, data.next])}>Далее</button>
      </div>}
    </Panel>
  </div>;
}
