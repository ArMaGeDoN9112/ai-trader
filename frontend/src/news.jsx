import { useState } from 'react';
import { ChevronRight, FileText, Layers3, Search, Workflow } from 'lucide-react';
import { bindingLabel, companyName, contractName, contractOptions, label, route, time, useResource } from './api';
import { Badge, DecisionList, Empty, Filter, Notice, Panel, PositionValue, SourceLinks, Step } from './ui';

export function Decisions({ news }) {
  const [filters, set] = useState({ company: '', contract: '', result: '', from: '', to: '' });
  function props(name) {
    return { id: 'decision-' + name, value: filters[name],
      onChange: event => set({ ...filters, [name]: event.target.value, ...(name === 'company' ? { contract: '' } : {}) }) };
  }
  const { company, contract, result, from, to } = filters;
  const companies = Object.keys(news.companies).map(id => [id, companyName(news, id)]).sort((a, b) => a[1].localeCompare(b[1], 'ru'));
  const results = [...new Set(['processing', 'skipped', 'blocked', 'rejected', 'failed',
    'candidate', 'protected', 'closed', ...news.decisions.map(row => row.status)])];
  const until = to ? new Date(to + 'T00:00:00') : null;
  if (until) until.setDate(until.getDate() + 1);
  const rows = news.decisions.filter(row => {
    const stamp = Date.parse(row.at);
    return (!company || row.companies.includes(company)) && (!contract || row.contracts.includes(contract)) &&
      (!result || result === row.status) && (!from || stamp >= Date.parse(from + 'T00:00:00')) && (!until || stamp < until);
  });
  return <div id="decisions-screen"><Panel title="Журнал решений" icon={FileText}>
    <div className="filters">
      <Filter title="Компания" options={companies} empty="Все компании" {...props('company')} />
      <Filter title="Серия" options={contractOptions(news, company)} empty="Все серии" {...props('contract')} />
      <Filter title="Результат" options={results.map(value => [value, label(value)])} empty="Все результаты" {...props('result')} />
      <label className="field">С даты<input type="date" {...props('from')} /></label>
      <label className="field">По дату<input type="date" {...props('to')} /></label>
    </div>
    <DecisionList id="decisions" rows={rows} news={news} from="decisions" />
  </Panel></div>;
}

function tickerMatches(rows, news, term) {
  return rows.filter(item => [item.ticker, item.asset, item.uid, ...(news.companies[item.company_id]?.tickers || [])]
    .some(value => value.toUpperCase().includes(term)));
}

const priceFormat = new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 9 });
const expiryFormat = new Intl.DateTimeFormat('ru-RU', { dateStyle: 'medium', timeZone: 'Europe/Moscow' });

function MarketList({ rows, news }) {
  return <div className="list" id="active-tickers">{rows.map(item => {
    const expiry = Date.parse(item.expiration);
    const content = <span className="row-body">
      <strong>{item.ticker} <span className="muted">· {item.asset}</span></strong>
      <small>{item.price == null ? 'Цена недоступна' : `Последняя цена ${priceFormat.format(item.price)} п. · ${time(item.quote_at)}`}</small>
      {Number.isFinite(expiry) && <small>Экспирация {expiryFormat.format(expiry)}</small>}
    </span>;
    return news.companies[item.company_id]
      ? <a className="list-row" key={item.uid} href={route('tickers', item.company_id, item.uid)}>{content}<ChevronRight className="row-arrow" size={17} /></a>
      : <div className="list-row" key={item.uid}>{content}</div>;
  })}</div>;
}

export function Tickers({ news, company, contract = '', broker, refresh }) {
  const market = useResource('/api/tickers', refresh, 25000);
  const [term, setTerm] = useState('');
  const active = market.error ? [] : market.data?.tickers || [];
  const matches = term ? tickerMatches(active, news, term) : active;
  const series = active.filter(item => item.company_id === company);
  const known = Object.hasOwn(news.companies, company);
  const events = Map.groupBy(news.publications, row => row.event_id || row.revision);
  const relevant = record => record?.position && (!contract || contract === record.position.contract_id)
    && news.contracts[record.position.contract_id]?.company_id === company;
  const current = broker?.current;
  const last = broker?.last_confirmed;
  const from = route('tickers', company, contract);
  return <div id="tickers-screen" className="stack">
    <Panel title="Поиск по рынку" icon={Search}>
      <form className="filters flush" id="ticker-form" onSubmit={event => {
        event.preventDefault();
        const value = new FormData(event.currentTarget).get('ticker').trim().toUpperCase();
        const found = tickerMatches(active, news, value);
        const exact = found.filter(item => item.ticker.toUpperCase() === value || item.uid.toUpperCase() === value);
        const owners = new Set(found.map(item => item.company_id));
        if (exact.length === 1 && exact[0].company_id) {
          location.hash = route('tickers', exact[0].company_id, exact[0].uid);
          setTerm('');
        } else if (value && owners.size === 1 && found[0].company_id) {
          location.hash = route('tickers', found[0].company_id);
          setTerm('');
        } else {
          location.hash = route('tickers');
          setTerm(value);
        }
      }}>
        <label className="field grow">Тикер фьючерса или базовый актив
          <input id="ticker-search" name="ticker" placeholder="Например, SBER или BRZ6" autoComplete="off" />
        </label>
        <button className="button primary" type="submit" disabled={!market.data || Boolean(market.error)}><Search size={16} />Найти</button>
      </form>
      {market.error && <Notice error>Не удалось проверить торговый статус в Т‑Инвестициях.</Notice>}
    </Panel>
    {known ? <>
      <Panel title={<span id="company-name">{companyName(news, company)}</span>} icon={Layers3}
        hint={news.companies[company].tickers.join(' · ')}>
        <div className="filters">
          <Filter id="company-contract" title="Серия фьючерса" empty="Все серии" options={series.map(item => [item.uid, item.ticker])}
            value={contract} onChange={event => { location.hash = route('tickers', company, event.target.value); }} />
          <p className="muted">Фильтр применяется к решениям, заявкам и позиции.</p>
        </div>
        <MarketList rows={contract ? series.filter(item => item.uid === contract) : series} news={news} />
        <div className="inline-state" id="company-position">
          <strong>Позиция</strong>{current && !relevant(current) ? 'По выбранным сериям позиции нет' : <PositionValue record={current} news={news} />}
          {!current && relevant(last) && <small>Последнее подтверждение · <PositionValue record={last} news={news} /> · {time(last.checked_at)}</small>}
        </div>
      </Panel>
      <Panel title="Новостной контекст" icon={FileText} hint="События и публикации по всей компании">
        <div id="company-events" className="event-list">
          {events.size ? [...events.entries()].map(([id, rows]) => <div key={id} className="event">
            <h3>{label(rows[0].event_kind)} <span className="muted">· {rows.length} ред.</span></h3>
            <ul className="timeline">{rows.map(row => <Step key={row.revision} title={row.title || 'Публикация'}
              at={[time(row.at), bindingLabel(row.binding), row.publication.edited_at ? 'Редакция' : 'Публикация'].join(' · ')}>
              <p className="preserve">{row.publication.text || 'Текст не сохранён.'}</p>
              {row.assessments.map(item => <p key={item.contract_id} className="assessment">
                Проверка аналитиком · {contractName(news, item.contract_id)} · {item.impact === 'verified' ? 'Влияние подтверждено' : 'Влияние не подтверждено'} · {item.reason}
              </p>)}
              <SourceLinks data={row.publication} />
              {row.has_trace && <a href={route('trace', row.revision, from)}>Открыть трассу <ChevronRight size={15} /></a>}
            </Step>)}</ul>
          </div>) : <Empty>Сохранённых публикаций пока нет.</Empty>}
        </div>
      </Panel>
      <Panel title="Решения по компании" icon={Workflow}>
        <DecisionList id="company-decisions" rows={news.decisions.filter(row =>
          row.companies.includes(company) && (!contract || row.contracts.includes(contract)))} news={news} from={from} />
      </Panel>
      <Panel title="Заявки по компании" icon={Layers3}>
        <div className="list">{news.orders.filter(row => !contract || row.contract_id === contract).map(row =>
          <div className="list-row" key={row.id || [row.at, row.contract_id, row.action].join(':')}>
            <span className="row-body"><strong>{contractName(news, row.contract_id)} · {label(row.action)}</strong><small>{time(row.at)}</small></span>
            <Badge value={row.status} />
          </div>)}</div>
        {!news.orders.some(row => !contract || row.contract_id === contract) && <Empty>Нет заявок по выбранным сериям.</Empty>}
      </Panel>
    </> : <Panel title="Активные фьючерсы" icon={Layers3}
      hint={market.data?.checked_at && !market.error ? 'Торговый статус проверен ' + time(market.data.checked_at) : undefined}>
      {matches.length > 0 ? <MarketList rows={matches} news={news} /> : !market.error && <Empty>
        {!market.data ? 'Проверяем торговый статус…' : !market.data.checked_at ? 'Каталог появится после запуска обработчика.'
          : term ? 'Среди активных фьючерсов совпадений нет.' : 'Сейчас нет фьючерсов с доступной подачей заявок.'}
      </Empty>}
    </Panel>}
  </div>;
}
