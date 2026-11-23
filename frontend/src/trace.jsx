import { useState } from 'react';
import { ArrowLeft, ChevronRight, Workflow } from 'lucide-react';
import { bindingLabel, companyName, contractName, label, query, route, time, useResource } from './api';
import { TraceGraph } from './trace-graph';
import { Badge, Empty, Evidence, Facts, Notice, Panel, SourceLinks, Step, formatTokens } from './ui';

const steps = {
  publication: 'Исходная публикация', source: 'Получение публикации',
  category: 'Категория новости', route: 'Привязки к компаниям', event: 'Сопоставление события',
  position: 'Проверка открытой позиции', instrument: 'Выбор фьючерса',
  analyst: 'Предложение аналитика', critic: 'Ответ критика',
  risk: 'Проверка риска',
  execution: 'Исполнитель', processing: 'Обработка',
  agent: 'Анализ новости', coordinator: 'Координатор',
  tool_selection: 'Выбор инструмента', analyze: 'Передать аналитику',
  get_company_news: 'Поиск новостей компании', get_market_context: 'Проверка рынка',
  get_market_reaction: 'Реакция цены и объёма',
  get_event_versions: 'Версии и источники события', compare_market: 'Сравнение с рынком',
  get_upcoming_events: 'Календарь событий',
  agent_tool: 'Вызов инструмента',
};

const handoffLabels = { analyst: 'Аналитику', critic: 'Критику' };
const agentRoles = { analyst: 'Аналитик', critic: 'Критик' };

function TechnicalDetails({ input, output }) {
  const [open, setOpen] = useState(false);
  return <details className="trace-technical" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary>Технические детали (JSON)</summary>
    {open && <div className="step-content">
      {input && <><h3>Сохранённый вход</h3><Evidence value={input} /></>}
      {output && <><h3>Сохранённый ответ</h3><Evidence value={output} /></>}
    </div>}
  </details>;
}

function RoutingEvidence({ step, news }) {
  const { error, links, batches = [], actual_model, requested_model } = step.output || {};
  const groups = batches.filter(batch => batch.company_ids?.length);
  const firstFailed = groups.findIndex(batch => batch.error);
  const failure = error || groups[firstFailed]?.error;
  const finished = step.status === 'completed' || step.id === 'bindings';
  const failed = step.status === 'failed' || Boolean(failure);
  const model = actual_model || requested_model;
  const rows = [];
  if (groups.length) {
    rows.push(['Запросы без ошибок', groups.filter(batch => !batch.error).length + ' из ' + groups.length + ' отправленных']);
  }
  if (firstFailed >= 0) rows.push(['Номер запроса с ошибкой', firstFailed + 1]);
  if (model) rows.push([actual_model ? 'Модель OpenRouter' : 'Запрошенная модель OpenRouter', model]);

  return <>
    {failed ? <Notice error>{failure ? label(failure) + '. Проверка прервана.' : 'Проверка прервана.'}</Notice>
      : finished ? <p>{links?.length ? 'Найденные связи' : 'Связей с компаниями не найдено.'}</p>
        : <p>{step.status === 'skipped' ? 'Проверка прервана.' : 'Проверка ещё не завершена.'}</p>}
    {!failed && links?.length > 0 && <ul className="routing-links">
      {links.map(link => {
        const company = step.input?.companies?.[link.company_id] || news.companies[link.company_id];
        const name = company?.names?.[0] || company?.tickers?.[0] || 'Компания из каталога';
        return <li key={link.company_id}><strong>{name}</strong> · {bindingLabel(link)}</li>;
      })}
    </ul>}
    {rows.length > 0 && <Facts rows={rows} />}
    <TechnicalDetails input={step.input} output={step.output} />
  </>;
}

function EventEvidence({ step }) {
  const { assessment, search, settings = {}, error, reason, actual_model, provider } = step.output || {};
  const rows = [];
  if (search) {
    rows.push(['Событий просмотрено', search.events_examined], ['Прошли предварительный отбор', search.events_ranked],
      ['Кандидатов для сравнения', search.candidates?.length ?? step.input?.candidates?.length ?? 0]);
  }
  const service = provider || ({ groq: 'Groq', openrouter: 'OpenRouter' })[settings.aggregator];
  if (service) rows.push(['Сервис модели', service]);
  if (actual_model || settings.model) rows.push([actual_model ? 'Модель' : 'Запрошенная модель', actual_model || settings.model]);
  if (['OpenAITimeoutError', 'APITimeoutError'].includes(error) && settings.timeout_ms) {
    rows.push(['Тайм-аут запроса', settings.timeout_ms / 1000 + ' с']);
  }
  const failure = step.status === 'model_error' || step.status === 'failed';
  return <>
    {failure ? <Notice error>{label(error || reason || step.status)}</Notice>
      : <p>{assessment?.reason || (step.status === 'unmatched' && search?.candidates?.length === 0
        ? 'В архиве не нашлось кандидатов для сравнения.' : label(step.status))}</p>}
    {rows.length > 0 && <Facts rows={rows} />}
    <TechnicalDetails input={step.input} output={step.output} />
  </>;
}

function AgentEvidence({ step, news }) {
  const { output, arguments: args, error, actual_model, requested_model, latency_ms, handoff_to } = step.output || {};
  const rows = [];
  const company = args?.company_id || output?.company_id;
  if (company) rows.push(['Компания', companyName(news, company)]);
  if (args?.query) rows.push(['Поисковый запрос', args.query]);
  if (output?.news) rows.push(['Публикаций найдено', output.news.length]);
  if (output?.instrument) rows.push(['Контракт', contractName(news, output.instrument.contract_id)],
    ['Последняя цена', output.instrument.market.last_price], ['Котировка на', time(output.instrument.market.observed_at)]);
  if (output?.tool) rows.push(['Следующий шаг', steps[output.tool] || 'Неизвестный инструмент']);
  if (handoff_to) rows.push(['Задача передана', handoffLabels[handoff_to]]);
  if (output?.action) rows.push(['Предложение', label(output.action)]);
  if (output?.missing_data?.length) rows.push(['Недостающие данные', output.missing_data.join(' · ')]);
  if (typeof output?.approved === 'boolean') rows.push(['Заключение', label(output.approved ? 'approved' : 'rejected')]);
  if (actual_model || requested_model) rows.push(['Модель', actual_model || requested_model]);
  if (latency_ms != null) rows.push(['Время вызова', (latency_ms / 1000).toLocaleString('ru-RU') + ' с']);
  return <>
    {error && <Notice error>{label(error)}</Notice>}
    {output?.reason && <p className="preserve">{label(output.reason)}</p>}
    {output?.objections?.length > 0 && <ul className="routing-links">
      {output.objections.map((objection, index) => <li key={index}>{objection}</li>)}
    </ul>}
    {rows.length > 0 && <Facts rows={rows} />}
    <SourceLinks data={output?.news} />
    <TechnicalDetails input={step.input || args} output={step.output} />
  </>;
}

function TraceEvidence({ step, news }) {
  if (step.id === 'outcome') {
    const { proposal, critic_status } = step.output || {};
    return <>
      <p>{label(step.output?.reason || step.status)}</p>
      {proposal && <Facts rows={[
        ['Контракт', contractName(news, proposal.contract_id)], ['Направление', label(proposal.side)],
        ['Цена входа', proposal.entry_price], ['Стоп-лосс', proposal.stop_loss],
        ['Тейк-профит', proposal.take_profit], ['Проверка критиком', label(critic_status)],
      ]} />}
      {Object.keys(step.output || {}).some(key => key !== 'reason') && <TechnicalDetails output={step.output} />}
    </>;
  }
  if (step.id.includes('/agent/')) return <AgentEvidence step={step} news={news} />;
  if (step.kind === 'publication') {
    return <><Evidence value={step.output} publication /><SourceLinks data={step.output} /></>;
  }
  if (step.kind === 'category') {
    const { status, categories = {}, selected = [], candidates = [], error } = step.output;
    return <>
      {status === 'failed' ? <Notice error>{label(error)}</Notice>
        : status === 'processing' ? <p>Модель определяет категории новости.</p>
          : <Facts rows={[
            ['Выбранные категории', selected.map(id => categories[id]).join(', ') || 'Нет подходящей категории'],
            ['Компаний для проверки', candidates.length],
          ]} />}
      <TechnicalDetails output={step.output} />
    </>;
  }
  if (step.kind === 'route') return <RoutingEvidence step={step} news={news} />;
  if (step.kind === 'event') return <EventEvidence step={step} />;
  if (step.kind === 'instrument') {
    const { status, selected, error, requested_model, metadata } = step.output;
    return <>
      {status === 'failed' ? <Notice error>{label(error)}</Notice>
        : status === 'processing' ? <p>Модель выбирает фьючерс для анализа.</p>
          : <p>{selected ? `${selected.ticker} · ${companyName(news, selected.company_id)}` : label('no_suitable_contract')}</p>}
      <Facts rows={[[metadata?.model ? 'Модель' : 'Запрошенная модель', metadata?.model || requested_model]]} />
      <TechnicalDetails output={step.output} />
    </>;
  }
  if (step.kind === 'position') return step.output?.reason
    ? <p>{label(step.output.reason)}</p>
    : step.status === 'completed' ? <p>Счёт свободен.</p> : null;
  return <>
    <h3>Сохранённый вход</h3><Evidence value={step.input} />
    <h3>Сохранённый ответ</h3><Evidence value={step.output} />
    <SourceLinks data={[step.input, step.output]} />
  </>;
}

function traceTitle(step) {
  return (step.id === 'outcome' && step.status !== 'processing' ? 'Итог · ' : '') + (steps[step.kind] || step.kind);
}

const bindingReasons = {
  direct: 'прямое упоминание', industry: 'отраслевая связь', commodity: 'связь через сырьё',
  regulation: 'регуляторное влияние', uncertain: 'связь не подтверждена',
};

function DecisionCard({ data, news }) {
  const publication = data.steps.find(step => step.id === 'publication');
  const event = data.steps.find(step => step.id === 'event');
  const routing = data.steps.find(step => step.id === 'bindings' || step.id === '0/route');
  const market = data.steps.findLast(step => step.output?.output?.instrument?.market?.last_price != null);
  const instrument = market?.output.output.instrument;
  const outcome = data.steps.find(step => step.id === 'outcome');
  const change = event?.output?.assessment?.reason;
  const companies = routing?.output?.links?.map(link => {
    const name = routing.input?.companies?.[link.company_id]?.names?.[0] || companyName(news, link.company_id);
    return name + ' — ' + (bindingReasons[link.basis] || bindingLabel(link));
  });
  const rows = [
    ['Что изменилось', change ? event : publication, change || publication?.output?.text?.slice(0, 220) ||
      (publication?.output?.change === 'delete' ? 'Публикация удалена' : 'Текст отсутствует')],
    ['Связь с компаниями', routing, companies?.join(' · ') ||
      (routing?.status === 'completed' ? 'Связи не найдены' : 'Связи не подтверждены')],
    ['Рынок к моменту решения', market, instrument
      ? [contractName(news, instrument.contract_id), instrument.market.last_price + ' пт.', time(instrument.market.observed_at)].join(' · ')
      : 'Снимок рынка в трассе отсутствует'],
    ['Итог', outcome, outcome ? [label(outcome.status), outcome.output?.reason && label(outcome.output.reason)].filter(Boolean).join(' · ')
      : 'Итоговый шаг ещё не записан'],
  ];
  function openStep(id) {
    const details = document.querySelector('#trace-steps [data-id="' + CSS.escape(id) + '"] details');
    details.open = true;
    details.querySelector('summary').focus();
    details.scrollIntoView({ block: 'center' });
  }
  return <Panel title="Карточка решения">
    <dl className="decision-card">{rows.map(([heading, step, value]) => <div key={heading}>
      <dt>{heading}</dt><dd>{step ? <button type="button" onClick={() => openStep(step.id)}
        aria-label={heading + ': ' + value + '. Открыть шаг трассы'}>{value}<ChevronRight size={15} /></button> : value}</dd>
    </div>)}</dl>
  </Panel>;
}

export function Trace({ revision, from, news, refresh }) {
  const { data, error } = useResource(revision ? query('/api/trace', { revision }) : null, refresh, 2000);
  const eventError = data?.reason === 'event_model_error' && data.steps.find(step => step.id === 'event')?.output?.error;
  return <div className="stack">
    <div className="detail-nav"><a href={from?.startsWith('#tickers/') || from?.startsWith('#trades/') ? from :
      from === 'testing' ? '#testing' : from === 'overview' ? '#overview' : '#decisions'}><ArrowLeft size={17} /> Назад</a>
      {data?.cycle_id && <a href={route('trades', data.cycle_id)}>Торговый цикл <ChevronRight size={17} /></a>}
    </div>
    {error && <Notice error>{error === 'not_found' ? 'Трасса не найдена.' : label(error)}</Notice>}
    <Panel title={data?.title || 'Ход обработки публикации'} icon={Workflow} actions={data && <Badge value={data.status} />}
      hint={data && [...data.companies.map(id => companyName(news, id)), time(data.at)].join(' · ')}>
      {data?.testing && <div className="agent-trace-summary"><Badge value="testing_publication" tone="purple" /></div>}
      {data?.critic_status && <div className="agent-trace-summary">
        {data.critic_status && <span>Критик · {label(data.critic_status)}</span>}
      </div>}
      {data && <div className="agent-trace-summary"><span className="trace-token-summary">
        <strong>Токены за трассу</strong> · {formatTokens(data.usage)}
      </span></div>}
      {data?.reason && <Notice error={data.status === 'failed'}>{label(eventError || data.reason)}</Notice>}
      {!data && !error && <Empty>Загрузка трассы…</Empty>}
    </Panel>
    {data && <DecisionCard data={data} news={news} />}
    {data && <TraceGraph steps={data.steps} names={steps} title={traceTitle}
      renderEvidence={step => <TraceEvidence step={step} news={news} />} />}
    {data && <Panel title="Хронология" icon={Workflow}>
      <ul id="trace-steps" className="timeline">{data?.steps.map(step => <Step key={step.id} id={step.id}
        title={step.id.includes('/agent/') && agentRoles[step.kind] || traceTitle(step)}
        status={step.status} tokens={step.usage}
        at={step.at ? time(step.at) : step.saved_at ? 'Сохранено ' + time(step.saved_at) : 'Время не сохранено'}>
        <TraceEvidence step={step} news={news} />
      </Step>)}</ul>
    </Panel>}
  </div>;
}
