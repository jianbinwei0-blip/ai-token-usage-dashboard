// Exercise the real inline dashboard program without dependencies or live data.
const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const template = fs.readFileSync(path.join(__dirname, '../../dashboard/index.html'), 'utf8');
const program = template.slice(template.lastIndexOf('<script>') + '<script>'.length, template.lastIndexOf('</script>'));
const quotaProgram = template.match(/<script id="weeklyQuotaClient">([\s\S]*?)<\/script>/)[1];

class Element {
  constructor() { this.value = ''; this.textContent = ''; this.innerHTML = ''; this.children = []; this.style = {}; this.listeners = {}; this.classList = {add() {}, toggle() {}}; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
  appendChild(child) { this.children.push(child); return child; }
  append(...children) { this.children.push(...children); }
  setAttribute(name, value) { this[name] = value; }
  querySelector() { return null; }
  querySelectorAll() { return []; }
  focus() {}
}
const storage = (initial = {}) => {
  const values = new Map(Object.entries(initial));
  return {getItem: key => values.get(key) ?? null, setItem: (key, value) => values.set(key, String(value)), removeItem: key => values.delete(key)};
};
function dashboard({dataset = {}, now = '2026-11-03T12:00:00', fetch = async () => {throw new Error('offline');}, saved = {}, loadQuota = false} = {}) {
  const elements = new Map();
  for (const match of template.matchAll(/\bid="([^"]+)"/g)) elements.set(match[1], new Element());
  elements.get('usageDataset').textContent = JSON.stringify(dataset);
  elements.get('usageChartSort').value = 'tokens-desc';
  const timers = new Map(); let serial = 0; let reloads = 0;
  class Clock extends Date { constructor(...args) { super(...(args.length ? args : [now])); } static now() { return new Date(now).getTime(); } }
  const document = {getElementById: id => elements.get(id) ?? null, querySelectorAll: () => [], createElement: () => new Element(), visibilityState: 'visible', addEventListener() {}};
  const window = {setTimeout: (fn, delay) => {const id = ++serial; timers.set(id, {fn, delay}); return id;}, clearTimeout: id => timers.delete(id), location: {reload: () => reloads++}, addEventListener() {}};
  const context = vm.createContext({document, window, localStorage: storage(saved), sessionStorage: storage({'aiTokenDashboardAutoRecalcPending': '1'}), fetch, AbortController, Date: Clock, console, Intl});
  if (loadQuota) vm.runInContext(quotaProgram, context);
  vm.runInContext(program, context);
  return {elements, timers, context, evaluate: expr => vm.runInContext(expr, context), setNow: value => { now = value; }, get reloads() { return reloads; }, async tick() {await new Promise(resolve => setImmediate(resolve));}};
}
const row = (date, total = 110, model = 'gpt-6-astra') => ({date, sessions: 1, input_tokens: total - 10, output_tokens: 10, cached_tokens: 0, total_tokens: total, total_cost_usd: 0.0015, cost_complete: true, breakdown_rows: [{agent_cli: 'codex', model, sessions: 1, total_tokens: total, total_cost_usd: 0.0015, cost_complete: true}]});

test('a failed scheduled refresh preserves the snapshot and schedules recovery', async () => {
  const app = dashboard({dataset: {providers: {codex: {rows: [row('2026-11-03')]}}}});
  const before = app.elements.get('dailyUsageTableBody').innerHTML;
  const [id, timer] = [...app.timers.entries()][0]; app.timers.delete(id); timer.fn(); await app.tick();
  assert.equal(app.reloads, 0);
  assert.equal(app.elements.get('dailyUsageTableBody').innerHTML, before);
  assert.match(app.elements.get('autoRecalcStatus').textContent, /stale|retry/i);
  assert.ok(app.timers.size > 0, 'a transient failure must not end automatic refresh');
  assert.equal(app.elements.get('retryRecalc').hidden, false);
});

test('calendar presets include an empty current period instead of prior-month activity', () => {
  const app = dashboard({dataset: {providers: {codex: {rows: [row('2026-10-31')]}}}});
  app.evaluate('applyPresetRange("mtd")');
  assert.equal(app.elements.get('usageRangeFrom').value, '2026-11-01');
  assert.equal(app.elements.get('usageRangeTo').value, '2026-11-03');
  assert.equal(app.elements.get('dailyUsageTableBody').innerHTML, '');
  app.evaluate('applyPresetRange("all")');
  assert.equal(app.elements.get('usageRangeFrom').value, '2026-10-31');
  assert.equal(app.elements.get('usageRangeTo').value, '2026-10-31');
});

test('the explorer selects the highest-cost day and keeps unsupported usage visible', () => {
  const high = row('2026-11-02', 220, '<img src=x onerror=alert(1)>'); high.total_cost_usd = 0.003;
  high.breakdown_rows[0].total_cost_usd = 0.003;
  const app = dashboard({dataset: {providers: {codex: {rows: [high, row('2026-11-03')]}}}});
  assert.equal(app.elements.get('explorerDay').value, '2026-11-02');
  assert.match(app.elements.get('explorerSummary').textContent, /220/);
  assert.match(app.elements.get('explorerProjects').innerHTML, /Unassigned \/ legacy/);
  assert.ok(!app.elements.get('explorerModels').innerHTML.includes('<img'));
  assert.match(app.elements.get('explorerModels').innerHTML, /&lt;img/);
});

test('supported PI sessions and cost-source rows actually render inside their disclosures', () => {
  const day = row('2026-11-03');
  day.investigation_rows = [{...day.breakdown_rows[0], project_id: 'a'.repeat(24), project_label: 'Project aaaaaaaa',
    session_id: 'b'.repeat(24), session_label: 'Session bbbbbbbb', cost_source: 'native'}];
  const app = dashboard({dataset: {providers: {pi: {rows: [day]}}}});
  assert.match(app.elements.get('explorerProjects').innerHTML, /Session bbbbbbbb/);
  assert.match(app.elements.get('explorerProjects').innerHTML, /<td class="num">110<\/td>/);
  assert.match(app.elements.get('valuationDetails').innerHTML, /<td>Native-reported<\/td><td class="num">110<\/td>/);
});

test('matched periods use local calendar boundaries and label new versus unavailable usage', () => {
  const app = dashboard({dataset: {providers: {codex: {rows: [row('2026-10-01'), row('2026-11-03')]}}}});
  const previous = JSON.parse(app.evaluate('JSON.stringify(comparisonRange(parseIsoDate("2026-11-01"), parseIsoDate("2026-11-03"), "mtd").map(toIsoDate))'));
  assert.deepEqual(previous, ['2026-10-01', '2026-10-03']);
  assert.match(app.evaluate('formatDelta(110, 0, false)'), /New usage/);
  app.evaluate('applyPresetRange("mtd")');
  assert.match(app.elements.get('periodComparison').innerHTML, /2026-10-01/);
  assert.match(app.elements.get('periodComparison').innerHTML, /<td>Tokens<\/td>/);
  assert.match(app.elements.get('periodComparison').innerHTML, /codex \/ gpt-6-astra/);
  app.evaluate('applyPresetRange("all")');
  assert.match(app.elements.get('periodComparison').innerHTML, /unavailable|unknown/i);
});

test('bounded retries recover and a successful retry reloads exactly once', async () => {
  let available = false;
  const app = dashboard({fetch: async () => {
    if (!available) throw new Error('offline');
    return {ok: true, json: async () => ({ok: true, updated_at: '2026-11-03T12:00:00Z'})};
  }});
  const runTimer = async () => {const [id, timer] = [...app.timers.entries()][0]; app.timers.delete(id); timer.fn(); await app.tick();};
  await runTimer();
  for (const delay of [15000, 30000, 60000, 120000, 240000, 300000]) {
    assert.equal([...app.timers.values()][0].delay, delay);
    if (delay < 300000) await runTimer();
  }
  available = true;
  await runTimer();
  assert.equal(app.reloads, 1);
  assert.equal(app.elements.get('retryRecalc').hidden, true);
  assert.equal(app.timers.size, 0);
});

test('a hung fetch is aborted after the request deadline and still retries', async () => {
  const app = dashboard({fetch: (url, {signal}) => new Promise((resolve, reject) => signal.addEventListener('abort', () => reject(new Error('timeout'))))});
  const [id, boundary] = [...app.timers.entries()][0]; app.timers.delete(id); boundary.fn();
  const [timeoutId, timeout] = [...app.timers.entries()].find(([, timer]) => timer.delay === 20000);
  app.timers.delete(timeoutId); timeout.fn(); await app.tick();
  assert.equal(app.reloads, 0);
  assert.match(app.elements.get('autoRecalcStatus').textContent, /stale/);
  assert.equal([...app.timers.values()][0].delay, 15000);
});

test('calendar and rolling presets cross years while month comparisons cap short months', () => {
  const january = dashboard({now: '2027-01-03T12:00:00', dataset: {providers: {codex: {rows: [row('2026-12-31')]}}}});
  january.evaluate('applyPresetRange("ytd")');
  assert.equal(january.elements.get('usageRangeFrom').value, '2027-01-01');
  assert.equal(january.elements.get('usageRangeTo').value, '2027-01-03');
  january.evaluate('applyPresetRange("last7")');
  assert.equal(january.elements.get('usageRangeFrom').value, '2026-12-28');
  const march = dashboard({now: '2028-03-31T12:00:00'});
  assert.deepEqual(JSON.parse(march.evaluate('JSON.stringify(comparisonRange(parseIsoDate("2028-03-01"), parseIsoDate("2028-03-31"), "mtd").map(toIsoDate))')), ['2028-02-01', '2028-02-29']);
});

const quotaNow = '2026-11-30T12:00:00Z';
const readyQuota = {
  state: 'ok', remaining_percent: 60, reset: '3d 22h 49m', resets_at: Date.parse('2026-12-04T10:49:00Z') / 1000,
  outlook: '1d 20h 40m', outlook_minutes: 2680, outlook_state: 'ready', daily_budget_percent: 15.19,
};
const provisionalQuota = {...readyQuota, outlook_state: 'provisional'};
const quotaReply = payload => ({ok: true, json: async () => payload});
const quotaDashboard = fetch => dashboard({now: quotaNow, fetch, loadQuota: true, dataset: {providers: {
  codex: {rows: [row('2026-11-30')]}, pi: {rows: [row('2026-11-29')]},
}}});
async function runQuotaTimer(app, delay = 60_000) {
  const entry = [...app.timers].find(([, timer]) => timer.delay === delay);
  assert.ok(entry, `expected a timer at ${delay}ms`);
  const [id, timer] = entry;
  app.timers.delete(id);
  timer.fn();
  await app.tick();
}

test('weekly quota polls independently and renders the exact signed outlook and reset', async () => {
  const requests = [];
  let payload = readyQuota;
  const app = quotaDashboard(async (url, {method, cache}) => {
    requests.push({url, method, cache});
    return quotaReply(payload);
  });
  await app.tick();
  const el = id => app.elements.get(`weeklyQuota${id}`);
  assert.equal(el('').hidden, false);
  assert.equal(el('Remaining').textContent, '60%');
  assert.equal(el('Reset').textContent, '3d 22h 49m');
  assert.equal(el('Outlook').textContent, '1d 20h 40m');
  assert.equal(el('Outlook')['data-tone'], 'spare');
  assert.equal(el('Hint').hidden, false);
  assert.equal(el('Budget').textContent, 'Daily budget: 15.2% of weekly allowance per day.');
  app.evaluate('applyPresetRange("mtd"); applyProviderAndRefresh("pi");');
  assert.equal(app.elements.get('usageProvider').value, 'pi');
  assert.equal(el('Outlook').textContent, '1d 20h 40m');
  const request = {url: '/weekly-quota', method: 'GET', cache: 'no-store'};
  assert.deepEqual(requests, [request]);

  app.setNow('2026-11-30T12:01:00Z');
  payload = {...readyQuota, reset: '3d 22h 48m', outlook: '-1d 20h 40m', outlook_minutes: -2680, daily_budget_percent: null};
  await runQuotaTimer(app);
  assert.deepEqual(requests, [request, request]);
  assert.equal(el('Reset').textContent, '3d 22h 48m');
  assert.equal(el('Outlook').textContent, '-1d 20h 40m');
  assert.equal(el('Outlook')['data-tone'], 'short');
  assert.equal(el('Budget').hidden, true);
  assert.equal(app.reloads, 0);
});

test('the first weekly quota response shows a neutral early estimate until a later poll is ready', async () => {
  let payload = {...provisionalQuota, outlook: '-1d 20h 40m', outlook_minutes: -2680};
  const app = quotaDashboard(async () => quotaReply(payload));
  const el = id => app.elements.get(`weeklyQuota${id}`);
  await app.tick();
  assert.equal(el('').hidden, false);
  assert.equal(el('Outlook').textContent, 'Early estimate: -1d 20h 40m');
  assert.equal(el('Outlook')['data-tone'], 'neutral');
  assert.equal(el('Notes').hidden, false);
  assert.equal(el('Hint').hidden, false);
  assert.match(el('Hint').textContent, /based on available quota usage.*update with more readings/i);
  assert.match(el('Hint').textContent, /positive means quota to spare.*negative means running out before reset/);

  payload = {...payload, outlook_state: 'ready'};
  await runQuotaTimer(app);
  assert.equal(el('Outlook').textContent, '-1d 20h 40m');
  assert.equal(el('Outlook')['data-tone'], 'short');
  assert.doesNotMatch(el('Hint').textContent, /update with more readings/);
});

test('weekly quota uses the daily budget without a pace and suppresses stale or exhausted estimates', async () => {
  // Retain forecast fields to prove that the quota status takes precedence.
  const responses = [
    provisionalQuota,
    {...provisionalQuota, outlook_state: 'no_pace'},
    {...provisionalQuota, outlook_state: 'learning', daily_budget_percent: null,
      reset: '12h', resets_at: (Date.parse(quotaNow) + 43_200_000) / 1000},
    {...provisionalQuota, state: 'stale'},
    {...provisionalQuota, remaining_percent: 0, daily_budget_percent: null},
    {...provisionalQuota, state: 'not_applicable'},
  ];
  const app = quotaDashboard(async () => quotaReply(responses.shift()));
  await app.tick();
  const el = id => app.elements.get(`weeklyQuota${id}`);
  assert.equal(el('Outlook').textContent, 'Early estimate: 1d 20h 40m');

  await runQuotaTimer(app);
  assert.equal(el('Outlook').textContent, 'Daily budget: 15.2% / day');
  assert.equal(el('Outlook')['data-tone'], 'neutral');
  assert.match(el('Hint').textContent, /full weekly quota.*until reset/);
  assert.equal(el('Budget').hidden, true);

  await runQuotaTimer(app);
  assert.equal(el('Outlook').textContent, 'No pace estimate');
  assert.match(el('Hint').textContent, /no measured quota drop/i);
  assert.equal(el('Budget').hidden, true);

  await runQuotaTimer(app);
  assert.equal(el('Outlook').textContent, 'Stale quota data');
  assert.equal(el('Remaining').textContent, '60% (last known)');
  assert.equal(el('Reset').textContent, 'Unavailable');
  assert.equal(el('Notes').hidden, true);

  await runQuotaTimer(app);
  assert.equal(el('Outlook').textContent, 'Quota exhausted');
  assert.equal(el('Remaining').textContent, '0%');
  assert.equal(el('Reset').textContent, '3d 22h 49m');
  assert.equal(el('Notes').hidden, true);

  await runQuotaTimer(app);
  assert.equal(el('').hidden, true);
  assert.equal(el('Outlook').textContent, 'Unavailable');
});

for (const [quota, initialOutlook] of [[readyQuota, '1d 20h 40m'], [provisionalQuota, 'Early estimate: 1d 20h 40m']]) {
  test(`a ${quota.outlook_state} outlook expires at its reset without waiting for the next poll`, async () => {
    const reset = '2026-11-30T12:00:30Z';
    const payload = {...quota, reset: 'now', resets_at: Date.parse(reset) / 1000};
    const app = quotaDashboard(async () => quotaReply(payload));
    const outlook = app.elements.get('weeklyQuotaOutlook');
    await app.tick();
    assert.equal(outlook.textContent, initialOutlook);
    app.setNow(reset);
    await runQuotaTimer(app, 30_000);
    assert.equal(outlook.textContent, 'Waiting for a new quota window');
    assert.equal(outlook['data-tone'], 'neutral');
    assert.equal(app.elements.get('weeklyQuotaReset').textContent, 'Reached');
    assert.equal(app.elements.get('weeklyQuotaNotes').hidden, true);
    await runQuotaTimer(app);
    assert.equal(outlook.textContent, 'Waiting for a new quota window');
  });
}

test('failed and timed-out quota polls remove the old outlook and retry', async () => {
  let failure;
  const app = quotaDashboard(async (url, {signal}) => {
    if (failure === 'offline') throw new Error('offline');
    if (failure === 'hung') return new Promise((resolve, reject) => signal.addEventListener('abort', () => reject(new Error('timeout'))));
    return quotaReply(readyQuota);
  });
  const outlook = app.elements.get('weeklyQuotaOutlook');
  await app.tick();
  assert.equal(outlook.textContent, '1d 20h 40m');
  for (const mode of ['offline', 'hung']) {
    failure = mode;
    await runQuotaTimer(app);
    if (mode === 'hung') await runQuotaTimer(app, 20_000);
    assert.equal(outlook.textContent, 'Unavailable');
    assert.equal(app.elements.get('weeklyQuotaNotes').hidden, true);
    failure = undefined;
    await runQuotaTimer(app);
    assert.equal(outlook.textContent, '1d 20h 40m');
  }
});
