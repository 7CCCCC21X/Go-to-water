// prematch-mm 看板：每 2 秒拉一次 /api/status 并重画；可以改时间安排、暂停 / 恢复（POST /api/control）。
// 所有数据都通过 textContent / 文本节点放进页面，从不使用 innerHTML（告警里可能有外部接口返回的文字）。
'use strict';

(() => {
  const POLL_MS = 2000;
  // 一次请求最多等这么久：网络断了但连接没关（半开）时，fetch 会一直挂着，指示灯一直是绿的
  const FETCH_TIMEOUT_MS = 5000;
  const STALE_MS = 10000;

  const app = document.getElementById('app');
  const banner = document.getElementById('banner');
  const conn = document.getElementById('conn');
  const modeEl = document.getElementById('mode');
  const buildEl = document.getElementById('build');
  const themeBtn = document.getElementById('theme');
  const toastEl = document.getElementById('toast');
  const footEl = document.getElementById('foot');

  /** 展开着的“赔率来源” / “时间安排”（按市场 id），重画后保持展开。 */
  const openBooks = new Set();
  const openSched = new Set();
  /** 正在改时间安排的市场：这张卡片刷新时不重画（输入框和光标不会被打断），其他卡片照常刷新。 */
  let editing = null;
  /** 市场卡片（按 id），编辑时原地替换其他卡片用。 */
  const cardEls = new Map();
  /** 筛选：all / quoting / cancelled / halted / position */
  let filter = 'all';
  let pollTimer = null;
  let inflight = false;
  let soon = false;
  let last = null;
  let lastGenerated = null;
  let lastChangeAt = Date.now();

  // ---------------------------------------------------------------- 主题

  const THEMES = ['auto', 'light', 'dark'];
  const THEME_LABEL = { auto: '◐ 自动', light: '☀ 浅色', dark: '☾ 深色' };
  function readTheme() {
    try {
      const t = localStorage.getItem('pmm-theme');
      return THEMES.includes(t) ? t : 'auto';
    } catch (_) {
      return 'auto';
    }
  }
  function applyTheme(t) {
    if (t === 'auto') delete document.documentElement.dataset.theme;
    else document.documentElement.dataset.theme = t;
    themeBtn.textContent = THEME_LABEL[t];
  }
  let theme = readTheme();
  applyTheme(theme);
  themeBtn.addEventListener('click', () => {
    theme = THEMES[(THEMES.indexOf(theme) + 1) % THEMES.length];
    try { localStorage.setItem('pmm-theme', theme); } catch (_) { /* 隐私模式 */ }
    applyTheme(theme);
  });

  // ---------------------------------------------------------------- DOM

  /** 建元素：字符串子节点一律作为文本。 */
  function h(tag, props, ...kids) {
    const e = document.createElement(tag);
    if (props) {
      for (const [k, v] of Object.entries(props)) {
        if (v === null || v === undefined || v === false) continue;
        if (k === 'class') e.className = v;
        else if (k === 'text') e.textContent = v;
        else if (k === 'open') e.open = Boolean(v);
        else e.setAttribute(k, String(v));
      }
    }
    for (const k of kids.flat()) {
      if (k === null || k === undefined || k === false) continue;
      e.append(k instanceof Node ? k : String(k));
    }
    return e;
  }
  const icon = (ch) => h('span', { class: 'ico', 'aria-hidden': 'true', text: ch });

  // ---------------------------------------------------------------- 格式

  const fmt = (min, max) => new Intl.NumberFormat('zh-CN', { minimumFractionDigits: min, maximumFractionDigits: max });
  const F0 = fmt(0, 0);
  const F1 = fmt(1, 1);
  const F2 = fmt(2, 2);
  const F3 = fmt(3, 3);
  const FQ = fmt(0, 2);
  const DASH = '—';
  const isNum = (v) => typeof v === 'number' && Number.isFinite(v);

  const px = (v) => (isNum(v) ? F3.format(v) : DASH);
  const money = (v) => (isNum(v) ? F2.format(v) : DASH);
  const qty = (v) => (isNum(v) ? FQ.format(v) : DASH);
  /** 带正负号；按显示精度判断是不是 0，避免出现 “+0.00”。 */
  function signed(v, f = F2) {
    if (!isNum(v)) return DASH;
    const s = f.format(Math.abs(v));
    if (Number(s.replace(/,/g, '')) === 0) return s;
    return (v > 0 ? '+' : '−') + s;
  }
  const dirClass = (v) => (!isNum(v) || Math.abs(v) < 0.005 ? '' : v > 0 ? 'up' : 'down');
  const level = (l) => (l ? `${px(l.price)} × ${qty(l.size)}` : DASH);

  function dur(secs) {
    const s = Math.abs(Math.round(secs));
    const d = Math.floor(s / 86400);
    const hh = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    const ss = s % 60;
    if (d) return `${d}天${hh}小时`;
    if (hh) return `${hh}小时${m}分`;
    if (m) return `${m}分${ss}秒`;
    return `${ss}秒`;
  }
  const ago = (secs) => (!isNum(secs) ? DASH : secs < 1 ? '刚刚' : `${dur(secs)}前`);
  function clock(iso, withDate) {
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return DASH;
    const p = (n) => String(n).padStart(2, '0');
    const t = `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
    return withDate ? `${p(d.getMonth() + 1)}-${p(d.getDate())} ${t}` : t;
  }
  const untilStart = (m) => (m.secs_to_start >= 0 ? `距开赛 ${dur(m.secs_to_start)}` : `已开赛 ${dur(-m.secs_to_start)}`);
  /** 时:分（可带月-日），本机时区。 */
  function hm(date, withDate) {
    if (!(date instanceof Date) || Number.isNaN(date.getTime())) return DASH;
    const p = (n) => String(n).padStart(2, '0');
    const t = `${p(date.getHours())}:${p(date.getMinutes())}`;
    return withDate ? `${p(date.getMonth() + 1)}-${p(date.getDate())} ${t}` : t;
  }
  /** 分钟数 → “36 小时” / “1 小时 30 分” / “20 分钟”。 */
  function minsText(x) {
    if (!isNum(x)) return DASH;
    const t = Math.round(x);
    const hh = Math.floor(t / 60);
    const mm = t % 60;
    if (hh && mm) return `${hh} 小时 ${mm} 分`;
    if (hh) return `${hh} 小时`;
    return `${mm} 分钟`;
  }
  /** 开赛前 mins 分钟是几点。 */
  const before = (m, mins) => new Date(Date.parse(m.start) - mins * 60000);

  // ---------------------------------------------------------------- 操作

  let toastTimer = null;
  function showToast(text, bad) {
    toastEl.className = `toast${bad ? ' bad' : ''}`;
    toastEl.replaceChildren(icon(bad ? '▲' : '●'), ` ${text}`);
    toastEl.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { toastEl.hidden = true; }, bad ? 8000 : 4000);
  }

  /** 发一个操作给程序。成功返回 true。 */
  async function act(payload, btn) {
    if (btn) btn.disabled = true;
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), 8000);
    try {
      const r = await fetch('api/control', {
        method: 'POST',
        cache: 'no-store',
        credentials: 'same-origin',
        // 这个请求头说明请求来自看板页面；别的网站伪造不了
        headers: { 'Content-Type': 'application/json', 'X-Prematch-Control': '1' },
        body: JSON.stringify(payload),
        signal: ctl.signal,
      });
      let msg = '';
      let ok = r.ok;
      try {
        const j = await r.json();
        msg = j && typeof j.message === 'string' ? j.message : '';
        if (j && j.ok === false) ok = false;
      } catch (_) { /* 不是 JSON */ }
      if (r.status === 401) msg = '登录已失效，请刷新页面重新输入密码';
      showToast(msg || (ok ? '完成' : `没有成功（HTTP ${r.status}）`), !ok);
      return ok;
    } catch (e) {
      showToast(e && e.name === 'AbortError' ? '程序 8 秒没有回应，请看日志' : '请求没有发出去（网络中断？）', true);
      return false;
    } finally {
      clearTimeout(timer);
      if (btn) btn.disabled = false;
      pollSoon();
    }
  }

  function button(text, onClick, cls) {
    const b = h('button', { type: 'button', class: `btn${cls ? ` ${cls}` : ''}`, text });
    b.addEventListener('click', () => onClick(b));
    return b;
  }

  function pauseMarket(m, btn) {
    const reason = window.prompt(`暂停 ${m.outcome_a} vs ${m.outcome_b}：撤掉这场所有挂单，重启也保持，直到点“恢复”。\n原因（可不填）：`, '');
    if (reason === null) return;
    act({ action: 'halt', market: m.id, reason }, btn);
  }

  function resumeMarket(m, btn) {
    if (!window.confirm(`恢复 ${m.outcome_a} vs ${m.outcome_b}？\n满足条件（赔率新鲜、在挂单时段、额度够）就会重新挂单。`)) return;
    act({ action: 'unhalt', market: m.id }, btn);
  }

  function pauseAll(btn) {
    const reason = window.prompt('暂停全部比赛：撤掉所有挂单，重启也保持，要逐场点“恢复”。\n原因（可不填）：', '');
    if (reason === null) return;
    act({ action: 'halt', market: 'all', reason }, btn);
  }

  const STATE = {
    quoting: { cls: 'st-good', icon: '●', label: '报价中' },
    cancelled: { cls: 'st-warn', icon: '▲', label: '已撤单' },
    halted: { cls: 'st-bad', icon: '✖', label: '熔断' },
    excluded: { cls: 'st-idle', icon: '⊘', label: '不做（等级）' },
    waiting: { cls: 'st-idle', icon: '○', label: '等待数据' },
  };
  const MODE = {
    paper: { cls: '', icon: '○', label: '模拟盘' },
    dry_run: { cls: 'dry', icon: '▲', label: '实盘 · 只签名不发送' },
    live: { cls: 'live', icon: '●', label: '实盘（真实资金）' },
  };

  /** 量表：比例越高颜色越重；旁边总有数字，不只靠颜色。 */
  function meter(value, max, label) {
    const ratio = max > 0 && isNum(value) ? Math.max(0, Math.min(1, value / max)) : 0;
    const sev = ratio >= 0.85 ? 'sev-bad' : ratio >= 0.6 ? 'sev-warn' : 'sev-ok';
    const fill = h('span');
    fill.style.setProperty('--w', `${(ratio * 100).toFixed(1)}%`);
    return h('div', {
      class: `meter ${sev}`,
      role: 'meter',
      'aria-label': label,
      'aria-valuemin': 0,
      'aria-valuemax': isNum(max) ? max : 0,
      'aria-valuenow': isNum(value) ? Number(value.toFixed(2)) : 0,
    }, fill);
  }
  const pct = (value, max) => (max > 0 && isNum(value) ? `${F0.format((value / max) * 100)}%` : DASH);

  /** 表格。`stack`：窄屏上每行变成“标签：值”的列表（列名来自表头）。 */
  function table(head, rows, numCols, stack) {
    const isNumCol = (i) => numCols.includes(i);
    return h('div', { class: 'tablewrap' },
      h('table', { class: stack ? 'stack' : null },
        h('thead', null, h('tr', null, head.map((t, i) => h('th', { scope: 'col', class: isNumCol(i) ? 'num' : null, text: t })))),
        h('tbody', null, rows.map((r) => h('tr', null, r.map((c, i) => {
          const td = c instanceof Node && c.tagName === 'TD' ? c : h('td', { class: isNumCol(i) ? 'num' : null }, c);
          if (head[i]) td.setAttribute('data-label', head[i]);
          return td;
        }))))));
  }

  // ---------------------------------------------------------------- 总览

  function kpis(d) {
    const ms = d.markets || [];
    const marks = ms.map((m) => m.mark_pnl).filter(isNum);
    const pnl = marks.length ? marks.reduce((a, b) => a + b, 0) : null;
    const fills = ms.reduce((a, m) => a + (m.position.fills || 0), 0);
    const volume = ms.reduce((a, m) => a + (m.position.volume || 0), 0);
    const fees = ms.reduce((a, m) => a + (m.position.fees || 0), 0);
    const count = (s) => ms.filter((m) => m.state === s).length;

    const tile = (label, value, sub, extra) => h('div', { class: 'tile' },
      h('div', { class: 'label', text: label }), value, sub ? h('div', { class: 'sub' }, sub) : null, extra || null);

    return h('section', { 'aria-label': '总览' }, h('div', { class: 'kpis' },
      tile('已承诺最坏亏损',
        h('div', { class: 'value' }, money(d.committed), h('span', { class: 'unit', text: `/ ${money(d.max_total_loss)}` })),
        `全局上限的 ${pct(d.committed, d.max_total_loss)} · 含所有未终结挂单`,
        meter(d.committed, d.max_total_loss, '已承诺最坏亏损占全局上限')),
      tile('估值盈亏',
        h('div', { class: `value ${dirClass(pnl)}`, text: signed(pnl) }),
        '按当前公允价估值'),
      tile('成交',
        h('div', { class: 'value' }, F0.format(fills), h('span', { class: 'unit', text: '笔' })),
        `成交额 ${money(volume)} · 手续费 ${money(fees)}`),
      tile('USDT 余额',
        h('div', { class: 'value', text: money(d.usdt_balance) }),
        d.mode === 'paper' ? '模拟盘不查余额' : '链上余额，定期刷新'),
      tile('市场',
        h('div', { class: 'value' }, F0.format(ms.length), h('span', { class: 'unit', text: '场' })),
        h('span', { class: 'states' },
          ['quoting', 'cancelled', 'halted', 'excluded']
            .filter((s) => s !== 'excluded' || count(s) > 0)
            .map((s) => h('span', { class: `state ${STATE[s].cls}` },
              icon(STATE[s].icon), ` ${STATE[s].label} ${count(s)}`)))),
    ));
  }

  // ---------------------------------------------------------------- 市场卡片

  function priceTable(m) {
    const v = m.venue || {};
    const p = m.poly;
    const fair = isNum(m.fused_fair) ? m.fused_fair : m.fair;
    // 价格下面一行小字写数量；行名下面一行小字写数据新鲜度
    const lvl = (l) => h('td', { class: 'num' }, l ? px(l.price) : DASH, l ? h('div', { class: 'note', text: `× ${qty(l.size)}` }) : null);
    const name = (text, note) => h('td', { class: 'rowhead' }, text, note ? h('div', { class: 'note', text: note }) : null);
    const join = (...xs) => xs.filter(Boolean).join(' · ');
    // 参考市场：中间一栏是参考价（冲击价，不受最前面的小单影响），小字是确认价（时间中位数）
    const refRow = (label, r, usable) => [
      name(label, r ? join(ago(r.age_secs), usable ? null : '不可用') : (usable ? '没有数据' : '不可用')),
      r ? px(r.bid) : DASH,
      h('td', { class: 'num' }, r ? px(isNum(r.price) ? r.price : r.mid) : DASH,
        r && isNum(r.confirmed) ? h('div', { class: 'note', text: `确认 ${px(r.confirmed)}` }) : null),
      r ? px(r.ask) : DASH,
    ];
    const rows = [
      [name('我方报价', m.state === 'quoting' ? '' : '当前不挂单'), lvl(m.our_bid), DASH, lvl(m.our_ask)],
      [name('Predict 盘口', join(isNum(v.age_secs) ? ago(v.age_secs) : '没有数据', v.tradable === false ? '不可交易' : null)), lvl(v.bid), DASH, lvl(v.ask)],
      refRow('Polymarket', p, m.poly_usable),
      ...(m.kalshi_configured || m.kalshi ? [refRow('Kalshi', m.kalshi, m.kalshi_usable)] : []),
      [name('公允价', isNum(m.odds_age_secs) ? `赔率 ${ago(m.odds_age_secs)}` : '没有赔率'), DASH, px(fair), DASH],
    ];
    const caption = join(
      m.anchored === true ? '公允价来自锐庄锚' : m.anchored === false ? '没有锐庄锚，按多家公司中位数' : null,
      isNum(m.fair) && isNum(m.fused_fair) && Math.abs(m.fair - m.fused_fair) >= 0.0005
        ? `外部共识 ${px(m.fair)}，参考市场保护性调整后 ${px(m.fused_fair)}` : null,
      v.tradable === false && v.reason ? `Predict 交易状态：${v.reason}` : null,
      (p || m.kalshi) ? '参考市场中间一栏是参考价：吃掉每侧前一段挂单的均价（不是最近成交价，挂一两股的小单推不动它）' : null);
    return h('div', null,
      table(['', '买价', '中间 / 公允', '卖价'], rows, [1, 2, 3]),
      caption ? h('div', { class: 'caption', text: caption }) : null);
  }

  function positionBlock(m, d) {
    const pos = m.position;
    const kv = (k, v, cls) => h('div', { class: 'kv' }, h('span', { class: 'k', text: k }), h('span', { class: `v ${cls || ''}`, text: v }));
    return h('div', null,
      h('div', { class: 'block-title', text: '持仓与风险' }),
      h('div', { class: 'kvs' },
        kv('净仓（A 股）', signed(pos.net, FQ)),
        kv('持有 A / B', `${qty(pos.a)} / ${qty(pos.b)}`),
        kv(`${m.outcome_a} 胜`, signed(pos.pnl_if_a), dirClass(pos.pnl_if_a)),
        kv(`${m.outcome_b} 胜`, signed(pos.pnl_if_b), dirClass(pos.pnl_if_b)),
        kv('估值盈亏', signed(m.mark_pnl), dirClass(m.mark_pnl)),
        kv('成交', `${F0.format(pos.fills || 0)} 笔 · ${money(pos.volume)}`)),
      h('div', { class: 'risk-line' },
        h('span', { class: 'muted', text: '最坏亏损（含挂单）' }),
        h('span', { class: 'v', text: `${money(m.committed)} / ${money(d.max_event_loss)}（${pct(m.committed, d.max_event_loss)}）` })),
      meter(m.committed, d.max_event_loss, `${m.id} 最坏亏损占单场上限`));
  }

  function ordersBlock(m) {
    if (!m.orders.length) return h('div', { class: 'small muted', text: '没有挂单' });
    return h('div', null,
      h('div', { class: 'block-title', text: `挂单 ${m.orders.length} 张` }),
      table(['方向', '价格', '数量', '已成交', '状态', '剩余寿命'], m.orders.map((o) => [
        h('td', null, o.side, h('span', { class: 'note', text: `（${o.exec}）` })),
        px(o.price), qty(o.size), qty(o.filled), o.status,
        o.expires_in_secs > 0 ? dur(o.expires_in_secs) : '已过期',
      ]), [1, 2, 3, 5], true));
  }

  function booksBlock(m) {
    if (!m.books.length) return null;
    const role = (b) => (b.priced ? (b.anchor ? '锚 · 定价' : '定价') : b.used ? '校验' : '剔除');
    const det = h('details', { open: openBooks.has(m.id) },
      h('summary', {
        text: `赔率来源 ${m.books.length} 家${isNum(m.dispersion) ? ` · 离散度 ${F1.format(m.dispersion * 100)}¢` : ''}`,
      }),
      table(['公司', '去水概率', '抽水', '报价时间', '用途', '备注'], m.books.map((b) => [
        b.bookmaker, px(b.p), isNum(b.margin) ? `${F1.format(b.margin * 100)}%` : DASH,
        ago(b.age_secs), role(b), h('td', { class: 'msg' }, h('span', { class: 'note', text: b.note || '' })),
      ]), [1, 2, 3], true));
    det.addEventListener('toggle', () => {
      if (det.open) openBooks.add(m.id);
      else openBooks.delete(m.id);
    });
    return det;
  }

  /** 时间安排：每个阶段开赛前多久、几点；正在哪个阶段。 */
  function scheduleBlock(m, d) {
    const s = m.schedule;
    if (!s) return null;
    const nowMs = Date.now();
    const mark = (label, now, wrap) => h('td', { class: `rowhead${now ? ' now' : ''}${wrap ? ' wrap' : ''}` }, label, now ? h('span', { class: 'note', text: ' ← 现在' }) : null);
    const span = (a, b) => (a && b && a.getDate() === b.getDate() && a.getMonth() === b.getMonth()
      ? `${hm(a, true)} – ${hm(b)}` : `${hm(a, true)} – ${hm(b, true)}`);
    // 两列：阶段 | 开赛前多久（下面一行小字是具体钟点）。窄卡片和手机上也不用横向滚动。
    const when = (rel, clockText) => h('td', null, h('div', null, rel), h('div', { class: 'note nowrap', text: clockText }));
    const row = (label, mins, phase) => [mark(label, m.phase === phase), when(`开赛前 ${minsText(mins)}`, hm(before(m, mins), true))];
    const inside = (a, b) => a instanceof Date && b instanceof Date && a.getTime() <= nowMs && nowMs < b.getTime();
    const rows = [
      row('开始挂单', s.open_before_mins, '正常'),
      row('谨慎', s.caution_before_mins, '谨慎'),
      row('只减仓', s.reduce_only_before_mins, '只减仓'),
      row('截止撤单', s.cutoff_before_mins, '已截止'),
      ...s.blackouts.map((b) => {
        const a = before(m, b.from_mins);
        const z = before(m, b.to_mins);
        return [mark(`停挂：${b.reason}`, inside(a, z), true), when(`开赛前 ${minsText(b.from_mins)} → ${minsText(b.to_mins)}`, span(a, z))];
      }),
      ...s.fixed_blackouts.map((b) => {
        const a = new Date(b.start);
        const z = new Date(b.end);
        return [mark(`停挂：${b.reason}`, inside(a, z), true), when('固定时间（配置里写的）', span(a, z))];
      }),
    ];
    const det = h('details', { open: openSched.has(m.id) || editing === m.id },
      h('summary', null, `时间安排（${s.name}）`, s.overridden ? h('span', { class: 'tag', text: '看板改过' }) : null),
      table(['阶段', '开赛前 · 时间'], rows, []),
      h('div', { class: 'caption', text: '谨慎：价差放宽、数量减半 · 只减仓：只挂能减少持仓的单 · 截止：全部撤单，不带单进比赛 · 停挂：这段时间不挂单' }),
      s.overridden ? h('div', { class: 'caption', text: '这场用的是看板上改的时间安排，覆盖配置，重启也保持。' }) : null,
      d.controls && editing !== m.id
        ? h('div', { class: 'btnrow' },
          button('修改时间安排', () => startEdit(m)),
          s.overridden ? button('恢复配置', (b) => {
            if (window.confirm('恢复配置里的时间安排？')) act({ action: 'reset_schedule', market: m.id }, b);
          }) : null)
        : null,
      editing === m.id ? editor(m) : null);
    det.addEventListener('toggle', () => {
      if (det.open) openSched.add(m.id);
      else openSched.delete(m.id);
    });
    return det;
  }

  /** 数字输入框（分钟）。 */
  function minutesInput(value, label) {
    const i = h('input', { type: 'number', min: '0', step: '1', inputmode: 'numeric', 'aria-label': label });
    i.value = isNum(value) ? String(Math.round(value)) : '';
    return i;
  }

  /** 改时间安排的表单。保存时才读输入框，刷新不会打断输入（这张卡片编辑期间不重画）。 */
  function editor(m) {
    const s = m.schedule;
    const fields = [
      ['open', '开始挂单', s.open_before_mins],
      ['caution', '进入谨慎', s.caution_before_mins],
      ['reduce', '只减仓', s.reduce_only_before_mins],
      ['cutoff', '截止撤单', s.cutoff_before_mins],
    ];
    const inputs = {};
    /** 输入框下面实时显示“= 36 小时 · 12-16 02:53”，填的是什么一眼能看出来。 */
    const preview = (input, note) => {
      const update = () => {
        const v = input.value.trim() === '' ? NaN : Number(input.value);
        note.textContent = Number.isFinite(v) && v >= 0 ? `= ${minsText(v)} · ${hm(before(m, v), true)}` : '填开赛前多少分钟';
      };
      input.addEventListener('input', update);
      update();
    };
    const grid = h('div', { class: 'fields' }, fields.map(([k, label, v]) => {
      inputs[k] = minutesInput(v, `${label}：开赛前多少分钟`);
      const note = h('span', { class: 'note' });
      preview(inputs[k], note);
      return h('label', { class: 'field' }, h('span', { text: `${label}（分钟）` }), inputs[k], note);
    }));
    const boList = h('div', { class: 'bo-list' });
    const addBo = (b) => {
      const from = minutesInput(b ? b.from_mins : 80, '停挂开始：开赛前多少分钟');
      const to = minutesInput(b ? b.to_mins : 55, '停挂结束：开赛前多少分钟');
      const reason = h('input', { type: 'text', maxlength: '40', 'aria-label': '停挂原因' });
      reason.value = b ? b.reason : '';
      const row = h('div', { class: 'bo-row' },
        h('label', { class: 'field' }, h('span', { text: '从开赛前（分钟）' }), from),
        h('label', { class: 'field' }, h('span', { text: '到开赛前（分钟）' }), to),
        h('label', { class: 'field' }, h('span', { text: '原因' }), reason));
      row.append(button('删掉', () => row.remove(), 'small'));
      row.dataset.bo = '1';
      row.inputs = { from, to, reason };
      boList.append(row);
    };
    s.blackouts.forEach(addBo);
    const err = h('div', { class: 'err', role: 'alert' });
    const read = () => {
      const n = (i) => (i.value.trim() === '' ? NaN : Number(i.value));
      const sched = {
        open_before_mins: n(inputs.open),
        caution_before_mins: n(inputs.caution),
        reduce_only_before_mins: n(inputs.reduce),
        cutoff_before_mins: n(inputs.cutoff),
        blackouts: [...boList.children].filter((r) => r.inputs).map((r) => ({
          from_mins: n(r.inputs.from),
          to_mins: n(r.inputs.to),
          reason: r.inputs.reason.value,
        })),
      };
      const vals = [sched.open_before_mins, sched.caution_before_mins, sched.reduce_only_before_mins, sched.cutoff_before_mins];
      if (vals.some((v) => !Number.isFinite(v) || v < 0)) return [null, '每一项都要填开赛前多少分钟（不能是负数）'];
      if (!(vals[0] > vals[1] && vals[1] > vals[2] && vals[2] > vals[3])) {
        return [null, '顺序不对：开始挂单 > 进入谨慎 > 只减仓 > 截止（都是开赛前多少分钟，越早数字越大）'];
      }
      if (vals[3] < 1) return [null, '截止至少要在开赛前 1 分钟'];
      for (const b of sched.blackouts) {
        if (!Number.isFinite(b.from_mins) || !Number.isFinite(b.to_mins) || !(b.from_mins > b.to_mins && b.to_mins >= 0)) {
          return [null, '停挂窗口：“从”要比“到”大（开赛前 80 到 55 分钟就写 80 和 55）'];
        }
      }
      return [sched, ''];
    };
    const save = button('保存', async (b) => {
      const [sched, msg] = read();
      err.textContent = msg;
      if (!sched) return;
      const ok = await act({ action: 'set_schedule', market: m.id, schedule: sched }, b);
      if (ok) stopEdit();
    }, 'primary');
    const box = h('div', { class: 'editor' },
      h('div', { class: 'small muted', text: '都填“开赛前多少分钟”，越早数字越大。保存后马上生效，重启也保持；截止提前到现在之前会马上撤单。' }),
      grid,
      h('div', { class: 'block-title', text: '停挂窗口（这段时间不挂单，例如足球首发名单公布）' }),
      boList,
      h('div', { class: 'btnrow' }, button('加一个停挂窗口', () => addBo(null), 'small')),
      err,
      h('div', { class: 'btnrow' }, save, button('取消', () => stopEdit())));
    // 改了输入就清掉上次保存的报错，免得改对了还挂着旧提示。
    box.addEventListener('input', () => { err.textContent = ''; });
    return box;
  }

  function startEdit(m) {
    editing = m.id;
    openSched.add(m.id);
    const old = cardEls.get(m.id);
    if (old && last) {
      const c = card(m, last);
      old.replaceWith(c);
      cardEls.set(m.id, c);
      const first = c.querySelector('.editor input');
      if (first) first.focus();
    }
  }

  function stopEdit() {
    editing = null;
    if (last) render(last);
  }

  /** 卡片上的操作按钮。 */
  function actionsRow(m, d) {
    if (!d.controls) return null;
    return h('div', { class: 'btnrow' },
      m.state === 'halted'
        ? button('恢复这场', (b) => resumeMarket(m, b))
        : button('暂停这场', (b) => pauseMarket(m, b), 'danger'));
  }

  function card(m, d) {
    const st = STATE[m.state] || STATE.waiting;
    return h('article', { class: 'card', 'aria-label': `${m.outcome_a} vs ${m.outcome_b}` },
      h('div', { class: 'card-head' },
        h('div', null,
          h('h3', { class: 'card-title', text: `${m.outcome_a} vs ${m.outcome_b}` }),
          h('div', { class: 'card-sub', text: [m.id, m.sport, m.league, isNum(m.tier) ? `${m.tier} 级` : null].filter(Boolean).join(' · ') })),
        h('span', { class: `pill ${st.cls}` }, icon(st.icon), st.label)),
      m.reason ? h('div', { class: 'reason', text: `原因：${m.reason}` }) : null,
      h('div', { class: 'chips' },
        h('span', { class: 'phase', text: `阶段：${m.phase}` }),
        h('span', { text: untilStart(m) }),
        h('span', { text: `开赛 ${clock(m.start, true)}` }),
        m.schedule ? h('span', { text: `开赛前 ${minsText(m.schedule.cutoff_before_mins)}截止撤单（${hm(before(m, m.schedule.cutoff_before_mins))}）` }) : null),
      priceTable(m),
      positionBlock(m, d),
      ordersBlock(m),
      scheduleBlock(m, d),
      booksBlock(m),
      actionsRow(m, d));
  }

  // ---------------------------------------------------------------- 成交与告警

  function fillsSection(d) {
    const fills = (d.fills || []).slice(0, 30);
    return h('section', null, h('h2', { text: '最近成交' }),
      fills.length
        ? h('div', { class: 'panel' }, table(['时间', '市场', '方向', '价格', '数量', '相对公允', '手续费'], fills.map((f) => [
          clock(f.ts, true), f.market,
          h('td', null, f.side, h('span', { class: 'note', text: `（${f.exec}）` })),
          px(f.price), qty(f.shares), `${signed(f.edge_cents, F1)}¢`, money(f.fee),
        ]), [3, 4, 5, 6], true))
        : h('p', { class: 'empty', text: '还没有成交' }));
  }

  function sourcesSection(d) {
    const rows = d.sources || [];
    const ago = (s) => (isNum(s) ? `${dur(s)}前` : DASH);
    const secs = (s) => (isNum(s) ? dur(s) : DASH);
    return h('section', null, h('h2', { text: '数据源：谁先动' }),
      rows.length
        ? h('div', { class: 'panel' },
          table(['数据源', '先动 / 联动', '跟随时晚', '先动时领先', '最近 1 小时变价', '最近一次变价'], rows.map((s) => [
            s.source,
            s.joint ? `${s.led} / ${s.joint}` : DASH,
            secs(s.median_lag_secs),
            secs(s.lead_by_secs),
            String(s.changes_last_hour),
            ago(s.last_change_secs),
          ]), [1, 2, 3, 4, 5], true),
          h('p', { class: 'note', text: `最近 6 小时联动 ${d.source_joint_moves || 0} 次（几个源在 ${d.source_window_mins} 分钟内同向移动 ≥ ${d.source_move_cents}¢ 算一次），最快的在最上面。赔率接口、Kalshi、Predict 盘口是定时拉取的，会晚一个拉取间隔以内。` }))
        : h('p', { class: 'empty', text: '还没有数据' }));
  }

  function alertsSection(d) {
    const alerts = d.alerts || [];
    const lvl = (a) => (a.level === 'error'
      ? h('span', { class: 'state st-bad' }, icon('✖'), ' 错误')
      : h('span', { class: 'state st-warn' }, icon('▲'), ' 告警'));
    return h('section', null, h('h2', { text: '最近告警' }),
      alerts.length
        ? h('div', { class: 'panel' }, table(['时间', '级别', '市场', '内容'], alerts.map((a) => [
          clock(a.ts, true), h('td', null, lvl(a)), a.market || DASH,
          h('td', { class: 'msg' }, a.message, a.count > 1 ? h('span', { class: 'note nowrap', text: ` ×${a.count}` }) : null),
        ]), [], true))
        : h('p', { class: 'empty', text: '没有告警' }));
  }

  // ---------------------------------------------------------------- 刷新

  function setHeader(d) {
    const md = MODE[d.mode] || MODE.paper;
    modeEl.className = `badge ${md.cls}`;
    modeEl.replaceChildren(icon(md.icon), md.label);
    const up = (Date.parse(d.generated_at) - Date.parse(d.started_at)) / 1000;
    buildEl.textContent = [`v${d.version}`, d.commit, isNum(up) ? `已运行 ${dur(up)}` : null].filter(Boolean).join(' · ');
  }

  function setConn(kind, text) {
    conn.className = `conn ${kind}`;
    conn.replaceChildren(icon(kind === 'down' ? '▲' : kind === 'wait' ? '○' : '●'), ` ${text}`);
  }

  function showBanner(text, bad) {
    if (!text) {
      banner.hidden = true;
      return;
    }
    banner.className = `banner${bad ? ' bad' : ''}`;
    banner.textContent = text;
    banner.hidden = false;
  }

  // 页面分成固定的几块，每次只换各块里面的内容：改时间安排时“市场”那块可以不整块重画
  const box = {
    kpis: h('div'),
    toolbar: h('div', { class: 'toolbar' }),
    markets: h('div', { class: 'markets' }),
    sources: h('div'),
    fills: h('div'),
    alerts: h('div'),
  };
  let built = false;

  const FILTERS = [
    ['all', '全部', () => true],
    ['quoting', '报价中', (m) => m.state === 'quoting'],
    ['cancelled', '已撤单', (m) => m.state === 'cancelled'],
    ['halted', '熔断 / 暂停', (m) => m.state === 'halted'],
    ['position', '有持仓', (m) => Math.abs(m.position.a) > 1e-9 || Math.abs(m.position.b) > 1e-9],
  ];

  function toolbar(d) {
    const ms = d.markets || [];
    const chips = h('div', { class: 'filters', role: 'group', 'aria-label': '筛选市场' },
      FILTERS.map(([k, label, f]) => {
        const b = h('button', {
          type: 'button',
          class: 'chip-btn',
          'aria-pressed': filter === k ? 'true' : 'false',
          text: `${label} ${ms.filter(f).length}`,
        });
        b.addEventListener('click', () => {
          filter = k;
          if (last) render(last);
        });
        return b;
      }));
    return [chips, d.controls ? button('全部暂停', (b) => pauseAll(b), 'danger') : null];
  }

  function renderMarkets(d) {
    const ms = d.markets || [];
    if (editing && ms.some((m) => m.id === editing)) {
      // 正在改的那张卡片不动，其他卡片原地换成最新的
      for (const m of ms) {
        if (m.id === editing) continue;
        const old = cardEls.get(m.id);
        if (old && old.isConnected) {
          const c = card(m, d);
          old.replaceWith(c);
          cardEls.set(m.id, c);
        }
      }
      return;
    }
    editing = null;
    const f = (FILTERS.find(([k]) => k === filter) || FILTERS[0])[2];
    // 按开赛时间排，最近的在前
    const shown = ms.filter(f).sort((a, b) => Date.parse(a.start) - Date.parse(b.start));
    cardEls.clear();
    const cards = shown.map((m) => {
      const c = card(m, d);
      cardEls.set(m.id, c);
      return c;
    });
    box.markets.replaceChildren(...(cards.length
      ? cards
      : [h('p', { class: 'empty', text: ms.length ? '没有符合筛选的市场' : '配置里没有启用的市场' })]));
  }

  function render(d) {
    if (!built) {
      app.replaceChildren(
        box.kpis,
        h('section', null, h('h2', { text: '市场' }), box.toolbar, box.markets),
        box.sources, box.fills, box.alerts);
      built = true;
    }
    box.kpis.replaceChildren(kpis(d));
    box.toolbar.replaceChildren(...toolbar(d).filter(Boolean));
    renderMarkets(d);
    box.sources.replaceChildren(sourcesSection(d));
    box.fills.replaceChildren(fillsSection(d));
    box.alerts.replaceChildren(alertsSection(d));
    footEl.textContent = d.controls
      ? '每 2 秒刷新 · 可以改时间安排、暂停 / 恢复（不能下单、不能改风控）· 时间按本机时区显示 · 价格都是 A 结果的概率价'
      : '只读看板 · 每 2 秒刷新 · 时间按本机时区显示 · 价格都是 A 结果的概率价';
  }

  function onData(d) {
    if (d.generated_at !== lastGenerated) {
      lastGenerated = d.generated_at;
      lastChangeAt = Date.now();
    }
    last = d;
    app.classList.remove('stale');
    setHeader(d);
    render(d);
    const frozen = Date.now() - lastChangeAt > STALE_MS;
    if (frozen) {
      setConn('down', `数据 ${dur((Date.now() - lastChangeAt) / 1000)}没有更新`);
      showBanner('程序还在响应，但状态已经超过 10 秒没有更新：主循环可能卡住了，请看日志。', true);
    } else {
      setConn('', `实时 · ${clock(d.generated_at)}`);
      showBanner(d.shutting_down ? '程序正在退出：只撤单，不再挂新单。' : '', false);
    }
  }

  function onError(text) {
    app.classList.add('stale');
    setConn('down', '连接中断');
    showBanner(last ? `${text}。下面是 ${clock(last.generated_at)} 的数据。` : `${text}。`, true);
  }

  /** 操作之后马上刷新一次。 */
  function pollSoon() {
    if (inflight) {
      soon = true;
      return;
    }
    clearTimeout(pollTimer);
    poll();
  }

  async function poll() {
    inflight = true;
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), FETCH_TIMEOUT_MS);
    let again = true;
    try {
      const r = await fetch('api/status', {
        cache: 'no-store',
        credentials: 'same-origin',
        signal: ctl.signal,
      });
      if (r.status === 401) {
        // 密码改了（或登录失效）：不再轮询。一直带着错的密码请求，只会被服务端当成猜密码限速
        again = false;
        onError('登录已失效，请刷新页面重新输入密码');
        return;
      }
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const d = await r.json();
      if (!d || !d.generated_at) {
        setConn('wait', '程序启动中');
        showBanner('程序正在启动，等第一份状态…', false);
        return;
      }
      onData(d);
    } catch (e) {
      onError(e && e.name === 'AbortError'
        ? `程序 ${FETCH_TIMEOUT_MS / 1000} 秒没有响应（网络中断？）`
        : '连接不上程序（可能正在重新部署或已停止）');
    } finally {
      clearTimeout(timer);
      inflight = false;
      if (again) {
        pollTimer = setTimeout(poll, soon ? 0 : POLL_MS);
        soon = false;
      }
    }
  }

  poll();
})();
