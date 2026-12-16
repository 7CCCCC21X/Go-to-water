// prematch-mm 看板：每 2 秒拉一次 /api/status 并重画。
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

  /** 展开着的“赔率来源”（按市场 id），重画后保持展开。 */
  const openBooks = new Set();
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
        h('span', { text: `开赛 ${clock(m.start, true)}` })),
      priceTable(m),
      positionBlock(m, d),
      ordersBlock(m),
      booksBlock(m));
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

  function render(d) {
    app.replaceChildren(
      kpis(d),
      h('section', null, h('h2', { text: '市场' }),
        (d.markets || []).length
          ? h('div', { class: 'markets' }, d.markets.map((m) => card(m, d)))
          : h('p', { class: 'empty', text: '配置里没有启用的市场' })),
      sourcesSection(d),
      fillsSection(d),
      alertsSection(d));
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

  async function poll() {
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
      if (again) setTimeout(poll, POLL_MS);
    }
  }

  poll();
})();
