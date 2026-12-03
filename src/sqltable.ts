/**
 * Renderer for %%sql results (application/vnd.wxd.sqltable+json, from the wxd kernel helper): a table you can
 * sort (click a header), filter (a box for all columns, and one per column – numbers take >, >=, <, <=, =, !=)
 * and page through. Charts come separately as Vega-Lite, which JupyterLab renders itself.
 */
import { IRenderMime } from '@jupyterlab/rendermime-interfaces';
import { Widget } from '@lumino/widgets';

export const SQL_MIME = 'application/vnd.wxd.sqltable+json';
const PAGE = 50;

type Cell = string | number | boolean | null;

interface Column {
  name: string;
  type: 'number' | 'string' | 'temporal' | 'boolean';
}

interface Payload {
  columns: Column[];
  rows: Cell[][];
  truncated?: boolean;
  limit?: number;
  seconds?: number | null;
  sql?: string | null;
}

const NUM_FILTER = /^\s*(>=|<=|!=|>|<|=)\s*(-?\d+(?:\.\d+)?)\s*$/;

/** A per-column filter: "> 100" style comparisons for numbers, case-insensitive "contains" otherwise. */
function matcher(text: string, numeric: boolean): (v: Cell) => boolean {
  const t = text.trim();
  if (!t) {
    return () => true;
  }
  const m = numeric ? NUM_FILTER.exec(t) : null;
  if (m) {
    const n = Number(m[2]);
    const op = m[1];
    return v => {
      if (v === null || typeof v !== 'number') {
        return false;
      }
      switch (op) {
        case '>': return v > n;
        case '>=': return v >= n;
        case '<': return v < n;
        case '<=': return v <= n;
        case '!=': return v !== n;
        default: return v === n;
      }
    };
  }
  const low = t.toLowerCase();
  return v => v !== null && String(v).toLowerCase().includes(low);
}

function compare(a: Cell, b: Cell, numeric: boolean): number {
  if (a === b) {
    return 0;
  }
  if (a === null) {
    return 1; // nulls last
  }
  if (b === null) {
    return -1;
  }
  return numeric ? (a as number) - (b as number) : String(a).localeCompare(String(b), undefined, { numeric: true });
}

function fmt(v: Cell): string {
  if (v === null) {
    return 'null';
  }
  if (typeof v === 'number' && !Number.isInteger(v)) {
    return String(Math.round(v * 1e6) / 1e6);
  }
  return String(v);
}

export class SqlTable extends Widget implements IRenderMime.IRenderer {
  private data: Payload = { columns: [], rows: [] };
  private sortCol = -1;
  private sortDir: 1 | -1 = 1;
  private global = '';
  private colFilters: string[] = [];
  private page = 0;
  private tbody = document.createElement('tbody');
  private count = document.createElement('span');
  private pager = document.createElement('span');
  private heads: HTMLTableCellElement[] = [];

  constructor(_options: IRenderMime.IRendererOptions) {
    super();
    this.addClass('wxd-sql');
  }

  async renderModel(model: IRenderMime.IMimeModel): Promise<void> {
    this.data = model.data[SQL_MIME] as unknown as Payload;
    this.colFilters = this.data.columns.map(() => '');
    this.build();
  }

  private build() {
    const d = this.data;
    const bar = document.createElement('div');
    bar.className = 'wxd-sql-bar';
    const search = document.createElement('input');
    search.type = 'search';
    search.placeholder = 'Filter all columns…';
    search.oninput = () => {
      this.global = search.value;
      this.page = 0;
      this.update_();
    };
    const info = document.createElement('span');
    info.className = 'wxd-sql-info';
    const bits: string[] = [];
    if (d.seconds !== null && d.seconds !== undefined) {
      bits.push(`${d.seconds}s`);
    }
    if (d.truncated) {
      bits.push(`first ${d.limit} rows (use --limit to change)`);
    }
    info.textContent = bits.join(' · ');
    this.pager.className = 'wxd-sql-pager';
    bar.append(search, this.count, this.pager, info);

    const table = document.createElement('table');
    table.className = 'wxd-sql-table';
    const thead = document.createElement('thead');
    const names = document.createElement('tr');
    const filters = document.createElement('tr');
    filters.className = 'wxd-sql-filters';
    this.heads = d.columns.map((c, i) => {
      const th = document.createElement('th');
      th.title = `${c.type} – click to sort`;
      th.dataset.type = c.type;
      th.onclick = () => {
        if (this.sortCol === i) {
          this.sortDir = this.sortDir === 1 ? -1 : 1;
        } else {
          this.sortCol = i;
          this.sortDir = 1;
        }
        this.page = 0;
        this.update_();
      };
      names.append(th);
      const fth = document.createElement('th');
      const f = document.createElement('input');
      f.placeholder = c.type === 'number' ? '> 0, = 5 …' : 'contains…';
      f.oninput = () => {
        this.colFilters[i] = f.value;
        this.page = 0;
        this.update_();
      };
      fth.append(f);
      filters.append(fth);
      return th;
    });
    thead.append(names, filters);
    table.append(thead, this.tbody);
    const scroll = document.createElement('div');
    scroll.className = 'wxd-sql-scroll';
    scroll.append(table);
    this.node.replaceChildren(bar, scroll);
    this.update_();
  }

  /** Re-draw headers' sort marks, the visible rows, the count and the pager (inputs keep their focus). */
  private update_() {
    const d = this.data;
    const numeric = d.columns.map(c => c.type === 'number');
    const per = this.colFilters.map((t, i) => matcher(t, numeric[i]));
    const g = this.global.trim().toLowerCase();
    let rows = d.rows.filter(r => per.every((m, i) => m(r[i])) &&
      (!g || r.some(v => v !== null && String(v).toLowerCase().includes(g))));
    if (this.sortCol >= 0) {
      const i = this.sortCol;
      rows = [...rows].sort((a, b) => this.sortDir * compare(a[i], b[i], numeric[i]));
    }
    this.heads.forEach((th, i) => {
      th.textContent = d.columns[i].name + (i === this.sortCol ? (this.sortDir === 1 ? ' ▲' : ' ▼') : '');
    });
    const pages = Math.max(1, Math.ceil(rows.length / PAGE));
    this.page = Math.min(this.page, pages - 1);
    const shown = rows.slice(this.page * PAGE, (this.page + 1) * PAGE);
    this.tbody.replaceChildren(...shown.map(r => {
      const tr = document.createElement('tr');
      r.forEach((v, i) => {
        const td = document.createElement('td');
        td.textContent = fmt(v);
        if (v === null) {
          td.className = 'wxd-sql-null';
        } else if (numeric[i]) {
          td.className = 'wxd-sql-num';
        }
        tr.append(td);
      });
      return tr;
    }));
    this.count.textContent = rows.length === d.rows.length ? `${d.rows.length} rows`
      : `${rows.length} of ${d.rows.length} rows`;
    this.pager.replaceChildren();
    if (pages > 1) {
      const prev = document.createElement('button');
      prev.textContent = '‹';
      prev.disabled = this.page === 0;
      prev.onclick = () => {
        this.page--;
        this.update_();
      };
      const next = document.createElement('button');
      next.textContent = '›';
      next.disabled = this.page >= pages - 1;
      next.onclick = () => {
        this.page++;
        this.update_();
      };
      const where = document.createElement('span');
      where.textContent = ` page ${this.page + 1} of ${pages} `;
      this.pager.append(prev, where, next);
    }
  }
}

export const sqlTableFactory: IRenderMime.IRendererFactory = {
  safe: true,
  mimeTypes: [SQL_MIME],
  defaultRank: 0, // preferred over the text/html fallback that comes with it
  createRenderer: options => new SqlTable(options)
};
