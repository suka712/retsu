// The line grammar as functions that return SVG. Styles are in diagrams.css.
type P = { cls?: string; id?: string };
const at = ({ cls = '', id }: P, base = '') =>
  `class="${`${base} ${cls}`.trim()}"${id ? ` data-id="${id}"` : ''}`;

export const g = (cls: string, ...parts: string[]) => `<g class="${cls}">${parts.join('')}</g>`;

export const text = (x: number, y: number, s: string, cls = '', anchor = 'start') =>
  `<text x="${x}" y="${y}" text-anchor="${anchor}" class="${cls}">${s}</text>`;

export const line = (d: string, cls = 'idle', o: P = {}) =>
  `<path d="${d}" ${at(o, cls)} fill="none"/>`;

/** Raft node: one border for a follower, two for the leader. */
export const node = (x: number, y: number, w: number, h: number, o: P & { leader?: boolean } = {}) =>
  `<g ${at(o, `node${o.leader ? ' leader' : ''}`)}><rect x="${x}" y="${y}" width="${w}" height="${h}"/>` +
  `<rect class="inner" x="${x + 4}" y="${y + 4}" width="${w - 8}" height="${h - 8}"/></g>`;

/** A process outside the cluster: one corner cut off. */
export const proc = (x: number, y: number, w: number, h: number, name: string, o: P = {}) =>
  `<g ${at(o, 'proc')}><path d="M${x} ${y}h${w - 10}l10 10v${h - 10}h${-w}z"/>` +
  text(x + w / 2, y + h / 2 + 4.5, name, '', 'middle') + '</g>';

/** A job state. */
export const state = (x: number, y: number, w: number, h: number, name: string, cls = '') =>
  `<g class="state ${cls}"><rect x="${x}" y="${y}" width="${w}" height="${h}" rx="${h / 2}"/>` +
  text(x + w / 2, y + h / 2 + 4.5, name, 'strong', 'middle') + '</g>';

/** A clock or timer. */
export const timer = (x: number, y: number, r = 13) =>
  `<g class="timer"><circle cx="${x}" cy="${y}" r="${r}"/><path d="M${x - r} ${y}h${2 * r}M${x} ${y - r}v${2 * r}"/></g>`;

/** A fencing token or a request number. */
export const token = (x: number, y: number, n: string | number, cls = '') =>
  `<g class="token ${cls}"><path d="M${x - 17} ${y}l8 -13h18l8 13l-8 13h-18z"/>${text(x, y + 4.5, String(n), 'strong', 'middle')}</g>`;

/** A snapshot. */
export const slabs = (x: number, y: number, w = 44) =>
  `<g class="slabs">${[0, 8, 16].map((d) => `<rect x="${x}" y="${y + d}" width="${w}" height="5"/>`).join('')}</g>`;

/** A log: `n` cells of which the first `full` are written. */
export const tape = (x: number, y: number, n: number, full: number, size = 16, id?: string) =>
  `<g ${at({ id }, 'tape')}>${Array.from({ length: n }, (_, i) =>
    `<rect class="${i < full ? 'full' : ''}" x="${x + i * size}" y="${y}" width="${size}" height="${size}"/>`).join('')}</g>`;

/** The break mark for a fault or a refusal. */
export const cut = (x: number, y: number) => `<path class="cut" d="M${x - 6} ${y + 8}l6 -16M${x} ${y + 8}l6 -16"/>`;

/** The moving operation, hidden until a script moves it. */
export const packet = (id: string) => `<rect class="packet" data-id="${id}" x="-5" y="-5" width="10" height="10"/>`;
