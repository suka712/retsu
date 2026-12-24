// A small simulation of a three-node cluster. Only the time from the kill to
// the next accepted job is a measurement; the pace in between is illustrative.
import { failover } from '../data/facts';
import { Clock, push, send, settle, still } from './clock';
import { record } from './rail';

const root = document.querySelector<HTMLElement>('#failover')!;
const svg = root.querySelector('svg')!;
const $ = (id: string) => svg.querySelector<SVGElement>(`[data-id="${id}"]`)!;
const path = (id: string) => $(id) as SVGPathElement;
const el = <T extends HTMLElement>(id: string) => root.querySelector<T>(`#${id}`)!;
const seqText = svg.querySelector('text.steel')!;
const watch = el('watch');
const phase = el('phase');
const kill = el<HTMLButtonElement>('kill');
const restart = el<HTMLButtonElement>('restart');
const clock = new Clock(svg);

const up = [true, true, true];
let leader = 0; // -1 while there is none
let seq = 1;
let timeout: keyof typeof failover = '1000';
let epoch = 0; // changes when a node stops or starts, which abandons what was under way
let timing = false;
let survivor = 0; // the last node standing after a lost majority
const name = (i: number) => `n${i + 1}`;
const alive = () => up.filter(Boolean).length;
const link = (a: number, b: number) => path(`l${Math.min(a, b)}${Math.max(a, b)}`);

function draw() {
  up.forEach((ok, i) => {
    $(`n${i}`).setAttribute('class', `node${!ok ? ' dead' : i === leader ? ' leader' : ''}`);
    $(`r${i}`).textContent = !ok ? 'killed' : i === leader ? 'leader' : 'follower';
    $(`w${i}`).style.strokeDasharray = '0 1';
    $(`c${i}`).setAttribute('class', i === leader ? 'sent' : 'hair');
    for (let j = i + 1; j < 3; j++) link(i, j).classList.toggle('off', !up[i] || !up[j]);
  });
  root.querySelector('.panel')!.classList.toggle('hot', leader < 0);
  kill.disabled = leader < 0;
  restart.disabled = alive() === 3;
  seqText.textContent = `seq ${seq}`;
}

/** Sends along a link in either direction. */
async function hop(packet: Element, a: number, b: number, ms: number) {
  const p = link(a, b);
  if (a < b) return send(clock, packet, p, ms);
  const length = p.getTotalLength();
  (packet as SVGElement).style.opacity = '1';
  await clock.run(ms, (t) => {
    const { x, y } = p.getPointAtLength((1 - t) * length);
    packet.setAttribute('transform', `translate(${x} ${y})`);
  });
  (packet as SVGElement).style.opacity = '0';
}

function write(i: number) {
  const tape = $(`t${i}`);
  if (!tape.querySelector(':not(.full)')) {
    [...tape.children].slice(1).forEach((c) => c.classList.remove('full', 'new'));
  }
  push(tape);
}
const copy = (from: number, to: number) => {
  const cells = [...$(`t${from}`).children];
  [...$(`t${to}`).children].forEach((c, i) => c.setAttribute('class', cells[i]!.getAttribute('class') ?? ''));
};

/** One job from the producer to a majority of disks. False if interrupted. */
async function enqueue(mine: number, pace = 1): Promise<boolean> {
  const at = leader;
  await send(clock, $('p'), path(`c${at}`), 380 * pace);
  if (mine !== epoch) return false;
  write(at);
  const others = [0, 1, 2].filter((i) => i !== at && up[i]);
  await Promise.all(others.map(async (i, k) => {
    await hop($(`q${k}`), at, i, 300 * pace);
    if (mine === epoch) write(i);
  }));
  if (mine !== epoch) return false;
  seq++;
  seqText.textContent = `seq ${seq}`;
  return true;
}

async function steady(mine: number) {
  while (mine === epoch && !still.matches) {
    await clock.run(320);
    if (mine !== epoch) return;
    [0, 1, 2].forEach((i) => settle($(`t${i}`)));
    if (!(await enqueue(mine))) return;
  }
}

async function elect(mine: number, measured: boolean, next: number) {
  const wait = +timeout;
  const total = failover[timeout].median * 1000;
  const won = wait + (total - wait) * 0.45;
  let stop = () => {};
  if (measured) {
    let t = 0;
    timing = true;
    stop = clock.each((dt) => {
      if (mine !== epoch) return stop();
      t += dt;
      watch.textContent = (Math.min(t, total) / 1000).toFixed(2);
    });
  }
  const start = async (ms: number, draw?: (t: number) => void) => {
    if (still.matches) draw?.(1); else await clock.run(ms, draw);
    return mine === epoch;
  };
  if (!(await start(wait, (t) => {
    up.forEach((ok, i) => { if (ok && mine === epoch) $(`w${i}`).style.strokeDasharray = `${i === next ? t : t * 0.8} 1`; });
  }))) return stop();
  phase.textContent = `No word from a leader for ${failover[timeout].label}. ${name(next)} asks for votes.`;
  if (!(await start(won - wait))) return stop();
  leader = next;
  up.forEach((ok, i) => { if (ok && i !== next) copy(next, i); });
  draw();
  record(null, `${name(next)} elected by ${alive()} of 3`);
  phase.textContent = `${name(next)} has a majority and leads.`;
  const left = total - won;
  const sending = 680 * Math.min(1, left / 700);
  if (!(await start(left - sending))) return stop();
  if (still.matches) { up.forEach((ok, i) => { if (ok) write(i); }); seq++; }
  else if (!(await enqueue(mine, sending / 680))) return stop();
  stop();
  timing = false;
  draw();
  record('Enqueue', `seq ${seq - 1} accepted`, alive());
  if (measured) {
    watch.textContent = failover[timeout].median.toFixed(2);
    phase.textContent = `Job ${seq - 1} accepted by ${name(next)}. Its retry kept its number, so it was added once.`;
  } else {
    phase.textContent = `A majority is back, and ${name(next)} accepted job ${seq - 1}.`;
  }
  steady(mine);
}

kill.onclick = () => {
  const dead = leader;
  if (dead < 0) return;
  up[dead] = false;
  leader = -1;
  const mine = ++epoch;
  draw();
  record(null, `${name(dead)} killed`);
  if (alive() < 2) {
    timing = false;
    watch.textContent = '-.--';
    record(null, 'no majority, writes wait');
    phase.textContent = 'One node is not a majority, so nothing is accepted. Restart a node.';
    return;
  }
  phase.textContent = `${name(dead)} is gone. The producer keeps retrying job ${seq}.`;
  void elect(mine, true, [1, 2, 0].find((i) => up[i])!);
};

restart.onclick = () => {
  const back = up.indexOf(false);
  if (back < 0) return;
  up[back] = true;
  if (leader >= 0) {
    copy(leader, back);
    draw();
    record(null, `${name(back)} back, catching up`);
    phase.textContent = `${name(back)} is back and has copied what it missed.`;
    return;
  }
  if (timing) {
    // An election is already under way; the restarted node just joins.
    draw();
    record(null, `${name(back)} back`);
    return;
  }
  const mine = ++epoch;
  // Only a node with every committed entry can win: the one that stayed up.
  survivor = up.findIndex((ok, i) => ok && i !== back && (alive() === 2 || i === survivor));
  draw();
  record(null, `${name(back)} back, ${alive()} of 3 up`);
  phase.textContent = `${name(back)} is back. That is enough to elect a leader.`;
  void elect(mine, false, survivor);
};

root.querySelector('.pick')!.addEventListener('click', (e) => {
  const b = (e.target as Element).closest<HTMLElement>('[data-timeout]');
  if (!b) return;
  timeout = b.dataset.timeout as keyof typeof failover;
  root.querySelectorAll('[data-timeout]').forEach((x) => x.setAttribute('aria-pressed', String(x === b)));
});

draw();
void steady(epoch);
