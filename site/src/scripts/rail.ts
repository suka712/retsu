// Keeps the top bar and the log in step with the scroll position.
const $ = <T extends Element>(s: string) => document.querySelector<T>(s)!;
const rail = $<HTMLElement>('.rail');
const log = $<HTMLOListElement>('#rail-log');
const last = $('#rail-last');
const segments = [...document.querySelectorAll<HTMLAnchorElement>('[data-seg]')];
const sections = [...document.querySelectorAll<HTMLElement>('main > section')];
const progress = $<HTMLElement>('.progress');
const FAILOVER = 6;
let current = -1;

const rows = () => [...log.children] as HTMLLIElement[];

function commit(fresh: HTMLLIElement[]) {
  fresh.forEach((li, i) => {
    li.style.setProperty('--d', `${i * Math.min(70, 500 / fresh.length)}ms`);
    li.classList.remove('ahead');
    li.classList.add('commit');
  });
}

function follow() {
  const li = rows().filter((r) => +r.dataset.s! <= current).at(-1);
  if (!li) return;
  log.scrollTop = li.offsetTop + li.offsetHeight + 10 - log.clientHeight - log.offsetTop;
  last.textContent = li.dataset.op ? [...li.children].slice(0, 2).map((x) => x.textContent).join(' ') : li.textContent;
}

function show(section: number) {
  if (section === current) return;
  current = section;
  segments.forEach((a, i) => i === section ? a.setAttribute('aria-current', 'true') : a.removeAttribute('aria-current'));
  $('#here').textContent = segments[section]!.innerText.replace(/\s+/g, ' ').trim();
  commit(rows().filter((r) => r.classList.contains('ahead') && +r.dataset.s! <= section));
  for (const r of rows()) r.classList.toggle('past', +r.dataset.s! > section);
  follow();
}

/** Appends what the visitor just did to the failover part of the log. */
let touched = false;
export function record(op: string | null, detail: string, replicas = 2) {
  const mine = () => rows().filter((r) => +r.dataset.s! === FAILOVER);
  if (!touched) {
    touched = true;
    mine().slice(1).forEach((r) => r.remove());
    mine()[0]!.hidden = true; // keeps the place
  }
  const li = document.createElement('li');
  li.dataset.s = String(FAILOVER);
  if (op) {
    li.dataset.op = op;
    const i = document.createElement('span');
    i.className = 'i';
    const what = document.createElement('span');
    const b = document.createElement('b');
    b.textContent = op;
    what.append(b, ` ${detail}`);
    const disks = document.createElement('i');
    disks.setAttribute('aria-hidden', 'true');
    for (let n = 0; n < replicas; n++) disks.append(document.createElement('u'));
    li.append(i, what, disks);
  } else {
    li.className = 'remark';
    li.textContent = detail;
  }
  mine().at(-1)!.after(li);
  const live = mine().slice(1);
  if (live.length > 12) live[0]!.remove();
  let index = 0;
  for (const r of rows()) {
    if (r.dataset.resume) index = +r.dataset.resume - 1;
    if (r.dataset.op) r.querySelector('.i')!.textContent = String(++index).padStart(4, '0');
  }
  commit([li]);
  follow();
}

function onScroll() {
  const max = document.documentElement.scrollHeight - innerHeight;
  progress.style.transform = `scaleX(${max > 0 ? scrollY / max : 0})`;
  const mark = innerHeight * 0.35;
  let s = 0;
  sections.forEach((el, i) => { if (el.getBoundingClientRect().top <= mark) s = i; });
  if (scrollY >= max - 2) s = sections.length - 1;
  show(s);
}

rows().forEach((r) => r.classList.add('ahead'));
let queued = false;
const queue = () => {
  if (queued) return;
  queued = true;
  requestAnimationFrame(() => { queued = false; onScroll(); });
};
addEventListener('scroll', queue, { passive: true });
addEventListener('resize', queue);
onScroll();

const toggle = $<HTMLButtonElement>('#rail-toggle');
toggle.onclick = () => {
  toggle.setAttribute('aria-expanded', String(rail.classList.toggle('open')));
  follow();
};
const index = $<HTMLButtonElement>('#index');
const open = (yes: boolean) => index.setAttribute('aria-expanded', String(yes));
index.onclick = () => open(index.getAttribute('aria-expanded') !== 'true');
$('#segments').addEventListener('click', () => open(false));
addEventListener('keydown', (e) => { if (e.key === 'Escape') open(false); });
