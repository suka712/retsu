// Time for one drawing. It only passes while the drawing is on screen, so
// everything off screen costs nothing and resumes where it stopped.
export const still = matchMedia('(prefers-reduced-motion: reduce)');

export class Clock {
  #jobs = new Set<(dt: number) => void>();
  #seen = false;
  #frame = 0;
  #last = 0;

  constructor(target: Element) {
    new IntersectionObserver(([e]) => {
      this.#seen = e!.isIntersecting;
      this.#wake();
    }, { threshold: 0.1 }).observe(target);
  }

  #wake() {
    if (this.#frame || !this.#seen || !this.#jobs.size) return;
    this.#last = performance.now();
    const step = (now: number) => {
      // A background tab stops frames; do not jump ahead on return.
      const dt = Math.min(now - this.#last, 100);
      this.#last = now;
      for (const job of [...this.#jobs]) job(dt);
      this.#frame = this.#seen && this.#jobs.size ? requestAnimationFrame(step) : 0;
    };
    this.#frame = requestAnimationFrame(step);
  }

  /** Calls draw with 0..1 over ms, and resolves at the end. */
  run(ms: number, draw: (t: number) => void = () => {}): Promise<void> {
    return new Promise((done) => {
      let t = 0;
      const job = (dt: number) => {
        t += dt;
        draw(Math.min(t / ms, 1));
        if (t < ms) return;
        this.#jobs.delete(job);
        done();
      };
      this.#jobs.add(job);
      this.#wake();
    });
  }

  /** Calls job with the milliseconds passed, every frame, until it is removed. */
  each(job: (dt: number) => void) {
    this.#jobs.add(job);
    this.#wake();
    return () => { this.#jobs.delete(job); };
  }
}

/** Moves a packet along a path at constant speed. */
export async function send(clock: Clock, packet: Element, path: SVGPathElement, ms: number) {
  const length = path.getTotalLength();
  const p = packet as SVGElement;
  p.style.opacity = '1';
  await clock.run(ms, (t) => {
    const { x, y } = path.getPointAtLength(t * length);
    p.setAttribute('transform', `translate(${x} ${y})`);
  });
  p.style.opacity = '0';
}

/** Writes the next cell of a tape, wrapping by shifting everything left. */
export function push(tape: Element) {
  const cells = [...tape.children];
  cells.forEach((c) => c.classList.remove('new'));
  const next = cells.find((c) => !c.classList.contains('full')) ?? cells.at(-1)!;
  next.classList.add('full', 'new');
}

export const settle = (tape: Element) => tape.querySelector('.new')?.classList.remove('new');
