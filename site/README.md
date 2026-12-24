# Landing page

A static page that draws how Retsu works. Built with Astro; no framework runs in
the browser.

```sh
pnpm install
pnpm dev       # http://localhost:4321
pnpm build     # writes dist/
```

- `src/data/facts.ts`: limits, faults, failover and snapshot figures, and the 13
  log operations. The speed figures are in `components/Evidence.astro`. All of them
  come from the main README or the code, so change them there first.
- `src/data/log.ts`: the sample log on the right.
- `src/lib/draw.ts` and `src/styles/diagrams.css`: the line grammar, meaning what
  each shape, dash and colour stands for.
- `src/scripts/failover.ts`: the "kill the leader" simulation.
