// Figures come from the README or the code. Change them there first. The speed
// figures are in components/Evidence.astro.
export const repo = 'https://github.com/suka712/retsu';

export const sections = [
  { id: 'retsu', name: 'Retsu' },
  { id: 'path', name: 'Path' },
  { id: 'batch', name: 'Batch' },
  { id: 'log', name: 'Log' },
  { id: 'states', name: 'States' },
  { id: 'invariants', name: 'Invariants' },
  { id: 'failover', name: 'Failover' },
  { id: 'evidence', name: 'Evidence' },
  { id: 'limits', name: 'Limits' },
] as const;

export const failover = {
  '1000': { label: '1 s', median: 2.1, worst: 2.7 },
  '300': { label: '300 ms', median: 0.63, worst: 1.2 },
} as const;

export const faults = {
  runs: [{ name: 'Network', injected: 137 }, { name: 'Processes', injected: 121 }, { name: 'Power', injected: 180 }],
  injected: 438, jobs: '432,665', calls: '124,793',
};

export const snapshot = [
  { label: 'Pause', value: '16 ms', s: 0.016, note: 'the longest that a command waits' },
  { label: 'Write', value: '1 s', s: 1, note: 'in the background' },
  { label: 'Restore', value: '0.8 s', s: 0.8, note: 'when a node starts' },
];

/** The 15 operations of the log, from internal/fsm/fsm.go. Glyphs are 20×20. */
export const operations = [
  { op: 'Enqueue', does: 'adds jobs', g: 'M8 4h9v12H8M1 10h10M8 7l3 3-3 3' },
  { op: 'Lease', does: 'hands jobs to a worker', g: 'M3 4h9v12H3M9 10h10M16 7l3 3-3 3' },
  { op: 'Settle', does: 'ACK, NACK, KILL, EXTEND, RELEASE', g: 'M3 3h14v14H3zM6 10l3 3 5-6' },
  { op: 'Cancel', does: 'removes one job', g: 'M3 3h14v14H3zM7 7l6 6M13 7l-6 6' },
  { op: 'RequeueDead', does: 'gives dead jobs a fresh start', g: 'M4 11a6 6 0 1 0 2-5M6 2v4h4' },
  { op: 'PurgeDead', does: 'deletes dead jobs', g: 'M3 5h14M5 5v12h10V5M8 8v6M12 8v6' },
  { op: 'PutQueue', does: 'sets limits, or pauses', g: 'M2 5h16M2 10h16M2 15h16M6 3v4M13 8v4M9 13v4' },
  { op: 'DeleteQueue', does: 'removes a queue for good', g: 'M2 5h16M2 10h7M2 15h7M12 10l6 6M18 10l-6 6' },
  { op: 'PutSchedule', does: 'adds or edits a cron line', g: 'M2 14h16M5 11v3M10 6v8M15 11v3M7 6h6' },
  { op: 'DeleteSchedule', does: 'drops a cron line', g: 'M2 14h16M5 11v3M15 11v3M7 4l6 6M13 4l-6 6' },
  { op: 'Fire', does: 'turns a due schedule into a job', g: 'M2 16h16M4 16a6 9 0 0 1 12 0M13 13l3 3 3-3' },
  { op: 'PutNode', does: 'records a node’s address', g: 'M3 3h14v14H3zM10 7v6M7 10h6' },
  { op: 'RemoveNode', does: 'forgets a node', g: 'M3 3h14v14H3zM7 10h6' },
  { op: 'SetVersion', does: 'turns on what every node can now do', g: 'M10 17V4M5 9l5-5 5 5M3 17h14' },
  { op: 'Tick', does: 'moves time on when a timer is due', g: 'M10 3a7 7 0 1 0 .1 0M10 6v4h4' },
];

export const limits = [
  { text: 'Every node holds every job: about 260 bytes in memory, and the payload on disk.', g: 'M2 3h6v6H2zM9 15h6v6H9zM16 3h6v6h-6zM4 5h2v2H4zM11 17h2v2h-2zM18 5h2v2h-2z' },
  { text: 'There is one Raft group. More nodes add safety, not throughput.', g: 'M12 3l9 16H3zM10 11l2-2v8' },
  { text: 'Finished jobs are kept only if their queue says so, and then without the payload.', g: 'M2 8h8v8H2zM10 12h4M17 8h5v8h-5' },
  { text: 'A payload can be up to 256 KiB.', g: 'M4 4h16M7 8v12h10V8M10 12h4M10 16h4' },
  { text: 'Unless a queue has weights, a constant stream of urgent work starves the rest.', g: 'M3 5h18M3 9h18M3 15h4M3 19h4' },
  { text: 'The log is kept by raft-wal, which still calls itself experimental.', g: 'M9 3h6M10 3v7L5 20h14l-5-10V3M7.5 15h9' },
];
