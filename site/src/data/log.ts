// The log rail. An entry is [operation, detail]; a string is a remark that is
// not in the log. Indices are assigned in order, except that the snapshot
// remark jumps to `resume`, because that is when Retsu takes one.
export type Line = [op: string, detail: string] | string | { cut: string; resume: number };

export const lines: Line[][] = [
  [['PutNode', 'n1'], ['PutNode', 'n2'], ['PutNode', 'n3'], ['SetVersion', '4'], ['PutQueue', 'email']],
  [
    ['Enqueue', 'j1 → READY'],
    ['Lease', 'j1, token 1'],
    ['Settle', 'j1 ACK → removed'],
    ['Enqueue', 'j2 → SCHEDULED'],
    ['Tick', 'j2 due → READY'],
  ],
  [['Enqueue', '1 job'], ['Enqueue', '148 at once'], ['Enqueue', '512 at once']],
  [
    ['PutSchedule', 'nightly'],
    ['Cancel', 'j14'],
    ['RequeueDead', 'j9 → READY'],
    ['PurgeDead', 'email'],
    ['DeleteQueue', 'trial'],
    ['DeleteSchedule', 'report'],
    { cut: 'snapshot, log cut', resume: 16385 },
  ],
  [
    ['Lease', 'j22, attempt 1'],
    ['Settle', 'j22 NACK, wait 1 s'],
    ['Tick', 'j22 due → READY'],
    ['Lease', 'j22, attempt 2'],
    ['Settle', 'j22 ACK → removed'],
  ],
  [
    ['Lease', 'j31 to w1, token 57'],
    ['Tick', 'j31 expired → READY'],
    ['Lease', 'j31 to w2, token 58'],
    ['Settle', 'j31 token 57: refused'],
    ['Enqueue', 'seq 9 → j40'],
    ['Enqueue', 'seq 9 again → j40'],
    ['Fire', 'nightly → j41'],
  ],
  ['n1 killed', 'n2 elected by 2 of 3', ['Enqueue', 'seq 12 accepted'], 'n1 back, catching up'],
  ['432,665 jobs, 438 faults', '0 lost, 0 duplicated', 'n1 = n2 = n3'],
  [['RemoveNode', 'n3'], 'end: 15 of 15 operations'],
];
