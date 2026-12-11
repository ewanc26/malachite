import * as fs from 'fs';
import * as path from 'path';
import { getMalachiteStateDir } from '../utils/platform.js';

// An occasional one-line support hint, printed to stderr only for an interactive terminal session. Shown no sooner
// than two weeks after the first run and at most once every 180 days. Set MALACHITE_NO_SUPPORT_NOTICE=1 to hide it.

export const FIRST_RUN_DELAY_MS = 14 * 24 * 60 * 60 * 1000;
export const SHOW_INTERVAL_MS = 180 * 24 * 60 * 60 * 1000;

export interface SupportState {
  firstSeenMs?: number;
  lastShownMs?: number;
}

export function isSupportDue(state: SupportState, nowMs: number): boolean {
  if (state.firstSeenMs === undefined) return false;
  if (nowMs - state.firstSeenMs < FIRST_RUN_DELAY_MS) return false;
  return state.lastShownMs === undefined || nowMs - state.lastShownMs >= SHOW_INTERVAL_MS;
}

export function parseSupportState(raw: string | undefined): SupportState {
  if (!raw) return {};
  try {
    const data: unknown = JSON.parse(raw);
    if (typeof data !== 'object' || data === null) return {};
    const d = data as Record<string, unknown>;
    const ms = (v: unknown) => (typeof v === 'number' && Number.isFinite(v) && v >= 0 ? v : undefined);
    const state: SupportState = {};
    const first = ms(d.firstSeenMs);
    const last = ms(d.lastShownMs);
    if (first !== undefined) state.firstSeenMs = first;
    if (last !== undefined) state.lastShownMs = last;
    return state;
  } catch {
    return {};
  }
}

export function supportStatePath(): string {
  return path.join(getMalachiteStateDir(), 'support-notice.json');
}

/** Records the first run and writes the hint when due. Never throws. Returns true if the hint was written. */
export function maybeShowSupportHint(options: {
  interactive: boolean;
  env?: NodeJS.ProcessEnv;
  nowMs?: number;
  statePath?: string;
  out?: { write(s: string): unknown };
}): boolean {
  const env = options.env ?? process.env;
  const now = options.nowMs ?? Date.now();
  const file = options.statePath ?? supportStatePath();
  const out = options.out ?? process.stderr;
  try {
    const state = fs.existsSync(file) ? parseSupportState(fs.readFileSync(file, 'utf8')) : {};
    state.firstSeenMs ??= now;
    const show = options.interactive && !env.MALACHITE_NO_SUPPORT_NOTICE && isSupportDue(state, now);
    if (show) {
      state.lastShownMs = now;
      out.write(
        'malachite is free and open source. If it is useful to you, the support links are in the README. ' +
          'Hide this with MALACHITE_NO_SUPPORT_NOTICE=1.\n',
      );
    }
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, JSON.stringify(state));
    return show;
  } catch {
    return false;
  }
}
