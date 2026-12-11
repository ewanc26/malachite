import { strict as assert } from 'assert';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { describe, it } from 'node:test';
import {
  FIRST_RUN_DELAY_MS,
  SHOW_INTERVAL_MS,
  isSupportDue,
  maybeShowSupportHint,
  parseSupportState,
} from '../lib/support-notice.js';

const DAY = 24 * 60 * 60 * 1000;
const T0 = 1_000_000_000_000;

describe('support notice', () => {
  it('waits two weeks, then shows at most once per 180 days', () => {
    assert.equal(isSupportDue({}, T0 + 1000 * DAY), false);
    assert.equal(isSupportDue({ firstSeenMs: T0 }, T0 + FIRST_RUN_DELAY_MS - 1), false);
    assert.equal(isSupportDue({ firstSeenMs: T0 }, T0 + FIRST_RUN_DELAY_MS), true);
    const shown = T0 + FIRST_RUN_DELAY_MS;
    assert.equal(isSupportDue({ firstSeenMs: T0, lastShownMs: shown }, shown + SHOW_INTERVAL_MS - 1), false);
    assert.equal(isSupportDue({ firstSeenMs: T0, lastShownMs: shown }, shown + SHOW_INTERVAL_MS), true);
  });

  it('ignores damaged state', () => {
    assert.deepEqual(parseSupportState('not json'), {});
    assert.deepEqual(parseSupportState('[1]'), {});
    assert.deepEqual(parseSupportState('{"firstSeenMs":"x","lastShownMs":-1}'), {});
  });

  it('stays silent when not interactive, and respects the env opt-out', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'malachite-support-'));
    try {
      const file = path.join(dir, 'support-notice.json');
      let out = '';
      const sink = { write: (s: string) => ((out += s), true) };
      assert.equal(maybeShowSupportHint({ interactive: false, nowMs: T0, statePath: file, out: sink }), false);
      assert.equal(maybeShowSupportHint({ interactive: true, nowMs: T0 + FIRST_RUN_DELAY_MS, statePath: file, out: sink }), true);
      assert.match(out, /README/);
      fs.writeFileSync(file, JSON.stringify({ firstSeenMs: T0 }));
      assert.equal(
        maybeShowSupportHint({
          interactive: true,
          env: { MALACHITE_NO_SUPPORT_NOTICE: '1' },
          nowMs: T0 + 400 * DAY,
          statePath: file,
          out: sink,
        }),
        false,
      );
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
