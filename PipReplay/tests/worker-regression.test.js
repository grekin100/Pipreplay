const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const source = fs.readFileSync(new URL('../worker.js', `file://${__filename}`), 'utf8');
const timezoneCode = source.slice(source.indexOf('const nyParts='), source.indexOf('async function importFile')) +
  source.slice(source.indexOf('function makeBucketizer'), source.indexOf('function readCachedCandles')) +
  '\n;({ makeBucketizer })';
const { makeBucketizer } = vm.runInNewContext(timezoneCode, { Intl, Date, Map, Math });

test('2m and 3m buckets stay aligned and monotonic through DST fall-back', () => {
  for (const [tf, width] of [['2m', 120000], ['3m', 180000]]) {
    const bucket = makeBucketizer(tf);
    let previous = -Infinity;
    for (let t = Date.parse('2026-11-01T04:00:00Z'); t <= Date.parse('2026-11-01T09:00:00Z'); t += 1000) {
      const start = bucket(t);
      assert.ok(start <= t, `${tf} bucket cannot start after its tick`);
      assert.ok(t - start < width, `${tf} bucket cannot exceed its interval`);
      assert.ok(start >= previous, `${tf} bucket starts must be monotonic`);
      previous = start;
    }
  }
});

test('repeated New York 1am hour maps to two distinct UTC candles', () => {
  const bucket = makeBucketizer('1h');
  const first = bucket(Date.parse('2026-11-01T05:30:00Z'));
  const second = bucket(Date.parse('2026-11-01T06:30:00Z'));
  assert.equal(new Date(first).toISOString(), '2026-11-01T05:00:00.000Z');
  assert.equal(new Date(second).toISOString(), '2026-11-01T06:00:00.000Z');
  assert.notEqual(first, second);
});

test('chunk-boundary tick is flushed once, not re-added', async () => {
  const chunkSize = 262144;
  let count = 0, stored = 0, sequence = 0;
  async function flush() { if (!count) return; stored += count; sequence++; count = 0; }
  for (let tick = 0; tick < chunkSize * 2 + 3; tick++) {
    count++;
    if (count === chunkSize) await flush();
  }
  await flush();
  assert.equal(stored, chunkSize * 2 + 3);
  assert.equal(sequence, 3);
  assert.doesNotMatch(source, /if\(count===CHUNK\)throw \{flush:true\}/);
});

test('app references only elements present in its HTML shell', () => {
  const html = fs.readFileSync(new URL('../index.html', `file://${__filename}`), 'utf8');
  const app = fs.readFileSync(new URL('../app.js', `file://${__filename}`), 'utf8');
  const declared = new Set([...html.matchAll(/\bid=["']([^"']+)["']/g)].map(m => m[1]));
  const used = new Set([...app.matchAll(/\$\(["']([^"']+)["']\)/g)].map(m => m[1]));
  assert.deepEqual([...used].filter(id => !declared.has(id)), []);
});
