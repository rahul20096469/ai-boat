import test from 'node:test';
import assert from 'node:assert/strict';
import fx from '../src/fixtures.js';
import { selfTest, decodeFeedResponse, normalize } from '../src/proto.js';
test('protobuf self-test (fixtures built independently with Google protobuf)', () => {
  const r = selfTest(fx);
  for (const x of r) assert.equal(x.pass, true, x.name + ' -> ' + x.detail);
  assert.ok(r.length >= 8);
});
test('prototype-pollution style keys are not accepted', () => {
  const b = Uint8Array.from(Buffer.from(fx.ltpc, 'hex'));
  const n = normalize(decodeFeedResponse(b));
  assert.equal(Object.getPrototypeOf(n.ticks), Object.prototype);
  assert.equal(n.ticks['__proto__'], Object.prototype);
});
