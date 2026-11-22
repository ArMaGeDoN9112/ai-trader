import assert from 'node:assert/strict';
import test from 'node:test';
import { request } from '../src/api.js';

test('the next poll renews an expired session without replaying an operator command', async t => {
  let token = 'first';
  const commands = [];
  t.mock.method(globalThis, 'fetch', async (path, options) => {
    if (path === '/api/session') return Response.json({ session: token });
    if (options.method === 'POST') commands.push(path);
    if (options.headers['X-Operator-Session'] !== token) {
      return Response.json({ result: 'forbidden' }, { status: 403 });
    }
    return Response.json({ result: 'ok' });
  });
  await request('/api/overview');
  token = 'second';
  await assert.rejects(request('/api/start', {}), /forbidden/);
  assert.deepEqual(await request('/api/overview'), { result: 'ok' });
  assert.deepEqual(commands, ['/api/start']);
});
