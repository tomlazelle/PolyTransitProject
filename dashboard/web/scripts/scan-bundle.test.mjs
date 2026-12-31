import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { scanBundle, scanSource } from './scan-bundle.mjs';

const dir = () => mkdtempSync(join(tmpdir(), 'scan-'));
const cleanIndex = '<!doctype html><html><head><script type="module" src="/assets/app.js"></script><link rel="stylesheet" href="/assets/app.css"></head><body><div id="root"></div></body></html>';

function bundleWith(js, index = cleanIndex) {
  const d = dir();
  mkdirSync(join(d, 'assets'));
  writeFileSync(join(d, 'index.html'), index);
  writeFileSync(join(d, 'assets', 'app.js'), js);
  return d;
}

test('a clean bundle passes', () => {
  assert.deepEqual(scanBundle(bundleWith('console.log("hello",{csrfToken:1});')), []);
});

for (const [name, text] of [
  ['an AMQP address', 'const u="amqp://user:pw@broker.internal:5672/";'],
  ['an Azure connection string', 'const c="Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=x;SharedAccessKey=abc";'],
  ['an AWS queue address', 'fetch("https://sqs.eu-west-1.amazonaws.com/123/queue");'],
  ['an AWS access key', 'const k="AKIAABCDEFGHIJKLMNOP";'],
  ['a JSON web token', 'const t="eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcdefghijk";'],
  ['a bearer token', 'h.Authorization="Bearer abcdefghijklmnopqrstuvwxyz0123456789";'],
  ['a client secret', 'const o={client_secret:"x"};'],
  ['a password', 'const p={password:"hunter2hunter2"};'],
  ['a database connection string', 'const s="Host=db;Database=a;Username=u;Password=secretvalue";'],
]) {
  test(`a bundle with ${name} fails`, () => {
    assert.equal(scanBundle(bundleWith(text)).length >= 1, true);
  });
}

test('an inline script, an inline handler and inline style in the page fail', () => {
  for (const html of [
    '<html><body><script>alert(1)</script></body></html>',
    '<html><body><button onclick="x()">a</button></body></html>',
    '<html><body><p style="color:red">a</p></body></html>',
    '<html><head><style>p{color:red}</style></head></html>',
  ]) assert.equal(scanBundle(bundleWith('1;', html)).length >= 1, true, html);
});

function sourceWith(name, text) {
  const d = dir();
  writeFileSync(join(d, name), text);
  return d;
}

test('only the test helpers folder is skipped, not a folder whose name merely starts with test', () => {
  const d = dir();
  mkdirSync(join(d, 'test'));
  mkdirSync(join(d, 'testing'));
  writeFileSync(join(d, 'test', 'helper.tsx'), 'el.innerHTML = x;');
  assert.deepEqual(scanSource(d), []);
  writeFileSync(join(d, 'testing', 'format.ts'), 'el.innerHTML = x;');
  writeFileSync(join(d, 'test-utils.tsx'), 'localStorage.clear();');
  assert.equal(scanSource(d).length, 2);
});

test('clean source passes and test files are not scanned', () => {
  assert.deepEqual(scanSource(sourceWith('a.tsx', 'export const A = () => <p>hi</p>;')), []);
  assert.deepEqual(scanSource(sourceWith('a.test.tsx', 'document.body.innerHTML = "";')), []);
});

for (const [name, text] of [
  ['dangerouslySetInnerHTML', 'export const A = ({h}) => <p dangerouslySetInnerHTML={{__html:h}} />;'],
  ['innerHTML', 'el.innerHTML = x;'],
  ['eval', 'eval("1")'],
  ['a javascript: URL', 'const u = "javascript:alert(1)";'],
  ['localStorage', 'localStorage.setItem("a","b");'],
]) {
  test(`source using ${name} fails`, () => {
    assert.equal(scanSource(sourceWith('a.tsx', text)).length, 1);
  });
}
