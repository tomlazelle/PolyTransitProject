// The build gate for the front-end security baseline (US-010): the built app must not contain a secret, a token or a broker address,
// the page must have no inline script, and the source must not use anything that turns text into markup or code.
// Usage: node scripts/scan-bundle.mjs [bundleDir] [srcDir]   (exit code 1 and a message per finding when anything is found)
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

/** What must never be in what a browser downloads. */
export const BUNDLE_PATTERNS = [
  ['an AMQP broker address', /amqps?:\/\//i],
  ['an Azure Service Bus connection string or namespace', /Endpoint=sb:\/\/|\.servicebus\.windows\.net|SharedAccessKey/i],
  ['an AWS queue or topic address', /\b(?:sqs|sns)\.[a-z0-9-]+\.amazonaws\.com/i],
  ['an AWS access key id', /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/],
  ['a JSON web token', /eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/],
  ['a bearer token', /\bBearer\s+[A-Za-z0-9._~+/=-]{20,}/],
  ['a private key', /-----BEGIN [A-Z ]*PRIVATE KEY-----/],
  ['a client secret', /client[_-]?secret/i],
  ['a password assignment', /\b(?:password|passwd|pwd)\b\s*[:=]\s*["'][^"']{4,}["']/i],
  ['a database connection string', /\b(?:Host|Server)=[^;\s"']+;[^"']*(?:Password|Pwd)=/i],
];

/** What the source must never use: ways of writing text into the page as markup or running it as code, and browser storage. */
export const SOURCE_PATTERNS = [
  ['dangerouslySetInnerHTML', /dangerouslySetInnerHTML/],
  ['innerHTML / outerHTML / insertAdjacentHTML', /\b(?:innerHTML|outerHTML|insertAdjacentHTML)\b/],
  ['document.write', /document\s*\.\s*write/],
  ['eval or new Function', /\beval\s*\(|new\s+Function\s*\(/],
  ['a javascript: URL', /javascript:/i],
  ['browser storage', /\b(?:localStorage|sessionStorage)\b/],
];

function* files(dir, accept) {
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) yield* files(path, accept);
    else if (accept(name)) yield path;
  }
}

export function scanBundle(dir) {
  const findings = [];
  for (const file of files(dir, (n) => /\.(?:js|mjs|css|html|map|json|svg|txt)$/.test(n))) {
    const text = readFileSync(file, 'utf8');
    const where = relative(dir, file);
    for (const [what, pattern] of BUNDLE_PATTERNS) if (pattern.test(text)) findings.push(`${where}: contains ${what}`);
    if (file.endsWith('.html')) {
      if (/<script\b(?![^>]*\bsrc\s*=)/i.test(text)) findings.push(`${where}: has an inline script`);
      if (/\son[a-z]+\s*=/i.test(text)) findings.push(`${where}: has an inline event handler`);
      if (/\sstyle\s*=/i.test(text) || /<style\b/i.test(text)) findings.push(`${where}: has inline style`);
    }
  }
  return findings;
}

export function scanSource(dir) {
  const findings = [];
  for (const file of files(dir, (n) => /\.(?:ts|tsx)$/.test(n) && !/\.test\.tsx?$/.test(n))) {
    if (file.startsWith(join(dir, 'test') + sep)) continue;   // the test helpers folder only, not any path that merely starts with "test"
    const text = readFileSync(file, 'utf8');
    for (const [what, pattern] of SOURCE_PATTERNS) if (pattern.test(text)) findings.push(`${relative(dir, file)}: uses ${what}`);
  }
  return findings;
}

const here = dirname(fileURLToPath(import.meta.url));
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const bundle = resolve(process.argv[2] ?? join(here, '../../../dotnet/src/PolyTransit.Dashboard.Api/wwwroot'));
  const src = resolve(process.argv[3] ?? join(here, '../src'));
  const found = [...scanBundle(bundle).map((f) => `bundle ${f}`), ...scanSource(src).map((f) => `source ${f}`)];
  if (found.length > 0) {
    console.error(`The front-end security scan failed:\n${found.map((f) => `  - ${f}`).join('\n')}`);
    process.exit(1);
  }
  console.log(`The front-end security scan found nothing in ${bundle}.`);
}
