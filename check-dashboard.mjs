import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
const html = await readFile(new URL('../index.html', import.meta.url), 'utf8');
const scripts = [...html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/gi)].map(m => m[1]).filter(x => x.trim());
if (!scripts.length) throw new Error('No inline Dashboard scripts found');
scripts.forEach((source, i) => new vm.Script(source, { filename: `index.html:inline-script-${i+1}` }));
console.log(`Dashboard inline JavaScript syntax: PASS (${scripts.length} scripts)`);
