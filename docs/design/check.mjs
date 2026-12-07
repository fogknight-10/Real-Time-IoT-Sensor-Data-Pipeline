import { JSDOM } from 'jsdom';
import fs from 'fs';
const dom = new JSDOM('<!DOCTYPE html><body></body>');
globalThis.window = dom.window; globalThis.document = dom.window.document;
Object.defineProperty(globalThis,'navigator',{value:dom.window.navigator,configurable:true});
const mermaid = (await import('mermaid')).default;
mermaid.initialize({startOnLoad:false});
let bad=0, total=0;
for (const file of process.argv.slice(2)) {
  const text = fs.readFileSync(file,'utf8');
  const blocks = [...text.matchAll(/```mermaid\n([\s\S]*?)```/g)].map(m=>m[1]);
  for (const [i,b] of blocks.entries()) {
    total++;
    try { await mermaid.parse(b); console.log('OK  ', file, '#'+(i+1), b.split('\n')[0]); }
    catch(e){ bad++; console.log('FAIL', file, '#'+(i+1), String(e.message||e).split('\n').slice(0,4).join(' | ')); }
  }
}
console.log(`${total-bad}/${total} diagrams parse`);
process.exit(bad?1:0);
