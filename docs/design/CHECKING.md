# Checking the diagrams

```bash
cd docs/design
npm init -y && npm install mermaid@11 jsdom@24
# save the checker below as check.mjs, then:
node check.mjs *.md
```

`check.mjs` parses every ```mermaid block with `mermaid.parse` in a jsdom window and prints OK or FAIL per diagram. It checks syntax only; open the files on GitHub to see how they are drawn.
