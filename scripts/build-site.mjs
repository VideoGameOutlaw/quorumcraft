import { cpSync, mkdirSync, writeFileSync, existsSync } from 'node:fs';

mkdirSync('dist', { recursive: true });
if (!existsSync('docs/index.html')) {
  console.error('docs/index.html is missing; run: go run ./cmd/quorumcraft sim --docs docs');
  process.exit(1);
}
cpSync('docs', 'dist', { recursive: true });
writeFileSync('dist/.nojekyll', '');
console.log('built dist/ from docs/');
