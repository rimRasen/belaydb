# belaydb for TypeScript

In development, not on npm yet. Durable execution on a single SQLite file: a
workflow that is interrupted by a crash continues where it was.

Build and test (Node 22.13 or newer, and Rust):

```
npm install --ignore-scripts
npm run build:debug
npm run build
npm run check
npm test
```
