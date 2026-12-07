# kysely-transactional

Spring-style declarative transaction boundaries for Kysely.

**Pre-release.** The API may change before 1.0 and is not ready for use.

## Requirements

- Node.js 22 or later
- Kysely 0.28.19 or later, installed by the consuming project

## Development

Use the Node.js version in `.nvmrc` (`nvm use`). Tests start a throwaway Postgres server with Testcontainers, so Docker must be running.

```sh
npm install
npm run build
npm run typecheck
npm run lint
npm test
```
