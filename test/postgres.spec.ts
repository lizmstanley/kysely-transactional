import { Kysely, PostgresDialect, sql } from 'kysely';
import pg from 'pg';
import { afterAll, describe, expect, inject, it } from 'vitest';

describe('test Postgres server', () => {
    const db = new Kysely<Record<string, never>>({
        dialect: new PostgresDialect({
            pool: new pg.Pool({ connectionString: inject('postgresConnectionUri') }),
        }),
    });

    afterAll(async () => {
        await db.destroy();
    });

    it('runs a query through Kysely', async () => {
        const result = await sql<{ sum: number }>`select 1 + 1 as sum`.execute(db);

        expect(result.rows).toEqual([{ sum: 2 }]);
    });
});
