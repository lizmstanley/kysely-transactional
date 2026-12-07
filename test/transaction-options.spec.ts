import { AbortedTransactionError, type Generated, Kysely, PostgresDialect, sql } from 'kysely';
import { setImmediate as nextMacrotask } from 'node:timers/promises';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it, onTestFinished } from 'vitest';
import {
    createTransactionManager,
    InvalidStatementTimeoutError,
    TransactionSettingsConflictError,
    type Propagation,
} from '../src/index.js';

interface Database {
    option_items: { id: Generated<number>; name: string };
}

describe('transaction options', () => {
    // One connection, so a setting that leaked past a transaction would show on the next query.
    const pool = new pg.Pool({ connectionString: inject('postgresConnectionUri'), max: 1 });
    const db = new Kysely<Database>({ dialect: new PostgresDialect({ pool }) });
    const { transactional, getExecutor, afterCommit } = createTransactionManager(db);

    async function insertItem(name: string): Promise<void> {
        await getExecutor().insertInto('option_items').values({ name }).execute();
    }

    async function itemNames(): Promise<string[]> {
        const rows = await db.selectFrom('option_items').select('name').orderBy('id').execute();
        return rows.map((row) => row.name);
    }

    async function setting(name: string): Promise<string> {
        const result = await sql<{ value: string }>`select current_setting(${name}) as value`.execute(getExecutor());
        const row = result.rows[0];
        if (row === undefined) throw new Error('test: current_setting returned no row');
        return row.value;
    }

    beforeAll(async () => {
        await db.schema
            .createTable('option_items')
            .addColumn('id', 'serial', (col) => col.primaryKey())
            .addColumn('name', 'text', (col) => col.notNull())
            .execute();
    });

    beforeEach(async () => {
        await db.deleteFrom('option_items').execute();
    });

    afterAll(async () => {
        await db.schema.dropTable('option_items').execute();
        await db.destroy();
    });

    describe('isolationLevel', () => {
        it('opens the transaction at the requested level', async () => {
            const level = await transactional(() => setting('transaction_isolation'), {
                isolationLevel: 'serializable',
            });

            expect(level).toBe('serializable');
        });

        it('keeps the session default when unset', async () => {
            await sql`set default_transaction_isolation = 'repeatable read'`.execute(db);
            onTestFinished(async () => {
                await sql`reset default_transaction_isolation`.execute(db);
            });

            expect(await transactional(() => setting('transaction_isolation'))).toBe('repeatable read');
        });
    });

    describe('readOnly', () => {
        it("rejects writes with Postgres's read-only error", async () => {
            await expect(transactional(() => insertItem('a'), { readOnly: true })).rejects.toMatchObject({
                code: '25006',
            });
            expect(await itemNames()).toEqual([]);
        });

        it('opens a read write transaction when false, over a read-only session default', async () => {
            await sql`set default_transaction_read_only = on`.execute(db);
            onTestFinished(async () => {
                await sql`reset default_transaction_read_only`.execute(db);
            });

            const readOnlySetting = await transactional(
                async () => {
                    await insertItem('a');
                    return setting('transaction_read_only');
                },
                { readOnly: false },
            );

            expect(readOnlySetting).toBe('off');
            expect(await itemNames()).toEqual(['a']);
        });
    });

    describe('statementTimeoutMs', () => {
        it('fails a statement that runs past the limit and rolls back the transaction', async () => {
            await expect(
                transactional(
                    async () => {
                        await insertItem('a');
                        await sql`select pg_sleep(2)`.execute(getExecutor());
                    },
                    { statementTimeoutMs: 50 },
                ),
            ).rejects.toMatchObject({ code: '57014' });
            expect(await itemNames()).toEqual([]);
        });

        it('applies to the begin hook and ends with the transaction', async () => {
            let timeoutInHook: string | undefined;
            await transactional(() => Promise.resolve(), {
                statementTimeoutMs: 1500,
                onBegin: async (trx) => {
                    const result = await sql<{
                        value: string;
                    }>`select current_setting('statement_timeout') as value`.execute(trx);
                    timeoutInHook = result.rows[0]?.value;
                },
            });

            expect(timeoutInHook).toBe('1500ms');
            expect(await setting('statement_timeout')).toBe('0');
        });

        it('is ignored by a boundary that joins a transaction', async () => {
            const timeout = await transactional(
                () => transactional(() => setting('statement_timeout'), { statementTimeoutMs: 50 }),
                { statementTimeoutMs: 1500 },
            );

            expect(timeout).toBe('1500ms');
        });

        it.each([0, -1, 1.5, 2_147_483_648, Number.NaN])(
            'rejects %s without running the function',
            async (statementTimeoutMs) => {
                let hasRun = false;
                const rejection = transactional(
                    () => {
                        hasRun = true;
                        return Promise.resolve();
                    },
                    { statementTimeoutMs },
                );

                await expect(rejection).rejects.toBeInstanceOf(InvalidStatementTimeoutError);
                await expect(rejection).rejects.toMatchObject({ statementTimeoutMs });
                expect(hasRun).toBe(false);
            },
        );
    });

    describe('rollbackFor', () => {
        class ExpectedError extends Error {}
        const exemptExpected = (error: unknown): boolean => !(error instanceof ExpectedError);

        it('commits the work and rethrows an error the rule exempts', async () => {
            const error = new ExpectedError('kept');

            await expect(
                transactional(
                    async () => {
                        await insertItem('a');
                        throw error;
                    },
                    { rollbackFor: exemptExpected },
                ),
            ).rejects.toBe(error);
            expect(await itemNames()).toEqual(['a']);
        });

        it('rolls back an error the rule does not exempt', async () => {
            const error = new Error('other');

            await expect(
                transactional(
                    async () => {
                        await insertItem('a');
                        throw error;
                    },
                    { rollbackFor: exemptExpected },
                ),
            ).rejects.toBe(error);
            expect(await itemNames()).toEqual([]);
        });

        it('runs after-commit work when an exempted error commits', async () => {
            const ran: string[] = [];

            await expect(
                transactional(
                    () => {
                        afterCommit(() => {
                            ran.push('work');
                        });
                        return Promise.reject(new ExpectedError('kept'));
                    },
                    { rollbackFor: exemptExpected },
                ),
            ).rejects.toBeInstanceOf(ExpectedError);
            await nextMacrotask();

            expect(ran).toEqual(['work']);
        });

        it('rejects with the commit error when an exempted error follows a failed statement', async () => {
            await expect(
                transactional(
                    async () => {
                        await insertItem('a');
                        await sql`select 1 / 0`.execute(getExecutor()).catch(() => undefined);
                        throw new ExpectedError('kept');
                    },
                    { rollbackFor: exemptExpected },
                ),
            ).rejects.toBeInstanceOf(AbortedTransactionError);
            expect(await itemNames()).toEqual([]);
        });

        it('rolls back and rejects with the rule’s own throw', async () => {
            const ruleError = new Error('rule');

            await expect(
                transactional(
                    async () => {
                        await insertItem('a');
                        throw new ExpectedError('kept');
                    },
                    {
                        rollbackFor: () => {
                            throw ruleError;
                        },
                    },
                ),
            ).rejects.toBe(ruleError);
            expect(await itemNames()).toEqual([]);
        });

        it('does not exempt a begin hook throw', async () => {
            const error = new ExpectedError('hook');

            await expect(
                transactional(() => Promise.resolve(), {
                    rollbackFor: exemptExpected,
                    onBegin: async () => {
                        await insertItem('hook');
                        throw error;
                    },
                }),
            ).rejects.toBe(error);
            expect(await itemNames()).toEqual([]);
        });
    });

    describe('joining an open transaction', () => {
        const joiningPropagations: readonly Propagation[] = ['REQUIRED', 'MANDATORY', 'NESTED'];

        it.each(joiningPropagations)('%s throws when it asks for another isolation level', async (propagation) => {
            let hasRun = false;
            const rejection = transactional(
                () =>
                    transactional(
                        () => {
                            hasRun = true;
                            return Promise.resolve();
                        },
                        { propagation, isolationLevel: 'serializable' },
                    ),
                { isolationLevel: 'repeatable read' },
            );

            await expect(rejection).rejects.toBeInstanceOf(TransactionSettingsConflictError);
            await expect(rejection).rejects.toMatchObject({
                setting: 'isolationLevel',
                requested: 'serializable',
                open: 'repeatable read',
            });
            expect(hasRun).toBe(false);
        });

        it.each(joiningPropagations)('%s throws when it asks for another access mode', async (propagation) => {
            const rejection = transactional(
                () => transactional(() => Promise.resolve(), { propagation, readOnly: false }),
                { readOnly: true },
            );

            await expect(rejection).rejects.toMatchObject({ setting: 'readOnly', requested: false, open: true });
        });

        it('throws when it asks for an isolation level the opener left at the default', async () => {
            await expect(
                transactional(() => transactional(() => Promise.resolve(), { isolationLevel: 'read committed' })),
            ).rejects.toMatchObject({ setting: 'isolationLevel', requested: 'read committed', open: undefined });
        });

        it('throws when it asks for read only inside a transaction the opener left read write', async () => {
            await expect(
                transactional(() => transactional(() => Promise.resolve(), { readOnly: true })),
            ).rejects.toMatchObject({ setting: 'readOnly', requested: true, open: false });
        });

        it('joins when it asks for the settings the transaction has', async () => {
            await transactional(
                () =>
                    transactional(() => insertItem('a'), {
                        isolationLevel: 'serializable',
                        readOnly: false,
                    }),
                { isolationLevel: 'serializable' },
            );

            expect(await itemNames()).toEqual(['a']);
        });
    });
});
