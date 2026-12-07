import { AbortedTransactionError, type Generated, Kysely, PostgresDialect, sql } from 'kysely';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it, onTestFinished, vi } from 'vitest';
import {
    createTransactionManager,
    TransactionNotAllowedError,
    TransactionRequiredError,
    UnknownPropagationError,
    type Propagation,
} from '../src/index.js';

interface Database {
    propagation_items: { id: Generated<number>; name: string };
}

function createDb(pool: pg.Pool): Kysely<Database> {
    return new Kysely<Database>({ dialect: new PostgresDialect({ pool }) });
}

describe('createTransactionManager', () => {
    const pool = new pg.Pool({ connectionString: inject('postgresConnectionUri') });
    const db = createDb(pool);
    const { transactional, getExecutor } = createTransactionManager(db);

    async function insertItem(name: string): Promise<void> {
        await getExecutor().insertInto('propagation_items').values({ name }).execute();
    }

    async function itemNames(): Promise<string[]> {
        const rows = await db.selectFrom('propagation_items').select('name').orderBy('id').execute();
        return rows.map((row) => row.name);
    }

    async function backendPid(): Promise<number> {
        const result = await sql<{ pid: number }>`select pg_backend_pid() as pid`.execute(getExecutor());
        const row = result.rows[0];
        if (row === undefined) throw new Error('test: pg_backend_pid returned no row');
        return row.pid;
    }

    beforeAll(async () => {
        await db.schema
            .createTable('propagation_items')
            .addColumn('id', 'serial', (col) => col.primaryKey())
            .addColumn('name', 'text', (col) => col.notNull())
            .execute();
    });

    beforeEach(async () => {
        await db.deleteFrom('propagation_items').execute();
    });

    afterAll(async () => {
        await db.schema.dropTable('propagation_items').execute();
        await db.destroy();
    });

    it('returns the root instance outside any boundary', () => {
        expect(getExecutor()).toBe(db);
    });

    describe('REQUIRED', () => {
        it('opens a transaction whose writes stay invisible to other connections until it commits', async () => {
            const namesSeenDuringTransaction = await transactional(async () => {
                await insertItem('a');
                return itemNames();
            });

            expect(namesSeenDuringTransaction).toEqual([]);
            expect(await itemNames()).toEqual(['a']);
        });

        it('rolls back and rethrows the original error when the function throws', async () => {
            const error = new Error('boom');

            await expect(
                transactional(async () => {
                    await insertItem('a');
                    throw error;
                }),
            ).rejects.toBe(error);
            expect(await itemNames()).toEqual([]);
        });

        it('joins the open transaction, so an outer throw rolls back the inner work', async () => {
            const error = new Error('outer');
            let innerExecutor: Kysely<Database> | undefined;
            let outerExecutor: Kysely<Database> | undefined;

            await expect(
                transactional(async () => {
                    outerExecutor = getExecutor();
                    await transactional(async () => {
                        innerExecutor = getExecutor();
                        await insertItem('inner');
                    });
                    throw error;
                }),
            ).rejects.toBe(error);

            expect(outerExecutor).not.toBe(db);
            expect(innerExecutor).toBe(outerExecutor);
            expect(await itemNames()).toEqual([]);
        });

        it('lets an inner throw roll back the whole transaction when the outer function does not catch it', async () => {
            const error = new Error('inner');

            await expect(
                transactional(async () => {
                    await insertItem('outer');
                    await transactional(async () => {
                        await insertItem('inner');
                        throw error;
                    });
                }),
            ).rejects.toBe(error);
            expect(await itemNames()).toEqual([]);
        });

        it('rejects with the commit error and releases the connection when the database aborts the transaction', async () => {
            await expect(
                transactional(async () => {
                    await insertItem('a');
                    await sql`select 1 / 0`.execute(getExecutor()).catch(() => undefined);
                }),
            ).rejects.toBeInstanceOf(AbortedTransactionError);

            expect(await itemNames()).toEqual([]);
            expect(pool.idleCount).toBe(pool.totalCount);
        });

        it('rejects with the commit error and releases the connection when commit fails', async () => {
            await sql`create table deferred_items (name text unique deferrable initially deferred)`.execute(db);
            try {
                await expect(
                    transactional(async () => {
                        await sql`insert into deferred_items values ('a'), ('a')`.execute(getExecutor());
                    }),
                ).rejects.toMatchObject({ code: '23505' });

                expect(pool.idleCount).toBe(pool.totalCount);
            } finally {
                await sql`drop table deferred_items`.execute(db);
            }
        });

        it('rethrows the original error when rollback also fails', async () => {
            const error = new Error('boom');
            // The killed backend's FATAL message can arrive between queries, where pg emits it as a client
            // 'error' event that neither pg-pool nor Kysely listens for on a checked-out client.
            const ignoreConnectionError = (client: pg.PoolClient): void => {
                client.on('error', () => undefined);
            };
            pool.on('acquire', ignoreConnectionError);
            onTestFinished(() => {
                pool.off('acquire', ignoreConnectionError);
            });

            await expect(
                transactional(async () => {
                    const pid = await backendPid();
                    await sql`select pg_terminate_backend(${pid})`.execute(db);
                    throw error;
                }),
            ).rejects.toBe(error);
        });

        function gatedExecutor(): { release: () => void; executor: () => Promise<Kysely<Database>> } {
            let release: () => void = () => undefined;
            const gate = new Promise<void>((resolve) => {
                release = resolve;
            });
            return { release, executor: () => gate.then(() => getExecutor()) };
        }

        it('treats work the function left running as outside the transaction once it commits', async () => {
            const { release, executor } = gatedExecutor();
            let detached: Promise<Kysely<Database>> | undefined;

            await transactional(async () => {
                detached = executor();
                await insertItem('a');
            });
            release();

            expect(await detached).toBe(db);
        });

        it('treats work the function left running as outside the transaction once it rolls back', async () => {
            const error = new Error('boom');
            const { release, executor } = gatedExecutor();
            let detached: Promise<Kysely<Database>> | undefined;

            await expect(
                transactional(async () => {
                    detached = executor();
                    await insertItem('a');
                    throw error;
                }),
            ).rejects.toBe(error);
            release();

            expect(await detached).toBe(db);
        });
    });

    describe('REQUIRES_NEW', () => {
        it('opens a transaction when none is open', async () => {
            await transactional(() => insertItem('a'), { propagation: 'REQUIRES_NEW' });

            expect(await itemNames()).toEqual(['a']);
        });

        it('commits independently when the outer transaction rolls back', async () => {
            const error = new Error('outer');

            await expect(
                transactional(async () => {
                    await insertItem('outer');
                    await transactional(() => insertItem('inner'), { propagation: 'REQUIRES_NEW' });
                    throw error;
                }),
            ).rejects.toBe(error);
            expect(await itemNames()).toEqual(['inner']);
        });

        it('rolls back independently while the outer transaction commits', async () => {
            const error = new Error('inner');

            await transactional(async () => {
                await insertItem('outer');
                await expect(
                    transactional(
                        async () => {
                            await insertItem('inner');
                            throw error;
                        },
                        { propagation: 'REQUIRES_NEW' },
                    ),
                ).rejects.toBe(error);
            });

            expect(await itemNames()).toEqual(['outer']);
        });

        it('holds a second connection while the outer transaction stays open', async () => {
            const pids = await transactional(async () => {
                const outerPid = await backendPid();
                const innerPid = await transactional(backendPid, { propagation: 'REQUIRES_NEW' });
                return { outerPid, innerPid };
            });

            expect(pids.innerPid).not.toBe(pids.outerPid);
        });

        it('restores the outer transaction after the inner one ends', async () => {
            const executors = await transactional(async () => {
                const before = getExecutor();
                const inner = await transactional(() => Promise.resolve(getExecutor()), {
                    propagation: 'REQUIRES_NEW',
                });
                return { before, inner, after: getExecutor() };
            });

            expect(executors.inner).not.toBe(executors.before);
            expect(executors.after).toBe(executors.before);
        });
    });

    describe('MANDATORY', () => {
        it('throws without running the function when no transaction is open', async () => {
            const fn = vi.fn(() => insertItem('a'));

            await expect(transactional(fn, { propagation: 'MANDATORY' })).rejects.toBeInstanceOf(
                TransactionRequiredError,
            );
            expect(fn).not.toHaveBeenCalled();
            expect(await itemNames()).toEqual([]);
        });

        it('joins the open transaction, which commits its work', async () => {
            await transactional(async () => {
                const outer = getExecutor();
                const inner = await transactional(
                    async () => {
                        await insertItem('inner');
                        return getExecutor();
                    },
                    { propagation: 'MANDATORY' },
                );
                expect(inner).toBe(outer);
            });

            expect(await itemNames()).toEqual(['inner']);
        });

        it('joins the open transaction, which rolls back its work on a throw', async () => {
            const error = new Error('inner');

            await expect(
                transactional(async () => {
                    await insertItem('outer');
                    await transactional(
                        async () => {
                            await insertItem('inner');
                            throw error;
                        },
                        { propagation: 'MANDATORY' },
                    );
                }),
            ).rejects.toBe(error);
            expect(await itemNames()).toEqual([]);
        });
    });

    describe('NEVER', () => {
        it('runs on the root instance when no transaction is open', async () => {
            const executor = await transactional(
                async () => {
                    await insertItem('a');
                    return getExecutor();
                },
                { propagation: 'NEVER' },
            );

            expect(executor).toBe(db);
            expect(await itemNames()).toEqual(['a']);
        });

        it('keeps writes made before a throw, since there is no transaction to roll back', async () => {
            const error = new Error('boom');

            await expect(
                transactional(
                    async () => {
                        await insertItem('a');
                        throw error;
                    },
                    { propagation: 'NEVER' },
                ),
            ).rejects.toBe(error);
            expect(await itemNames()).toEqual(['a']);
        });

        it('throws without running the function inside an open transaction, and the outer transaction rolls back', async () => {
            const fn = vi.fn(() => insertItem('never'));

            await expect(
                transactional(async () => {
                    await insertItem('outer');
                    await transactional(fn, { propagation: 'NEVER' });
                }),
            ).rejects.toBeInstanceOf(TransactionNotAllowedError);
            expect(fn).not.toHaveBeenCalled();
            expect(await itemNames()).toEqual([]);
        });
    });

    it('throws on an unknown propagation without running the function', async () => {
        const fn = vi.fn(() => insertItem('a'));

        await expect(transactional(fn, { propagation: 'SUPPORTS' as unknown as Propagation })).rejects.toBeInstanceOf(
            UnknownPropagationError,
        );
        expect(fn).not.toHaveBeenCalled();
    });

    it('keeps each manager to its own database', async () => {
        const otherPool = new pg.Pool({ connectionString: inject('postgresConnectionUri') });
        const otherDb = createDb(otherPool);
        const other = createTransactionManager(otherDb);

        try {
            const otherExecutor = await transactional(() => Promise.resolve(other.getExecutor()));
            expect(otherExecutor).toBe(otherDb);
        } finally {
            await otherDb.destroy();
        }
    });
});
