import { AbortedTransactionError, type Generated, Kysely, PostgresDialect, sql, type Transaction } from 'kysely';
import { setImmediate as nextMacrotask } from 'node:timers/promises';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it, onTestFinished, vi } from 'vitest';
import {
    ConcurrentNestedTransactionError,
    createTransactionManager,
    TransactionNotAllowedError,
    TransactionNotOpenError,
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
    const { transactional, getExecutor, afterCommit, neverInTransaction } = createTransactionManager(db);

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

    function gatedExecutor(): { release: () => void; executor: () => Promise<Kysely<Database>> } {
        let release: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            release = resolve;
        });
        return { release, executor: () => gate.then(() => getExecutor()) };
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

    describe('NESTED', () => {
        const nested = <T>(fn: () => Promise<T>): Promise<T> => transactional(fn, { propagation: 'NESTED' });

        it('opens a transaction when none is open, which rolls back on a throw', async () => {
            const error = new Error('boom');
            let executor: Kysely<Database> | undefined;

            await expect(
                nested(async () => {
                    executor = getExecutor();
                    await insertItem('a');
                    throw error;
                }),
            ).rejects.toBe(error);

            expect(executor).not.toBe(db);
            expect(await itemNames()).toEqual([]);
        });

        it('rolls back only its own work on a throw, and the outer transaction commits the rest', async () => {
            const error = new Error('inner');

            await transactional(async () => {
                await insertItem('before');
                await expect(
                    nested(async () => {
                        await insertItem('inner');
                        throw error;
                    }),
                ).rejects.toBe(error);
                await insertItem('after');
            });

            expect(await itemNames()).toEqual(['before', 'after']);
        });

        it('keeps the outer transaction usable after the database aborts the nested work', async () => {
            await transactional(async () => {
                await expect(nested(() => sql`select 1 / 0`.execute(getExecutor()))).rejects.toMatchObject({
                    code: '22012',
                });
                await insertItem('after');
            });

            expect(await itemNames()).toEqual(['after']);
        });

        it('releases on return, so its work commits or rolls back with the outer transaction', async () => {
            const error = new Error('outer');

            await transactional(async () => {
                await nested(() => insertItem('committed'));
            });
            await expect(
                transactional(async () => {
                    await nested(() => insertItem('rolled back'));
                    throw error;
                }),
            ).rejects.toBe(error);

            expect(await itemNames()).toEqual(['committed']);
        });

        it('opens its own savepoint inside another nested boundary', async () => {
            const error = new Error('innermost');

            await transactional(async () => {
                await nested(async () => {
                    await insertItem('inner');
                    await expect(
                        nested(async () => {
                            await insertItem('innermost');
                            throw error;
                        }),
                    ).rejects.toBe(error);
                    await insertItem('inner after');
                });
            });

            expect(await itemNames()).toEqual(['inner', 'inner after']);
        });

        it('runs sibling boundaries one after another, each rolling back on its own', async () => {
            const error = new Error('first');

            await transactional(async () => {
                await expect(
                    nested(async () => {
                        await insertItem('first');
                        throw error;
                    }),
                ).rejects.toBe(error);
                await nested(() => insertItem('second'));
                await nested(() => insertItem('third'));
            });

            expect(await itemNames()).toEqual(['second', 'third']);
        });

        it('refuses a sibling started while another is running, and the running one still commits', async () => {
            const second = vi.fn(() => insertItem('second'));

            const results = await transactional(() =>
                Promise.allSettled([nested(() => insertItem('first')), nested(second)]),
            );

            expect(results[0].status).toBe('fulfilled');
            expect(results[1]).toMatchObject({
                status: 'rejected',
                reason: expect.any(ConcurrentNestedTransactionError) as unknown,
            });
            expect(second).not.toHaveBeenCalled();
            expect(await itemNames()).toEqual(['first']);
        });

        it('refuses a sibling that starts after an await while another is still running', async () => {
            const { release, executor } = gatedExecutor();
            const second = vi.fn(() => insertItem('second'));

            const results = await transactional(() =>
                Promise.allSettled([
                    nested(async () => {
                        await executor();
                        await insertItem('first');
                    }),
                    nextMacrotask()
                        .then(() => nested(second))
                        .finally(release),
                ]),
            );

            expect(results[1]).toMatchObject({
                status: 'rejected',
                reason: expect.any(ConcurrentNestedTransactionError) as unknown,
            });
            expect(second).not.toHaveBeenCalled();
            expect(await itemNames()).toEqual(['first']);
        });

        it('runs after-commit work from a released boundary and drops it from a rolled-back one', async () => {
            const ran: string[] = [];

            await transactional(async () => {
                await nested(() => {
                    afterCommit(() => {
                        ran.push('released');
                    });
                    return Promise.resolve();
                });
                await nested(() => {
                    afterCommit(() => {
                        ran.push('rolled back');
                    });
                    return Promise.reject(new Error('inner'));
                }).catch(() => undefined);
            });
            await nextMacrotask();

            expect(ran).toEqual(['released']);
        });

        it('drops after-commit work from a released boundary when an enclosing one rolls back', async () => {
            const work = vi.fn();

            await transactional(async () => {
                await nested(async () => {
                    await nested(() => {
                        afterCommit(work);
                        return Promise.resolve();
                    });
                    throw new Error('outer nested');
                }).catch(() => undefined);
            });
            await nextMacrotask();

            expect(work).not.toHaveBeenCalled();
        });

        it('runs after-commit work scheduled by work a boundary left running after it released', async () => {
            const { release, executor } = gatedExecutor();
            const work = vi.fn();
            let detached: Promise<void> | undefined;

            await transactional(async () => {
                await nested(() => {
                    detached = executor().then(() => {
                        afterCommit(work);
                    });
                    return Promise.resolve();
                });
                release();
                await detached;
            });
            await nextMacrotask();

            expect(work).toHaveBeenCalledOnce();
        });

        it('drops after-commit work scheduled by leftover work when the enclosing boundary rolls back', async () => {
            const { release, executor } = gatedExecutor();
            const work = vi.fn();
            let detached: Promise<void> | undefined;

            await transactional(async () => {
                await nested(async () => {
                    await nested(() => {
                        detached = executor().then(() => {
                            afterCommit(work);
                        });
                        return Promise.resolve();
                    });
                    release();
                    await detached;
                    throw new Error('outer nested');
                }).catch(() => undefined);
            });
            await nextMacrotask();

            expect(work).not.toHaveBeenCalled();
        });

        it('fails and rolls back a boundary that returns while a child it started is still running', async () => {
            const { release, executor } = gatedExecutor();
            let child: Promise<unknown> | undefined;

            const outcome = transactional(async () => {
                await insertItem('outer');
                const parent = nested(async () => {
                    await insertItem('parent');
                    child = nested(executor);
                    return Promise.resolve();
                });
                await expect(parent).rejects.toBeInstanceOf(ConcurrentNestedTransactionError);
                release();
                await child?.catch(() => undefined);
            });

            await expect(outcome).rejects.toBeInstanceOf(AbortedTransactionError);
            expect(await itemNames()).toEqual([]);
        });
    });

    describe('onBegin', () => {
        async function setTenant(trx: Transaction<Database>, tenant: string | undefined): Promise<void> {
            await sql`select set_config('app.tenant', ${tenant ?? ''}, true)`.execute(trx);
        }

        async function currentTenant(executor: Kysely<Database>): Promise<string | null> {
            const result = await sql<{
                tenant: string | null;
            }>`select current_setting('app.tenant', true) as tenant`.execute(executor);
            return result.rows[0]?.tenant ?? null;
        }

        it('runs the manager default once with the opening boundary context, before the first query', async () => {
            const contexts: (string | undefined)[] = [];
            const manager = createTransactionManager(db, {
                onBegin: async (trx, tenant: string | undefined) => {
                    contexts.push(tenant);
                    await setTenant(trx, tenant);
                },
            });

            const tenants = await manager.transactional(
                async () => {
                    const first = await currentTenant(manager.getExecutor());
                    await manager.transactional(() => Promise.resolve(), { context: 'tenant-b' });
                    await manager.transactional(() => Promise.resolve(), {
                        context: 'tenant-c',
                        propagation: 'MANDATORY',
                    });
                    return first;
                },
                { context: 'tenant-a' },
            );

            expect(tenants).toBe('tenant-a');
            expect(contexts).toEqual(['tenant-a']);
        });

        it('runs a boundary hook instead of the manager default', async () => {
            const calls: string[] = [];
            const manager = createTransactionManager(db, {
                onBegin: (_trx, context: string | undefined) => {
                    calls.push(`default ${String(context)}`);
                },
            });

            await manager.transactional(() => Promise.resolve(), {
                context: 'x',
                onBegin: (_trx, context) => {
                    calls.push(`boundary ${String(context)}`);
                },
            });

            expect(calls).toEqual(['boundary x']);
        });

        it('runs again for a REQUIRES_NEW transaction with that boundary context', async () => {
            const manager = createTransactionManager(db, { onBegin: setTenant });
            const tenantNow = (): Promise<string | null> => currentTenant(manager.getExecutor());

            const tenants = await manager.transactional(
                async () => {
                    const inner = await manager.transactional(tenantNow, {
                        propagation: 'REQUIRES_NEW',
                        context: 'inner',
                    });
                    return { outer: await tenantNow(), inner };
                },
                { context: 'outer' },
            );

            expect(tenants).toEqual({ outer: 'outer', inner: 'inner' });
        });

        it('rolls back without running the function and rejects with the hook error when the hook throws', async () => {
            const error = new Error('hook');
            const fn = vi.fn(() => insertItem('fn'));

            await expect(
                transactional(fn, {
                    onBegin: async (trx) => {
                        await trx.insertInto('propagation_items').values({ name: 'hook' }).execute();
                        throw error;
                    },
                }),
            ).rejects.toBe(error);

            expect(fn).not.toHaveBeenCalled();
            expect(await itemNames()).toEqual([]);
        });
    });

    describe('afterCommit', () => {
        it('runs after the caller resumes, in registration order, one at a time, outside any transaction', async () => {
            const events: string[] = [];
            let workExecutor: Kysely<Database> | undefined;
            let finish: () => void = () => undefined;
            const finished = new Promise<void>((resolve) => {
                finish = resolve;
            });

            await transactional(async () => {
                afterCommit(async () => {
                    events.push('first started');
                    await nextMacrotask();
                    events.push('first finished');
                });
                await transactional(() => {
                    afterCommit(() => {
                        events.push('joined');
                        workExecutor = getExecutor();
                        finish();
                    });
                    return Promise.resolve();
                });
                events.push('inner returned');
            });
            events.push('caller resumed');
            await finished;

            expect(events).toEqual(['inner returned', 'caller resumed', 'first started', 'first finished', 'joined']);
            expect(workExecutor).toBe(db);
        });

        it('runs REQUIRES_NEW work after the inner commit, outside the still-open outer transaction, even when it rolls back', async () => {
            const ran: string[] = [];
            const error = new Error('outer');
            let innerWorkExecutor: Kysely<Database> | undefined;

            await expect(
                transactional(async () => {
                    afterCommit(() => {
                        ran.push('outer');
                    });
                    await transactional(
                        () => {
                            afterCommit(() => {
                                ran.push('inner');
                                innerWorkExecutor = getExecutor();
                            });
                            return Promise.resolve();
                        },
                        { propagation: 'REQUIRES_NEW' },
                    );
                    await nextMacrotask();
                    throw error;
                }),
            ).rejects.toBe(error);
            await nextMacrotask();

            expect(ran).toEqual(['inner']);
            expect(innerWorkExecutor).toBe(db);
        });

        it('does not run when the function throws', async () => {
            const work = vi.fn();

            await expect(
                transactional(() => {
                    afterCommit(work);
                    return Promise.reject(new Error('boom'));
                }),
            ).rejects.toThrow('boom');
            await nextMacrotask();

            expect(work).not.toHaveBeenCalled();
        });

        it('does not run when the database rolls back at commit', async () => {
            const work = vi.fn();

            await expect(
                transactional(async () => {
                    afterCommit(work);
                    await sql`select 1 / 0`.execute(getExecutor()).catch(() => undefined);
                }),
            ).rejects.toBeInstanceOf(AbortedTransactionError);
            await nextMacrotask();

            expect(work).not.toHaveBeenCalled();
        });

        it('sends an error to the manager handler, keeps the caller result, and runs later work', async () => {
            const error = new Error('after commit');
            const errors: unknown[] = [];
            const ran: string[] = [];
            const manager = createTransactionManager(db, {
                onAfterCommitError: (e) => {
                    errors.push(e);
                },
            });

            const result = await manager.transactional(() => {
                manager.afterCommit(() => {
                    throw error;
                });
                manager.afterCommit(() => {
                    ran.push('second');
                });
                return Promise.resolve('committed');
            });
            await nextMacrotask();

            expect(result).toBe('committed');
            expect(errors).toEqual([error]);
            expect(ran).toEqual(['second']);
        });

        it('sends an error the async handler rejects with to console.error instead of an unhandled rejection', async () => {
            const handlerError = new Error('handler down');
            const consoleError = vi.spyOn(console, 'error').mockImplementation(() => undefined);
            onTestFinished(() => {
                consoleError.mockRestore();
            });
            const manager = createTransactionManager(db, { onAfterCommitError: () => Promise.reject(handlerError) });

            await manager.transactional(() => {
                manager.afterCommit(() => Promise.reject(new Error('after commit')));
                return Promise.resolve();
            });
            await nextMacrotask();

            expect(consoleError).toHaveBeenCalledWith(handlerError);
        });

        it('sends an error to console.error when the manager sets no handler', async () => {
            const error = new Error('after commit');
            const consoleError = vi.spyOn(console, 'error').mockImplementation(() => undefined);
            onTestFinished(() => {
                consoleError.mockRestore();
            });

            await transactional(() => {
                afterCommit(() => Promise.reject(error));
                return Promise.resolve();
            });
            await nextMacrotask();

            expect(consoleError).toHaveBeenCalledWith(error);
        });

        it('throws when no transaction is open', () => {
            expect(() => {
                afterCommit(() => undefined);
            }).toThrow(TransactionNotOpenError);
        });
    });

    describe('neverInTransaction', () => {
        class RemoteClient {
            readonly #baseUrl = 'https://remote.test';

            fetchUser(id: number): Promise<string> {
                return Promise.resolve(`${this.#baseUrl}/users/${String(id)}`);
            }

            withRetries(): this {
                return this;
            }

            connect(): Promise<this> {
                return Promise.resolve(this);
            }
        }

        async function expectRefused(call: () => unknown, callName: string): Promise<void> {
            await transactional(async () => {
                expect(call).toThrow(expect.objectContaining({ name: 'TransactionNotAllowedError', call: callName }));
                expect(call).toThrow(TransactionNotAllowedError);
                await insertItem('outer');
            });
        }

        it('passes arguments, this, and the result through for a wrapped function outside a transaction', () => {
            const receiver = { factor: 3 };
            const wrapped = neverInTransaction(function scale(this: typeof receiver, value: number): number {
                return value * this.factor;
            });

            expect(wrapped.call(receiver, 2)).toBe(6);
        });

        it('throws without calling a wrapped function inside a transaction, naming the function', async () => {
            const sendEmail = vi.fn(() => 'sent');
            const wrapped = neverInTransaction(Object.defineProperty(sendEmail, 'name', { value: 'sendEmail' }));

            await expectRefused(() => wrapped(), 'sendEmail');
            expect(sendEmail).not.toHaveBeenCalled();
            expect(await itemNames()).toEqual(['outer']);
        });

        it('passes a wrapped method through to the unwrapped object outside a transaction', async () => {
            const client = neverInTransaction(new RemoteClient());

            expect(await client.fetchUser(7)).toBe('https://remote.test/users/7');
        });

        it('passes an explicit this through to a wrapped method outside a transaction', () => {
            const client = neverInTransaction({
                name: 'wrapped',
                label(this: { name: string }) {
                    return this.name;
                },
            });

            expect(client.label.call({ name: 'other' })).toBe('other');
        });

        it('keeps the guard on a client that a wrapped method returns as itself', async () => {
            const client = neverInTransaction(new RemoteClient()).withRetries();

            await expectRefused(() => client.fetchUser(7), 'RemoteClient.fetchUser');
        });

        it('keeps the guard on a client that a wrapped method resolves to', async () => {
            const client = await neverInTransaction(new RemoteClient()).connect();

            await expectRefused(() => client.fetchUser(7), 'RemoteClient.fetchUser');
        });

        it('throws without calling a wrapped method inside a transaction, naming the class and method', async () => {
            const fetchUser = vi.spyOn(RemoteClient.prototype, 'fetchUser');
            onTestFinished(() => {
                fetchUser.mockRestore();
            });
            const client = neverInTransaction(new RemoteClient());

            await expectRefused(() => client.fetchUser(7), 'RemoteClient.fetchUser');
            expect(fetchUser).not.toHaveBeenCalled();
        });

        it('names a plain object method by its key', async () => {
            const client = neverInTransaction({ publish: () => 'published' });

            expect(client.publish()).toBe('published');
            await expectRefused(() => client.publish(), 'publish');
        });

        it('guards both the call and the methods of a callable client', async () => {
            const request = Object.assign(
                function request(): string {
                    return 'request';
                },
                { get: (): string => 'get' },
            );
            const client = neverInTransaction(request);

            await expectRefused(() => client(), 'request');
            await expectRefused(() => client.get(), 'request.get');
        });

        it('lets inherited built-in methods and non-function properties through inside a transaction', async () => {
            const client = neverInTransaction({ region: 'us-east-1', send: () => 'sent' });
            const classClient = neverInTransaction(new RemoteClient());

            const seen = await transactional(() =>
                Promise.resolve([client.region, client.valueOf() === client, classClient.constructor === RemoteClient]),
            );

            expect(seen).toEqual(['us-east-1', true, true]);
        });

        it('ignores a transaction opened by another manager', async () => {
            const otherPool = new pg.Pool({ connectionString: inject('postgresConnectionUri') });
            const otherDb = createDb(otherPool);
            const other = createTransactionManager(otherDb);
            const client = neverInTransaction({ publish: () => 'published' });

            try {
                expect(await other.transactional(() => Promise.resolve(client.publish()))).toBe('published');
            } finally {
                await otherDb.destroy();
            }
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
