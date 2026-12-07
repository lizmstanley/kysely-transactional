import {
    AbortedTransactionError,
    type DatabaseConnection,
    type Driver,
    type Generated,
    Kysely,
    PostgresDialect,
    type PostgresDialectConfig,
    PostgresDriver,
    sql,
} from 'kysely';
import { setImmediate as nextMacrotask } from 'node:timers/promises';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it } from 'vitest';
import { createTransactionManager, TransactionNotOpenError, type TransactionHook } from '../src/index.js';

interface Database {
    hook_items: { id: Generated<number>; name: string };
}

// Records each COMMIT and ROLLBACK once the database has run it, in line with the hooks.
class RecordingDriver extends PostgresDriver {
    readonly #events: string[];

    constructor(config: PostgresDialectConfig, events: string[]) {
        super(config);
        this.#events = events;
    }

    override async commitTransaction(connection: DatabaseConnection): Promise<void> {
        await super.commitTransaction(connection);
        this.#events.push('COMMIT');
    }

    // Kysely types this parameter with a connection class it does not export.
    override async rollbackTransaction(
        connection: Parameters<PostgresDriver['rollbackTransaction']>[0],
    ): Promise<void> {
        await super.rollbackTransaction(connection);
        this.#events.push('ROLLBACK');
    }
}

class RecordingDialect extends PostgresDialect {
    readonly #config: PostgresDialectConfig;
    readonly #events: string[];

    constructor(config: PostgresDialectConfig, events: string[]) {
        super(config);
        this.#config = config;
        this.#events = events;
    }

    override createDriver(): Driver {
        return new RecordingDriver(this.#config, this.#events);
    }
}

describe('transaction hooks', () => {
    const events: string[] = [];
    const pool = new pg.Pool({ connectionString: inject('postgresConnectionUri') });
    const db = new Kysely<Database>({ dialect: new RecordingDialect({ pool }, events) });
    const handledErrors: unknown[] = [];
    const manager = createTransactionManager(db, {
        onBegin: () => {
            events.push('begin');
        },
        onAfterCompletionError: (error) => {
            handledErrors.push(error);
        },
    });
    const { transactional, getExecutor, beforeCommit, afterCommit, afterRollback, afterCompletion } = manager;

    function recordAllHooks(): void {
        beforeCommit(() => {
            events.push('beforeCommit');
        });
        afterCommit(() => {
            events.push('afterCommit');
        });
        afterRollback(() => {
            events.push('afterRollback');
        });
        afterCompletion((outcome) => {
            events.push(`afterCompletion ${outcome}`);
        });
    }

    async function insertItem(name: string): Promise<void> {
        await getExecutor().insertInto('hook_items').values({ name }).execute();
    }

    async function itemNames(): Promise<string[]> {
        const rows = await db.selectFrom('hook_items').select('name').orderBy('id').execute();
        return rows.map((row) => row.name);
    }

    function nested<T>(fn: () => Promise<T>): Promise<T> {
        return transactional(fn, { propagation: 'NESTED' });
    }

    beforeAll(async () => {
        await db.schema
            .createTable('hook_items')
            .addColumn('id', 'serial', (col) => col.primaryKey())
            .addColumn('name', 'text', (col) => col.notNull())
            .execute();
    });

    beforeEach(async () => {
        await db.deleteFrom('hook_items').execute();
        events.length = 0;
        handledErrors.length = 0;
    });

    afterAll(async () => {
        await db.schema.dropTable('hook_items').execute();
        await db.destroy();
    });

    it('runs every hook in order on commit, the after work once the caller resumes', async () => {
        await transactional(() => {
            events.push('body');
            recordAllHooks();
            return Promise.resolve();
        });
        events.push('caller resumed');
        await nextMacrotask();

        expect(events).toEqual([
            'begin',
            'body',
            'beforeCommit',
            'COMMIT',
            'caller resumed',
            'afterCommit',
            'afterCompletion committed',
        ]);
    });

    it('runs every hook in order on rollback, the after work once the caller resumes', async () => {
        await expect(
            transactional(() => {
                events.push('body');
                recordAllHooks();
                return Promise.reject(new Error('body'));
            }),
        ).rejects.toThrow('body');
        events.push('caller resumed');
        await nextMacrotask();

        expect(events).toEqual([
            'begin',
            'body',
            'ROLLBACK',
            'caller resumed',
            'afterRollback',
            'afterCompletion rolledBack',
        ]);
    });

    it('runs after-rollback and after-completion work outside any transaction', async () => {
        const executors: Kysely<Database>[] = [];

        await expect(
            transactional(() => {
                afterRollback(() => {
                    executors.push(getExecutor());
                });
                afterCompletion(() => {
                    executors.push(getExecutor());
                });
                return Promise.reject(new Error('body'));
            }),
        ).rejects.toThrow('body');
        await nextMacrotask();

        expect(executors).toEqual([db, db]);
    });

    describe('beforeCommit', () => {
        it('runs inside the transaction, so its writes commit with it', async () => {
            await transactional(async () => {
                beforeCommit(() => insertItem('before commit'));
                await insertItem('body');
            });

            expect(await itemNames()).toEqual(['body', 'before commit']);
        });

        it('rolls back and rejects with its error when it throws, running the rollback hooks', async () => {
            const error = new Error('before commit');

            await expect(
                transactional(async () => {
                    await insertItem('body');
                    recordAllHooks();
                    beforeCommit(() => {
                        throw error;
                    });
                }),
            ).rejects.toBe(error);
            await nextMacrotask();

            expect(await itemNames()).toEqual([]);
            expect(events).toEqual([
                'begin',
                'beforeCommit',
                'ROLLBACK',
                'afterRollback',
                'afterCompletion rolledBack',
            ]);
        });

        it('runs work that earlier before-commit work registers, in the same pass', async () => {
            await transactional(() => {
                beforeCommit(() => {
                    events.push('first');
                    beforeCommit(() => {
                        events.push('registered by first');
                    });
                });
                beforeCommit(() => {
                    events.push('second');
                });
                return Promise.resolve();
            });

            expect(events).toEqual(['begin', 'first', 'second', 'registered by first', 'COMMIT']);
        });

        it('runs when rollbackFor commits a thrown error, which the boundary still rethrows', async () => {
            const error = new Error('kept');

            await expect(
                transactional(
                    () => {
                        recordAllHooks();
                        return Promise.reject(error);
                    },
                    { rollbackFor: () => false },
                ),
            ).rejects.toBe(error);
            await nextMacrotask();

            expect(events).toEqual(['begin', 'beforeCommit', 'COMMIT', 'afterCommit', 'afterCompletion committed']);
        });
    });

    it('runs the rollback hooks when the database turns the commit into a rollback', async () => {
        await expect(
            transactional(async () => {
                recordAllHooks();
                await sql`select 1 / 0`.execute(getExecutor()).catch(() => undefined);
            }),
        ).rejects.toBeInstanceOf(AbortedTransactionError);
        await nextMacrotask();

        expect(events).toEqual(['begin', 'beforeCommit', 'afterRollback', 'afterCompletion rolledBack']);
    });

    it('fires nothing on a savepoint rollback, drops its before-commit work, and keeps its completion work', async () => {
        await transactional(async () => {
            await nested(() => {
                beforeCommit(() => {
                    events.push('beforeCommit released');
                });
                return Promise.resolve();
            });
            await nested(() => {
                recordAllHooks();
                return Promise.reject(new Error('nested'));
            }).catch(() => {
                events.push('savepoint rolled back');
            });
        });
        await nextMacrotask();

        expect(events).toEqual([
            'begin',
            'savepoint rolled back',
            'beforeCommit released',
            'COMMIT',
            'afterCompletion committed',
        ]);
    });

    it('keeps after-rollback work registered under a savepoint that rolled back, for the transaction rollback', async () => {
        await expect(
            transactional(async () => {
                await nested(() => {
                    afterRollback(() => {
                        events.push('afterRollback');
                    });
                    return Promise.reject(new Error('nested'));
                }).catch(() => undefined);
                throw new Error('outer');
            }),
        ).rejects.toThrow('outer');
        await nextMacrotask();

        expect(events).toEqual(['begin', 'ROLLBACK', 'afterRollback']);
    });

    it('sends after-rollback and after-completion errors to the manager handler and runs later work', async () => {
        const rollbackError = new Error('after rollback');
        const completionError = new Error('after completion');

        await expect(
            transactional(() => {
                afterRollback(() => {
                    throw rollbackError;
                });
                afterCompletion(() => Promise.reject(completionError));
                afterCompletion((outcome) => {
                    events.push(`afterCompletion ${outcome}`);
                });
                return Promise.reject(new Error('body'));
            }),
        ).rejects.toThrow('body');
        await nextMacrotask();

        expect(handledErrors).toEqual([rollbackError, completionError]);
        expect(events).toContain('afterCompletion rolledBack');
    });

    it.each<[TransactionHook, (work: () => void) => void]>([
        ['beforeCommit', beforeCommit],
        ['afterCommit', afterCommit],
        ['afterRollback', afterRollback],
        ['afterCompletion', afterCompletion],
    ])('%s throws naming itself when no transaction is open', (hook, register) => {
        expect(() => {
            register(() => undefined);
        }).toThrow(expect.objectContaining({ name: TransactionNotOpenError.name, hook }));
    });
});
