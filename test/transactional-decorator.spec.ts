import { type Generated, Kysely, PostgresDialect } from 'kysely';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, expectTypeOf, inject, it } from 'vitest';
import { createTransactionManager, TransactionRequiredError } from '../src/index.js';

interface Database {
    decorator_items: { id: Generated<number>; name: string };
}

describe('Transactional decorator', () => {
    const db = new Kysely<Database>({
        dialect: new PostgresDialect({ pool: new pg.Pool({ connectionString: inject('postgresConnectionUri') }) }),
    });
    const { transactional, Transactional, getExecutor } = createTransactionManager(db);

    async function itemNames(): Promise<string[]> {
        const rows = await db.selectFrom('decorator_items').select('name').orderBy('id').execute();
        return rows.map((row) => row.name);
    }

    class ItemService {
        readonly prefix: string;

        constructor(prefix: string) {
            this.prefix = prefix;
        }

        @Transactional()
        async addAndList(name: string): Promise<string[]> {
            await this.insert(name);
            return itemNames();
        }

        @Transactional()
        async addThenFail(name: string, error: Error): Promise<void> {
            await this.insert(name);
            throw error;
        }

        @Transactional({ propagation: 'REQUIRES_NEW' })
        async addInNewTransaction(name: string): Promise<void> {
            await this.insert(name);
        }

        @Transactional({ propagation: 'MANDATORY' })
        async addInOpenTransaction(name: string): Promise<void> {
            await this.insert(name);
        }

        @Transactional()
        async addAndReturn<T>(name: string, value: T): Promise<T> {
            await this.insert(name);
            return value;
        }

        private async insert(name: string): Promise<void> {
            await getExecutor()
                .insertInto('decorator_items')
                .values({ name: `${this.prefix}${name}` })
                .execute();
        }
    }

    const service = new ItemService('svc-');

    beforeAll(async () => {
        await db.schema
            .createTable('decorator_items')
            .addColumn('id', 'serial', (col) => col.primaryKey())
            .addColumn('name', 'text', (col) => col.notNull())
            .execute();
    });

    beforeEach(async () => {
        await db.deleteFrom('decorator_items').execute();
    });

    afterAll(async () => {
        await db.schema.dropTable('decorator_items').execute();
        await db.destroy();
    });

    it('keeps the method parameter and return types', () => {
        expectTypeOf<ItemService['addAndList']>().parameters.toEqualTypeOf<[name: string]>();
        expectTypeOf<ItemService['addAndList']>().returns.toEqualTypeOf<Promise<string[]>>();
    });

    it('keeps the type parameters of a generic method', () => {
        expectTypeOf<ReturnType<typeof service.addAndReturn<number>>>().toEqualTypeOf<Promise<number>>();
    });

    it('runs a default method in its own transaction, with its arguments and this, and commits on return', async () => {
        const namesSeenDuringTransaction = await service.addAndList('a');

        expect(namesSeenDuringTransaction).toEqual([]);
        expect(await itemNames()).toEqual(['svc-a']);
    });

    it('joins the open transaction by default, so an outer throw rolls back the method work', async () => {
        const error = new Error('outer');

        await expect(
            transactional(async () => {
                await service.addAndList('inner');
                throw error;
            }),
        ).rejects.toBe(error);
        expect(await itemNames()).toEqual([]);
    });

    it('rolls back and rethrows the original error when the method throws', async () => {
        const error = new Error('boom');

        await expect(service.addThenFail('a', error)).rejects.toBe(error);
        expect(await itemNames()).toEqual([]);
    });

    it('commits a REQUIRES_NEW method independently when the outer transaction rolls back', async () => {
        const error = new Error('outer');

        await expect(
            transactional(async () => {
                await service.addAndList('outer');
                await service.addInNewTransaction('inner');
                throw error;
            }),
        ).rejects.toBe(error);
        expect(await itemNames()).toEqual(['svc-inner']);
    });

    it('applies the given propagation rule, so a MANDATORY method throws with no open transaction', async () => {
        await expect(service.addInOpenTransaction('a')).rejects.toBeInstanceOf(TransactionRequiredError);
        expect(await itemNames()).toEqual([]);
    });

    // Checked by typecheck, not at run time: the build fails if the decorator accepts this method.
    it('refuses a method that does not return a promise', () => {
        class SyncService {
            // @ts-expect-error a synchronous method cannot keep its return type inside an async boundary
            @Transactional()
            count(): number {
                return 1;
            }
        }

        expect(SyncService).toBeTypeOf('function');
    });
});
