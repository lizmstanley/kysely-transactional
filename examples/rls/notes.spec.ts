import { Kysely, PostgresDialect, sql } from 'kysely';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it } from 'vitest';
import { createNotesApp, createSchema, type Database, MissingTenantError, TenantAlreadySetError } from './notes.js';

const appRole = 'rls_example_app';
const appPassword = 'rls_example_password';

function connect<DB>(connectionString: string, max: number): Kysely<DB> {
    return new Kysely<DB>({ dialect: new PostgresDialect({ pool: new pg.Pool({ connectionString, max }) }) });
}

describe('row-level security example', () => {
    const ownerUri = inject('postgresConnectionUri');
    const owner = connect<Database>(ownerUri, 2);
    const appUri = new URL(ownerUri);
    appUri.username = appRole;
    appUri.password = appPassword;
    // One connection, so every transaction reuses the session the previous one set a tenant on.
    const db = connect<Database>(appUri.href, 1);
    const { withTenant, addNote, listNotes } = createNotesApp(db);

    beforeAll(async () => {
        await createSchema(owner, appRole, appPassword);
    });

    beforeEach(async () => {
        await owner.deleteFrom('notes').execute();
    });

    afterAll(async () => {
        await db.destroy();
        await sql`drop table notes`.execute(owner);
        await sql`drop role ${sql.id(appRole)}`.execute(owner);
        await owner.destroy();
    });

    it('shows each tenant only its own rows', async () => {
        await withTenant('tenant-a', async () => {
            await addNote('a1');
            await addNote('a2');
        });
        await withTenant('tenant-b', () => addNote('b1'));

        const tenantA = await withTenant('tenant-a', listNotes);
        const tenantB = await withTenant('tenant-b', listNotes);
        const allRows = await owner.selectFrom('notes').select(['tenant_id', 'body']).orderBy('id').execute();

        expect(tenantA).toEqual(['a1', 'a2']);
        expect(tenantB).toEqual(['b1']);
        expect(allRows).toEqual([
            { tenant_id: 'tenant-a', body: 'a1' },
            { tenant_id: 'tenant-a', body: 'a2' },
            { tenant_id: 'tenant-b', body: 'b1' },
        ]);
    });

    it('keeps the tenant out of the pooled connection after the transaction ends', async () => {
        await withTenant('tenant-a', () => addNote('a1'));

        const outsideTransaction = await db.selectFrom('notes').select('body').execute();

        expect(outsideTransaction).toEqual([]);
    });

    it('refuses an insert outside a transaction after the session held a tenant', async () => {
        await withTenant('tenant-a', () => addNote('a1'));

        await expect(db.insertInto('notes').values({ body: 'orphan' }).execute()).rejects.toMatchObject({
            code: '42501',
        });
        const allRows = await owner.selectFrom('notes').select('body').execute();
        expect(allRows).toEqual([{ body: 'a1' }]);
    });

    it('refuses a transaction with no tenant or an empty one', async () => {
        await expect(listNotes()).rejects.toBeInstanceOf(MissingTenantError);
        await expect(withTenant('', listNotes)).rejects.toBeInstanceOf(MissingTenantError);
    });

    it('refuses a second tenant inside an open transaction', async () => {
        const nested = withTenant('tenant-a', () => withTenant('tenant-b', () => addNote('b1')));

        await expect(nested).rejects.toBeInstanceOf(TenantAlreadySetError);
        expect(await owner.selectFrom('notes').select('body').execute()).toEqual([]);
    });
});
