import { sql, type Generated, type Kysely } from 'kysely';
// In an application: from 'kysely-transactional'.
import { createTransactionManager } from '../../src/index.js';

export interface Database {
    notes: { id: Generated<number>; tenant_id: Generated<string>; body: string };
}

export class MissingTenantError extends Error {
    override name = 'MissingTenantError';

    constructor() {
        super('rls example: a transaction needs a tenant');
    }
}

export class TenantAlreadySetError extends Error {
    override name = 'TenantAlreadySetError';

    constructor() {
        super('rls example: a transaction keeps the tenant it opened with');
    }
}

/**
 * Creates the table, its tenant policy, and a role that can use it. Run as the table owner.
 * The application must connect as `appRole`: Postgres skips row-level security for superusers and
 * roles with `BYPASSRLS`, and for the table owner unless the table has `FORCE ROW LEVEL SECURITY`.
 */
export async function createSchema(owner: Kysely<Database>, appRole: string, appPassword: string): Promise<void> {
    await sql`create role ${sql.id(appRole)} login password ${sql.lit(appPassword)}`.execute(owner);
    // A transaction-local setting reads as '' after the transaction ends, not as missing. nullif turns both
    // into null, so the policy matches no row and refuses every insert outside a tenant's transaction.
    await sql`
        create table notes (
            id bigint generated always as identity primary key,
            tenant_id text not null default nullif(current_setting('app.tenant_id', true), ''),
            body text not null
        )
    `.execute(owner);
    await sql`alter table notes enable row level security`.execute(owner);
    await sql`
        create policy tenant_isolation on notes
            using (tenant_id = nullif(current_setting('app.tenant_id', true), ''))
            with check (tenant_id = nullif(current_setting('app.tenant_id', true), ''))
    `.execute(owner);
    await sql`create index notes_tenant_id_idx on notes (tenant_id, id)`.execute(owner);
    await sql`grant select, insert on notes to ${sql.id(appRole)}`.execute(owner);
}

export interface NotesApp {
    /**
     * Runs `fn` in a transaction scoped to `tenantId`. Calls inside it join that transaction.
     * @throws {TenantAlreadySetError} inside an open transaction, which already has its tenant.
     */
    withTenant: <T>(tenantId: string, fn: () => Promise<T>) => Promise<T>;
    addNote: (body: string) => Promise<void>;
    /** @returns the current tenant's notes, oldest first. */
    listNotes: () => Promise<string[]>;
}

/** @param db connected as the application role from {@link createSchema}. */
export function createNotesApp(db: Kysely<Database>): NotesApp {
    const { transactional, getExecutor } = createTransactionManager<Database, string>(db, {
        // Runs once per transaction, so every query in it sees the tenant. SET LOCAL takes no bind
        // parameters; set_config with is_local true does the same and takes one.
        onBegin: async (trx, tenantId) => {
            if (tenantId === undefined || tenantId === '') throw new MissingTenantError();
            await sql`select set_config('app.tenant_id', ${tenantId}, true)`.execute(trx);
        },
    });

    return {
        // A joining boundary ignores its context, so a second tenant would silently run as the first.
        withTenant: (tenantId, fn) => {
            if (getExecutor() !== db) return Promise.reject(new TenantAlreadySetError());
            return transactional(fn, { context: tenantId });
        },

        addNote: (body) =>
            transactional(async () => {
                await getExecutor().insertInto('notes').values({ body }).execute();
            }),

        listNotes: () =>
            transactional(async () => {
                const rows = await getExecutor().selectFrom('notes').select('body').orderBy('id').execute();
                return rows.map((row) => row.body);
            }),
    };
}
