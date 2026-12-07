import { channel } from 'node:diagnostics_channel';
import { type Generated, Kysely, type LogEvent, PostgresDialect, sql, type Transaction } from 'kysely';
import pg from 'pg';
// In an application: from 'kysely-transactional'.
import { createTransactionManager } from '../../src/index.js';
import { MissingDatabaseUrlError, MissingTenantError, UnknownTenantError } from './errors.js';

export type OrderStatus = 'pending' | 'paid' | 'payment_failed';

export interface Database {
    tenants: { id: string; lock_timeout_ms: number };
    products: { id: Generated<string>; tenant_id: string; sku: string; price_cents: number; stock: number };
    orders: {
        id: Generated<string>;
        tenant_id: string;
        customer_id: string;
        status: OrderStatus;
        subtotal_cents: number;
        discount_cents: Generated<number>;
        payment_id: string | null;
        created_at: Generated<Date>;
    };
    order_lines: { order_id: string; product_id: string; quantity: number; price_cents: number };
    coupons: { tenant_id: string; code: string; percent_off: number; remaining_uses: number };
    coupon_redemptions: { tenant_id: string; code: string; customer_id: string; order_id: string };
    audit_log: {
        id: Generated<string>;
        tenant_id: string;
        event: 'order_refused';
        customer_id: string;
        detail: string;
        created_at: Generated<Date>;
    };
}

const queries = channel('kysely-transactional:orders-example:query');

export const db = new Kysely<Database>({
    dialect: new PostgresDialect({
        // Created on the first query, so importing this module opens no connection.
        pool: () =>
            Promise.resolve(new pg.Pool({ connectionString: databaseUrl(), max: 10, connectionTimeoutMillis: 5_000 })),
    }),
    log: (event) => {
        queries.publish(event);
    },
});

/** Calls `listener` with each statement `db` sends or fails to send, transaction control statements included. */
export function subscribeToQueries(listener: (event: LogEvent) => void): void {
    // Only the log option above publishes to this channel.
    queries.subscribe((message) => {
        listener(message as LogEvent);
    });
}

export const { transactional, Transactional, getExecutor, afterCommit, neverInTransaction } = createTransactionManager<
    Database,
    string
>(db, { onBegin: applyTenantSettings });

// Postgres waits for a row lock without limit by default. Each tenant sets how long its orders may wait.
async function applyTenantSettings(trx: Transaction<Database>, tenantId: string | undefined): Promise<void> {
    if (tenantId === undefined) throw new MissingTenantError();
    const tenant = await trx
        .selectFrom('tenants')
        .select('lock_timeout_ms')
        .where('id', '=', tenantId)
        .executeTakeFirst();
    if (tenant === undefined) throw new UnknownTenantError(tenantId);
    await sql`select set_config('lock_timeout', ${String(tenant.lock_timeout_ms)}, true)`.execute(trx);
}

function databaseUrl(): string {
    const url = process.env.DATABASE_URL;
    if (url === undefined || url === '') throw new MissingDatabaseUrlError();
    return url;
}
