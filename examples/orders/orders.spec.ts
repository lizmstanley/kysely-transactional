import { readFile } from 'node:fs/promises';
import { setImmediate, setTimeout } from 'node:timers/promises';
import { Kysely, PostgresDialect, sql } from 'kysely';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, inject, it, vi } from 'vitest';
import { TransactionNotAllowedError, TransactionSettingsConflictError } from '../../src/index.js';
import { type Database, db, type OrderStatus, transactional } from './database.js';
import { InvalidOrderError, OutOfStockError, UnknownProductError, UnknownTenantError } from './errors.js';
import {
    type ChargeRequest,
    type ChargeResult,
    type OrderConfirmation,
    type OrderNotifier,
    type OrderRequest,
    OrderService,
    type PaymentGateway,
} from './order-service.js';
import { salesReport } from './sales-report.js';

const databaseName = 'orders_example';
const adminUri = inject('postgresConnectionUri');
const appUri = new URL(adminUri);
appUri.pathname = `/${databaseName}`;
process.env.DATABASE_URL = appUri.href;

class FakePaymentGateway implements PaymentGateway {
    readonly charges: ChargeRequest[] = [];
    readonly decliningCustomers = new Set<string>();

    charge(request: ChargeRequest): Promise<ChargeResult> {
        this.charges.push(request);
        if (this.decliningCustomers.has(request.customerId)) {
            return Promise.resolve({ status: 'declined', reason: 'card declined' });
        }
        return Promise.resolve({ status: 'approved', paymentId: `pay-${request.orderId}` });
    }
}

interface SentConfirmation extends OrderConfirmation {
    readonly statusWhenSent: OrderStatus;
}

// Records each call as it starts, and the order status another connection sees at that moment.
class RecordingNotifier implements OrderNotifier {
    readonly sent: Promise<SentConfirmation>[] = [];

    orderConfirmed(confirmation: OrderConfirmation): Promise<void> {
        const sent = statusOf(confirmation.orderId).then((statusWhenSent) => ({ ...confirmation, statusWhenSent }));
        this.sent.push(sent);
        return sent.then(() => undefined);
    }
}

function connect(connectionString: string): Kysely<Database> {
    return new Kysely<Database>({ dialect: new PostgresDialect({ pool: new pg.Pool({ connectionString, max: 1 }) }) });
}

const admin = connect(adminUri);
// Stands in for another session holding a product's row lock.
const otherSession = connect(appUri.href);

async function statusOf(orderId: string): Promise<OrderStatus> {
    const row = await db.selectFrom('orders').select('status').where('id', '=', orderId).executeTakeFirstOrThrow();
    return row.status;
}

async function stockOf(sku: string): Promise<number> {
    const row = await db.selectFrom('products').select('stock').where('sku', '=', sku).executeTakeFirstOrThrow();
    return row.stock;
}

async function couponUsesLeft(code: string): Promise<number> {
    const row = await db
        .selectFrom('coupons')
        .select('remaining_uses')
        .where('code', '=', code)
        .executeTakeFirstOrThrow();
    return row.remaining_uses;
}

function orderRows(): Promise<{ customer_id: string; status: OrderStatus; discount_cents: number }[]> {
    return db.selectFrom('orders').select(['customer_id', 'status', 'discount_cents']).orderBy('id').execute();
}

async function waitingOnLocks(): Promise<number> {
    const row = await sql<{ count: number }>`
        select count(*)::integer as count from pg_stat_activity
        where datname = ${databaseName} and wait_event_type = 'Lock'
    `.execute(admin);
    return row.rows[0]?.count ?? 0;
}

async function lockProductRow(sku: string): Promise<{ release: () => Promise<void> }> {
    const trx = await otherSession.startTransaction().execute();
    await trx.selectFrom('products').select('id').where('sku', '=', sku).forUpdate().execute();
    return {
        release: async () => {
            await trx.commit().execute();
        },
    };
}

describe('orders example', () => {
    let payments: FakePaymentGateway;
    let notifier: RecordingNotifier;
    let orders: OrderService;

    beforeAll(async () => {
        await sql`create database ${sql.id(databaseName)}`.execute(admin);
        const schema = await readFile(new URL('schema.sql', import.meta.url), 'utf8');
        await sql.raw(schema).execute(db);
    });

    beforeEach(async () => {
        await sql`truncate audit_log, coupon_redemptions, order_lines, orders, coupons, products, tenants restart identity`.execute(
            db,
        );
        await db
            .insertInto('tenants')
            .values([
                { id: 'shop', lock_timeout_ms: 5_000 },
                { id: 'impatient-shop', lock_timeout_ms: 100 },
            ])
            .execute();
        await db
            .insertInto('products')
            .values([
                { tenant_id: 'shop', sku: 'mug', price_cents: 1_200, stock: 5 },
                { tenant_id: 'shop', sku: 'poster', price_cents: 800, stock: 1 },
                { tenant_id: 'impatient-shop', sku: 'sticker', price_cents: 300, stock: 10 },
            ])
            .execute();
        await db
            .insertInto('coupons')
            .values([
                { tenant_id: 'shop', code: 'SAVE10', percent_off: 10, remaining_uses: 5 },
                { tenant_id: 'shop', code: 'USED-UP', percent_off: 50, remaining_uses: 0 },
            ])
            .execute();
        payments = new FakePaymentGateway();
        notifier = new RecordingNotifier();
        orders = new OrderService(payments, notifier);
    });

    afterAll(async () => {
        await otherSession.destroy();
        await db.destroy();
        await sql`drop database ${sql.id(databaseName)}`.execute(admin);
        await admin.destroy();
    });

    it('reserves stock, records the order, charges, and confirms after commit', async () => {
        const result = await orders.placeOrder('shop', {
            customerId: 'ada',
            lines: [
                { sku: 'mug', quantity: 2 },
                { sku: 'poster', quantity: 1 },
            ],
        });

        expect(result).toEqual({ status: 'paid', orderId: '1', totalCents: 3_200 });
        expect(payments.charges).toEqual([{ orderId: '1', customerId: 'ada', amountCents: 3_200 }]);
        expect(await stockOf('mug')).toBe(3);
        expect(await stockOf('poster')).toBe(0);
        expect(await db.selectFrom('orders').select(['status', 'payment_id']).execute()).toEqual([
            { status: 'paid', payment_id: 'pay-1' },
        ]);
        await vi.waitFor(() => {
            expect(notifier.sent).toHaveLength(1);
        });
        expect(await Promise.all(notifier.sent)).toEqual([{ tenantId: 'shop', orderId: '1', statusWhenSent: 'paid' }]);
    });

    it('rolls back every write of a refused order and keeps its audit record', async () => {
        const order = orders.placeOrder('shop', {
            customerId: 'ada',
            lines: [
                { sku: 'mug', quantity: 2 },
                { sku: 'poster', quantity: 2 },
            ],
        });

        await expect(order).rejects.toEqual(new OutOfStockError('poster'));
        expect(await stockOf('mug')).toBe(5);
        expect(await stockOf('poster')).toBe(1);
        expect(await orderRows()).toEqual([]);
        expect(await db.selectFrom('order_lines').select('order_id').execute()).toEqual([]);
        expect(
            await db.selectFrom('audit_log').select(['tenant_id', 'event', 'customer_id', 'detail']).execute(),
        ).toEqual([{ tenant_id: 'shop', event: 'order_refused', customer_id: 'ada', detail: 'poster' }]);
        expect(payments.charges).toEqual([]);
    });

    it('sells the last unit to one of two customers ordering at the same moment', async () => {
        const lock = await lockProductRow('poster');
        const order = (customerId: string): Promise<unknown> =>
            orders.placeOrder('shop', { customerId, lines: [{ sku: 'poster', quantity: 1 }] });
        const results = Promise.allSettled([order('ada'), order('grace')]);
        try {
            // Both orders wait on the lock while inserting their lines, so they reach the stock update together.
            await vi.waitFor(async () => {
                expect(await waitingOnLocks()).toBe(2);
            });
        } finally {
            await lock.release();
        }

        const outcomes = (await results).map((result) => result.status).toSorted();
        expect(outcomes).toEqual(['fulfilled', 'rejected']);
        expect(await stockOf('poster')).toBe(0);
        expect((await orderRows()).map((row) => row.status)).toEqual(['paid']);
        expect(payments.charges).toHaveLength(1);
        expect(await db.selectFrom('audit_log').select('detail').execute()).toEqual([{ detail: 'poster' }]);
    });

    it('applies a coupon and takes one of its uses', async () => {
        const result = await orders.placeOrder('shop', {
            customerId: 'ada',
            lines: [{ sku: 'mug', quantity: 1 }],
            couponCode: 'SAVE10',
        });

        expect(result).toEqual({ status: 'paid', orderId: '1', totalCents: 1_080 });
        expect(payments.charges.map((charge) => charge.amountCents)).toEqual([1_080]);
        expect(await couponUsesLeft('SAVE10')).toBe(4);
        expect(await orderRows()).toEqual([{ customer_id: 'ada', status: 'paid', discount_cents: 120 }]);
    });

    it('places the order at full price when the customer already used the coupon', async () => {
        const request: OrderRequest = { customerId: 'ada', lines: [{ sku: 'mug', quantity: 1 }], couponCode: 'SAVE10' };
        await orders.placeOrder('shop', request);

        const second = await orders.placeOrder('shop', request);

        expect(second).toEqual({ status: 'paid', orderId: '2', totalCents: 1_200 });
        expect(await couponUsesLeft('SAVE10')).toBe(4);
        expect(await db.selectFrom('coupon_redemptions').select('order_id').execute()).toEqual([{ order_id: '1' }]);
        expect(await orderRows()).toEqual([
            { customer_id: 'ada', status: 'paid', discount_cents: 120 },
            { customer_id: 'ada', status: 'paid', discount_cents: 0 },
        ]);
        expect(await stockOf('mug')).toBe(3);
    });

    it.each(['USED-UP', 'NO-SUCH-CODE'])('places the order at full price with coupon %s', async (couponCode) => {
        const result = await orders.placeOrder('shop', {
            customerId: 'ada',
            lines: [{ sku: 'mug', quantity: 1 }],
            couponCode,
        });

        expect(result).toEqual({ status: 'paid', orderId: '1', totalCents: 1_200 });
        expect(await db.selectFrom('coupon_redemptions').select('order_id').execute()).toEqual([]);
    });

    it('releases stock and the coupon use when payment is declined, and sends no confirmation', async () => {
        payments.decliningCustomers.add('ada');

        const result = await orders.placeOrder('shop', {
            customerId: 'ada',
            lines: [{ sku: 'mug', quantity: 2 }],
            couponCode: 'SAVE10',
        });
        await setImmediate();

        expect(result).toEqual({ status: 'payment_failed', orderId: '1', reason: 'card declined' });
        expect(await stockOf('mug')).toBe(5);
        expect(await couponUsesLeft('SAVE10')).toBe(5);
        expect(await db.selectFrom('coupon_redemptions').select('order_id').execute()).toEqual([]);
        expect((await orderRows()).map((row) => row.status)).toEqual(['payment_failed']);
        expect(notifier.sent).toEqual([]);
    });

    it('refuses to charge payment inside a transaction the caller opened', async () => {
        const order = transactional(
            () => orders.placeOrder('shop', { customerId: 'ada', lines: [{ sku: 'mug', quantity: 1 }] }),
            {
                context: 'shop',
            },
        );

        await expect(order).rejects.toEqual(new TransactionNotAllowedError('FakePaymentGateway.charge'));
        await expect(order).rejects.toHaveProperty('call', 'FakePaymentGateway.charge');
        expect(payments.charges).toEqual([]);
        expect(await orderRows()).toEqual([]);
        expect(await stockOf('mug')).toBe(5);
    });

    it("gives up waiting on a locked product after the tenant's lock timeout", async () => {
        const lock = await lockProductRow('sticker');
        try {
            const order = orders.placeOrder('impatient-shop', {
                customerId: 'ada',
                lines: [{ sku: 'sticker', quantity: 1 }],
            });

            await expect(order).rejects.toMatchObject({ code: '55P03' });
        } finally {
            await lock.release();
        }
        expect(await orderRows()).toEqual([]);
        expect(await stockOf('sticker')).toBe(10);
        expect(payments.charges).toEqual([]);
    });

    it('waits on a locked product as long as its own tenant allows', async () => {
        const lock = await lockProductRow('mug');
        const order = orders.placeOrder('shop', { customerId: 'ada', lines: [{ sku: 'mug', quantity: 1 }] });
        try {
            await vi.waitFor(async () => {
                expect(await waitingOnLocks()).toBe(1);
            });
            // Longer than impatient-shop's 100 ms lock timeout.
            await setTimeout(300);
        } finally {
            await lock.release();
        }

        expect(await order).toMatchObject({ status: 'paid' });
        expect(await stockOf('mug')).toBe(4);
    });

    it('refuses an unknown tenant before writing anything', async () => {
        const order = orders.placeOrder('no-such-shop', { customerId: 'ada', lines: [{ sku: 'mug', quantity: 1 }] });

        await expect(order).rejects.toEqual(new UnknownTenantError('no-such-shop'));
        expect(await orderRows()).toEqual([]);
        expect(payments.charges).toEqual([]);
    });

    it("refuses a product from another tenant's catalog", async () => {
        const order = orders.placeOrder('shop', { customerId: 'ada', lines: [{ sku: 'sticker', quantity: 1 }] });

        await expect(order).rejects.toEqual(new UnknownProductError('sticker'));
        expect(await orderRows()).toEqual([]);
        expect(await stockOf('sticker')).toBe(10);
    });

    it.each([
        { reason: 'no-lines', lines: [] },
        { reason: 'bad-quantity', lines: [{ sku: 'mug', quantity: 0 }] },
        { reason: 'bad-quantity', lines: [{ sku: 'mug', quantity: 1.5 }] },
        {
            reason: 'duplicate-sku',
            lines: [
                { sku: 'mug', quantity: 1 },
                { sku: 'mug', quantity: 1 },
            ],
        },
    ] as const)('refuses an order with $reason', async ({ reason, lines }) => {
        const order = orders.placeOrder('shop', { customerId: 'ada', lines });

        await expect(order).rejects.toHaveProperty('reason', reason);
        await expect(order).rejects.toBeInstanceOf(InvalidOrderError);
        expect(await orderRows()).toEqual([]);
    });

    it('reports sales from paid orders only', async () => {
        await orders.placeOrder('shop', {
            customerId: 'ada',
            lines: [{ sku: 'mug', quantity: 2 }],
            couponCode: 'SAVE10',
        });
        await orders.placeOrder('shop', { customerId: 'grace', lines: [{ sku: 'poster', quantity: 1 }] });
        payments.decliningCustomers.add('linus');
        await orders.placeOrder('shop', { customerId: 'linus', lines: [{ sku: 'mug', quantity: 1 }] });
        await orders.placeOrder('impatient-shop', { customerId: 'ada', lines: [{ sku: 'sticker', quantity: 3 }] });

        const report = await salesReport('shop');

        expect(report).toEqual({
            paidOrders: 2,
            revenueCents: 2_160 + 800,
            products: [
                { sku: 'mug', unitsSold: 2, grossCents: 2_400 },
                { sku: 'poster', unitsSold: 1, grossCents: 800 },
            ],
        });
    });

    it.each([
        { setting: 'readOnly', open: { isolationLevel: 'repeatable read' } },
        { setting: 'isolationLevel', open: { readOnly: true } },
    ] as const)('refuses to run the report inside a transaction with another $setting', async ({ setting, open }) => {
        const report = transactional(() => salesReport('shop'), { context: 'shop', ...open });

        await expect(report).rejects.toBeInstanceOf(TransactionSettingsConflictError);
        await expect(report).rejects.toHaveProperty('setting', setting);
    });
});
