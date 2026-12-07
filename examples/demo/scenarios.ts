import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import { TransactionNotAllowedError } from '../../src/index.js';
import { db, type OrderStatus, transactional } from '../orders/database.js';
import { OutOfStockError } from '../orders/errors.js';
import type { OrderLineRequest, OrderService } from '../orders/order-service.js';
import { salesReport } from '../orders/sales-report.js';
import type { DemoNotifier, DemoPaymentGateway } from './outside-services.js';
import { controlStatements, watch } from './watch.js';

const tenantId = 'shop';

export interface Shop {
    readonly orders: OrderService;
    readonly payments: DemoPaymentGateway;
    readonly notifier: DemoNotifier;
}

export interface Scenario {
    readonly title: string;
    readonly story: string;
    /** Runs the scenario, printing what it sends, and throws an `AssertionError` when it does not behave as described. */
    readonly run: (shop: Shop) => Promise<void>;
}

const mug: OrderLineRequest = { sku: 'mug', quantity: 1 };
const twoMugs: OrderLineRequest = { sku: 'mug', quantity: 2 };
const poster: OrderLineRequest = { sku: 'poster', quantity: 1 };
const twoPosters: OrderLineRequest = { sku: 'poster', quantity: 2 };

const savepoint = '"kysely_transactional_1"';

export const scenarios: readonly Scenario[] = [
    {
        title: 'A successful order',
        story: 'Ada buys two mugs with coupon SAVE10. The stock, the order, and the coupon use commit together, with the coupon under a savepoint. The charge runs between transactions, a second transaction marks the order paid, and the confirmation goes out after that commit.',
        run: async ({ orders, notifier }) => {
            const { outcome, statements } = await watch(async () => {
                const result = await orders.placeOrder(tenantId, {
                    customerId: 'ada',
                    lines: [twoMugs],
                    couponCode: 'SAVE10',
                });
                // After-commit work runs on the next turn of the event loop; this lets the confirmation check see it.
                await setImmediate();
                return result;
            });

            assert.deepEqual(valueOf(outcome), { status: 'paid', orderId: '1', totalCents: 2_160 });
            assert.deepEqual(controlStatements(statements), [
                'begin',
                `savepoint ${savepoint}`,
                `release ${savepoint}`,
                'commit',
                'begin',
                'commit',
            ]);
            assert.equal(await stockOf('mug'), 8);
            assert.equal(await couponUsesLeft(), 4);
            assert.deepEqual(notifier.confirmedOrderIds, ['1']);
        },
    },
    {
        title: 'A failed order',
        story: 'Linus buys a mug with coupon SAVE10 and the card is declined. A second transaction returns the stock and the coupon use, and marks the order failed. No confirmation goes out.',
        run: async ({ orders, notifier }) => {
            const { outcome, statements } = await watch(async () => {
                const result = await orders.placeOrder(tenantId, {
                    customerId: 'linus',
                    lines: [mug],
                    couponCode: 'SAVE10',
                });
                // After-commit work runs on the next turn of the event loop; this lets the confirmation check see it.
                await setImmediate();
                return result;
            });

            assert.deepEqual(valueOf(outcome), { status: 'payment_failed', orderId: '2', reason: 'card declined' });
            assert.deepEqual(controlStatements(statements), [
                'begin',
                `savepoint ${savepoint}`,
                `release ${savepoint}`,
                'commit',
                'begin',
                'commit',
            ]);
            assert.equal(await stockOf('mug'), 8);
            assert.equal(await couponUsesLeft(), 4);
            assert.deepEqual(await orderStatuses(), ['paid', 'payment_failed']);
            assert.deepEqual(notifier.confirmedOrderIds, ['1']);
        },
    },
    {
        title: 'An audit record survives a rollback',
        story: "Grace orders a mug and two posters, and only one poster is left. The mug's stock was already taken when the poster runs out, so the order's transaction rolls back. Before it does, the refusal is written to the audit log in a separate transaction, which commits.",
        run: async ({ orders, payments }) => {
            const chargesBefore = payments.chargeCount;

            const { outcome, statements } = await watch(() =>
                orders.placeOrder(tenantId, { customerId: 'grace', lines: [mug, twoPosters] }),
            );

            assert.deepEqual(reasonOf(outcome), new OutOfStockError('poster'));
            assert.deepEqual(controlStatements(statements), ['begin', 'begin', 'commit', 'rollback']);
            assert.equal(await stockOf('mug'), 8);
            assert.equal(await stockOf('poster'), 1);
            assert.deepEqual(await orderStatuses(), ['paid', 'payment_failed']);
            assert.deepEqual(await auditDetails(), ['poster']);
            assert.equal(payments.chargeCount, chargesBefore);
        },
    },
    {
        title: 'An optional step rolls back to a savepoint',
        story: 'Ada uses SAVE10 again. Recording the second use breaks the one-use-per-customer key, and in Postgres a failed statement aborts the whole transaction. Rolling back to the savepoint clears that, and the order goes through at full price.',
        run: async ({ orders }) => {
            const { outcome, statements } = await watch(() =>
                orders.placeOrder(tenantId, { customerId: 'ada', lines: [mug], couponCode: 'SAVE10' }),
            );

            // Order 3, Grace's, took an id from the sequence before it rolled back; sequences do not roll back.
            assert.deepEqual(valueOf(outcome), { status: 'paid', orderId: '4', totalCents: 1_200 });
            assert.deepEqual(controlStatements(statements), [
                'begin',
                `savepoint ${savepoint}`,
                `rollback to ${savepoint}`,
                `release ${savepoint}`,
                'commit',
                'begin',
                'commit',
            ]);
            assert.equal(await couponUsesLeft(), 4);
            assert.equal(await stockOf('mug'), 7);
        },
    },
    {
        title: 'A read-only report',
        story: 'The sales report opens a read-only, repeatable-read transaction, so it cannot write and its two queries see the same orders.',
        run: async () => {
            const { outcome, statements } = await watch(() => salesReport(tenantId));

            assert.deepEqual(valueOf(outcome), {
                paidOrders: 2,
                revenueCents: 2_160 + 1_200,
                products: [{ sku: 'mug', unitsSold: 3, grossCents: 3_600 }],
            });
            assert.deepEqual(controlStatements(statements), [
                'start transaction isolation level repeatable read read only',
                'commit',
            ]);
        },
    },
    {
        title: 'The payment guard refuses a call inside a transaction',
        story: 'A caller wraps placeOrder in its own transaction. The order joins it, and the payment client refuses to charge while a transaction holds a connection and row locks. The error rolls the transaction back.',
        run: async ({ orders, payments }) => {
            const chargesBefore = payments.chargeCount;

            const { outcome, statements } = await watch(() =>
                transactional(() => orders.placeOrder(tenantId, { customerId: 'ada', lines: [mug] }), {
                    context: tenantId,
                }),
            );

            const reason = reasonOf(outcome);
            assert.ok(reason instanceof TransactionNotAllowedError);
            assert.equal(reason.call, 'DemoPaymentGateway.charge');
            assert.deepEqual(controlStatements(statements), ['begin', 'rollback']);
            assert.equal(payments.chargeCount, chargesBefore);
            assert.equal(await stockOf('mug'), 7);
            assert.deepEqual(await orderStatuses(), ['paid', 'payment_failed', 'paid']);
        },
    },
    {
        title: 'Two concurrent orders for the last unit',
        story: 'Ada and Grace order the last poster at the same moment. The stock check is part of the update, so one order takes the poster and the other finds no stock, rolls back, and leaves an audit record.',
        run: async ({ orders }) => {
            const order = (customerId: string): Promise<unknown> =>
                orders.placeOrder(tenantId, { customerId, lines: [poster] });

            const results = await Promise.all([watch(() => order('ada'), 'ada'), watch(() => order('grace'), 'grace')]);

            const placed = results.filter(({ outcome }) => outcome.status === 'fulfilled');
            const refused = results.filter(({ outcome }) => outcome.status === 'rejected');
            assert.equal(placed.length, 1);
            assert.equal(refused.length, 1);
            assert.deepEqual(reasonOf(refused[0]?.outcome), new OutOfStockError('poster'));
            assert.deepEqual(controlStatements(placed[0]?.statements ?? []), ['begin', 'commit', 'begin', 'commit']);
            assert.deepEqual(controlStatements(refused[0]?.statements ?? []), ['begin', 'begin', 'commit', 'rollback']);
            assert.equal(await stockOf('poster'), 0);
            assert.deepEqual(await orderStatuses(), ['paid', 'payment_failed', 'paid', 'paid']);
            assert.deepEqual(await auditDetails(), ['poster', 'poster']);
        },
    },
];

export async function seed(): Promise<void> {
    await db.insertInto('tenants').values({ id: tenantId, lock_timeout_ms: 5_000 }).execute();
    await db
        .insertInto('products')
        .values([
            { tenant_id: tenantId, sku: 'mug', price_cents: 1_200, stock: 10 },
            { tenant_id: tenantId, sku: 'poster', price_cents: 800, stock: 1 },
        ])
        .execute();
    await db
        .insertInto('coupons')
        .values({ tenant_id: tenantId, code: 'SAVE10', percent_off: 10, remaining_uses: 5 })
        .execute();
}

function valueOf<T>(outcome: PromiseSettledResult<T>): T {
    if (outcome.status === 'rejected') throw outcome.reason;
    return outcome.value;
}

function reasonOf(outcome: PromiseSettledResult<unknown> | undefined): unknown {
    if (outcome?.status !== 'rejected') throw new assert.AssertionError({ message: 'expected the call to fail' });
    return outcome.reason;
}

async function stockOf(sku: string): Promise<number> {
    const row = await db.selectFrom('products').select('stock').where('sku', '=', sku).executeTakeFirstOrThrow();
    return row.stock;
}

async function couponUsesLeft(): Promise<number> {
    const row = await db
        .selectFrom('coupons')
        .select('remaining_uses')
        .where('code', '=', 'SAVE10')
        .executeTakeFirstOrThrow();
    return row.remaining_uses;
}

async function orderStatuses(): Promise<OrderStatus[]> {
    const rows = await db.selectFrom('orders').select('status').orderBy('id').execute();
    return rows.map((row) => row.status);
}

async function auditDetails(): Promise<string[]> {
    const rows = await db.selectFrom('audit_log').select('detail').orderBy('id').execute();
    return rows.map((row) => row.detail);
}
