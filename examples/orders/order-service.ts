import { recordRefusedOrder } from './audit-log.js';
import { Coupons, type Redemption } from './coupons.js';
import { afterCommit, getExecutor, neverInTransaction, transactional } from './database.js';
import {
    CouponAlreadyUsedError,
    CouponUnavailableError,
    InvalidOrderError,
    OutOfStockError,
    UnknownProductError,
} from './errors.js';
import { Inventory, type StockLine } from './inventory.js';

export interface ChargeRequest {
    readonly orderId: string;
    readonly customerId: string;
    readonly amountCents: number;
}

export type ChargeResult =
    | { readonly status: 'approved'; readonly paymentId: string }
    | { readonly status: 'declined'; readonly reason: string };

/** A client for an outside payment service. */
export interface PaymentGateway {
    charge: (request: ChargeRequest) => Promise<ChargeResult>;
}

export interface OrderConfirmation {
    readonly tenantId: string;
    readonly orderId: string;
}

/** Sends a customer their order confirmation through an outside service. */
export interface OrderNotifier {
    orderConfirmed: (confirmation: OrderConfirmation) => Promise<void>;
}

export interface OrderLineRequest {
    readonly sku: string;
    readonly quantity: number;
}

export interface OrderRequest {
    readonly customerId: string;
    readonly lines: readonly OrderLineRequest[];
    readonly couponCode?: string;
}

export type OrderResult =
    | { readonly status: 'paid'; readonly orderId: string; readonly totalCents: number }
    | { readonly status: 'payment_failed'; readonly orderId: string; readonly reason: string };

interface PricedLine extends StockLine {
    readonly priceCents: number;
}

interface PendingOrder {
    readonly orderId: string;
    readonly totalCents: number;
}

export class OrderService {
    readonly #payments: PaymentGateway;
    readonly #notifier: OrderNotifier;
    readonly #inventory = new Inventory();
    readonly #coupons = new Coupons();

    // Each call holds no connection or row lock while it waits on the outside service.
    constructor(payments: PaymentGateway, notifier: OrderNotifier) {
        this.#payments = neverInTransaction(payments);
        this.#notifier = neverInTransaction(notifier);
    }

    /**
     * Reserves stock and records the order in one transaction, charges payment outside any transaction,
     * then confirms the order or releases its stock and coupon in a second transaction. A coupon that
     * cannot apply leaves the order at full price.
     * @throws {InvalidOrderError} for an empty order, a quantity that is not a positive integer, or a repeated SKU.
     * @throws {UnknownTenantError} or {UnknownProductError}, before anything is written.
     * @throws {OutOfStockError} after recording the refusal in the audit log; nothing else is written.
     * @throws {TransactionNotAllowedError} when called inside an open transaction, before the charge. The
     * reservation joined that transaction, so a caller that catches the error and commits keeps an unpaid order.
     * A throw from the payment gateway leaves the order pending with its stock reserved, since the charge
     * may have gone through.
     */
    async placeOrder(tenantId: string, request: OrderRequest): Promise<OrderResult> {
        assertValidOrder(request);
        const { orderId, totalCents } = await this.#reserve(tenantId, request);
        const charge = await this.#payments.charge({
            orderId,
            customerId: request.customerId,
            amountCents: totalCents,
        });
        if (charge.status === 'declined') {
            await this.#cancel(tenantId, orderId);
            return { status: 'payment_failed', orderId, reason: charge.reason };
        }
        await this.#confirm(tenantId, orderId, charge.paymentId);
        return { status: 'paid', orderId, totalCents };
    }

    #reserve(tenantId: string, request: OrderRequest): Promise<PendingOrder> {
        return transactional(
            async () => {
                const lines = await priceLines(tenantId, request.lines);
                const subtotalCents = lines.reduce((sum, line) => sum + line.priceCents * line.quantity, 0);
                const orderId = await insertOrder(tenantId, request.customerId, subtotalCents, lines);
                await this.#reserveStock(tenantId, request.customerId, lines);
                const discountCents =
                    request.couponCode === undefined
                        ? 0
                        : await this.#discount({
                              tenantId,
                              code: request.couponCode,
                              customerId: request.customerId,
                              orderId,
                              subtotalCents,
                          });
                return { orderId, totalCents: subtotalCents - discountCents };
            },
            { context: tenantId },
        );
    }

    async #reserveStock(tenantId: string, customerId: string, lines: readonly PricedLine[]): Promise<void> {
        try {
            await this.#inventory.reserve(lines);
        } catch (error) {
            if (error instanceof OutOfStockError) await recordRefusedOrder(tenantId, { customerId, detail: error.sku });
            throw error;
        }
    }

    async #discount(redemption: Redemption): Promise<number> {
        try {
            return await this.#coupons.redeem(redemption);
        } catch (error) {
            if (error instanceof CouponUnavailableError || error instanceof CouponAlreadyUsedError) return 0;
            throw error;
        }
    }

    #confirm(tenantId: string, orderId: string, paymentId: string): Promise<void> {
        return transactional(
            async () => {
                await getExecutor()
                    .updateTable('orders')
                    .set({ status: 'paid', payment_id: paymentId })
                    .where('id', '=', orderId)
                    .execute();
                afterCommit(() => this.#notifier.orderConfirmed({ tenantId, orderId }));
            },
            { context: tenantId },
        );
    }

    #cancel(tenantId: string, orderId: string): Promise<void> {
        return transactional(
            async () => {
                await this.#inventory.release(orderId);
                await this.#coupons.release(orderId);
                await getExecutor()
                    .updateTable('orders')
                    .set({ status: 'payment_failed' })
                    .where('id', '=', orderId)
                    .execute();
            },
            { context: tenantId },
        );
    }
}

function assertValidOrder({ lines }: OrderRequest): void {
    if (lines.length === 0) throw new InvalidOrderError('no-lines');
    if (lines.some((line) => !Number.isInteger(line.quantity) || line.quantity < 1)) {
        throw new InvalidOrderError('bad-quantity');
    }
    if (new Set(lines.map((line) => line.sku)).size !== lines.length) throw new InvalidOrderError('duplicate-sku');
}

async function priceLines(tenantId: string, lines: readonly OrderLineRequest[]): Promise<PricedLine[]> {
    const products = await getExecutor()
        .selectFrom('products')
        .select(['id', 'sku', 'price_cents'])
        .where('tenant_id', '=', tenantId)
        .where(
            'sku',
            'in',
            lines.map((line) => line.sku),
        )
        .execute();
    const productsBySku = new Map(products.map((product) => [product.sku, product]));
    return lines.map((line) => {
        const product = productsBySku.get(line.sku);
        if (product === undefined) throw new UnknownProductError(line.sku);
        return { productId: product.id, sku: line.sku, quantity: line.quantity, priceCents: product.price_cents };
    });
}

async function insertOrder(
    tenantId: string,
    customerId: string,
    subtotalCents: number,
    lines: readonly PricedLine[],
): Promise<string> {
    const { id } = await getExecutor()
        .insertInto('orders')
        .values({ tenant_id: tenantId, customer_id: customerId, status: 'pending', subtotal_cents: subtotalCents })
        .returning('id')
        .executeTakeFirstOrThrow();
    await getExecutor()
        .insertInto('order_lines')
        .values(
            lines.map((line) => ({
                order_id: id,
                product_id: line.productId,
                quantity: line.quantity,
                price_cents: line.priceCents,
            })),
        )
        .execute();
    return id;
}
