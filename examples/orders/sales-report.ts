import { sql } from 'kysely';
import { getExecutor, transactional } from './database.js';

export interface ProductSales {
    readonly sku: string;
    readonly unitsSold: number;
    readonly grossCents: number;
}

export interface SalesReport {
    readonly paidOrders: number;
    readonly revenueCents: number;
    readonly products: readonly ProductSales[];
}

/**
 * Sales from paid orders. Read only, so the report cannot write; repeatable read, so both of its
 * queries see the same orders.
 * @throws {TransactionSettingsConflictError} inside an open transaction that is not read-only repeatable read.
 */
export function salesReport(tenantId: string): Promise<SalesReport> {
    return transactional(
        async () => {
            const totals = await orderTotals(tenantId);
            const products = await productSales(tenantId);
            return { ...totals, products };
        },
        { context: tenantId, readOnly: true, isolationLevel: 'repeatable read' },
    );
}

// pg returns bigint sums as strings.
async function orderTotals(tenantId: string): Promise<Omit<SalesReport, 'products'>> {
    const row = await getExecutor()
        .selectFrom('orders')
        .select([
            sql<string>`count(*)`.as('paid_orders'),
            sql<string>`coalesce(sum(subtotal_cents - discount_cents), 0)`.as('revenue_cents'),
        ])
        .where('tenant_id', '=', tenantId)
        .where('status', '=', 'paid')
        .executeTakeFirstOrThrow();
    return { paidOrders: Number(row.paid_orders), revenueCents: Number(row.revenue_cents) };
}

async function productSales(tenantId: string): Promise<ProductSales[]> {
    const rows = await getExecutor()
        .selectFrom('order_lines')
        .innerJoin('orders', 'orders.id', 'order_lines.order_id')
        .innerJoin('products', 'products.id', 'order_lines.product_id')
        .select([
            'products.sku',
            sql<string>`sum(order_lines.quantity)`.as('units_sold'),
            sql<string>`sum(order_lines.quantity * order_lines.price_cents)`.as('gross_cents'),
        ])
        .where('orders.tenant_id', '=', tenantId)
        .where('orders.status', '=', 'paid')
        .groupBy('products.sku')
        .orderBy('products.sku')
        .execute();
    return rows.map((row) => ({
        sku: row.sku,
        unitsSold: Number(row.units_sold),
        grossCents: Number(row.gross_cents),
    }));
}
