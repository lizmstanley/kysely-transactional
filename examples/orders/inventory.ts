import { getExecutor, Transactional } from './database.js';
import { OutOfStockError } from './errors.js';

export interface StockLine {
    readonly productId: string;
    readonly sku: string;
    readonly quantity: number;
}

// Stock changes only inside an order's transaction, so a refusal rolls back what earlier lines took.
export class Inventory {
    /** @throws {OutOfStockError} for the first line, by product id, with too little stock. */
    @Transactional({ propagation: 'MANDATORY' })
    async reserve(lines: readonly StockLine[]): Promise<void> {
        for (const line of lines.toSorted(byProductId)) {
            // The stock check is in the update, so an order that took the last unit first makes it match no row.
            const result = await getExecutor()
                .updateTable('products')
                .set((eb) => ({ stock: eb('stock', '-', line.quantity) }))
                .where('id', '=', line.productId)
                .where('stock', '>=', line.quantity)
                .executeTakeFirst();
            if (result.numUpdatedRows === 0n) throw new OutOfStockError(line.sku);
        }
    }

    /** Returns the order's quantities to stock. */
    @Transactional({ propagation: 'MANDATORY' })
    async release(orderId: string): Promise<void> {
        const lines = await getExecutor()
            .selectFrom('order_lines')
            .select(['product_id', 'quantity'])
            .where('order_id', '=', orderId)
            .orderBy('product_id')
            .execute();
        for (const line of lines) {
            await getExecutor()
                .updateTable('products')
                .set((eb) => ({ stock: eb('stock', '+', line.quantity) }))
                .where('id', '=', line.product_id)
                .execute();
        }
    }
}

// Every path that changes stock locks products in id order, so two orders cannot deadlock.
function byProductId(a: StockLine, b: StockLine): number {
    return BigInt(a.productId) < BigInt(b.productId) ? -1 : 1;
}
