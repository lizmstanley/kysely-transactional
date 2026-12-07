import pg from 'pg';
import { getExecutor, Transactional } from './database.js';
import { CouponAlreadyUsedError, CouponUnavailableError } from './errors.js';

export interface Redemption {
    readonly tenantId: string;
    readonly code: string;
    readonly customerId: string;
    readonly orderId: string;
    readonly subtotalCents: number;
}

export class Coupons {
    /**
     * Takes one use of the coupon for the order and writes the discount to it. Runs under a savepoint,
     * so a refusal undoes its writes and leaves the order's transaction usable.
     * @returns the discount in cents.
     * @throws {CouponUnavailableError} when the coupon is unknown or has no uses left.
     * @throws {CouponAlreadyUsedError} when the customer already redeemed it.
     */
    @Transactional({ propagation: 'NESTED' })
    async redeem(redemption: Redemption): Promise<number> {
        const { tenantId, code, orderId, subtotalCents } = redemption;
        const coupon = await getExecutor()
            .updateTable('coupons')
            .set((eb) => ({ remaining_uses: eb('remaining_uses', '-', 1) }))
            .where('tenant_id', '=', tenantId)
            .where('code', '=', code)
            .where('remaining_uses', '>', 0)
            .returning('percent_off')
            .executeTakeFirst();
        if (coupon === undefined) throw new CouponUnavailableError(code);
        await recordRedemption(redemption);
        const discountCents = Math.floor((subtotalCents * coupon.percent_off) / 100);
        await getExecutor()
            .updateTable('orders')
            .set({ discount_cents: discountCents })
            .where('id', '=', orderId)
            .execute();
        return discountCents;
    }

    /** Gives back the use the order took, if it took one. */
    @Transactional({ propagation: 'MANDATORY' })
    async release(orderId: string): Promise<void> {
        const redemption = await getExecutor()
            .deleteFrom('coupon_redemptions')
            .where('order_id', '=', orderId)
            .returning(['tenant_id', 'code'])
            .executeTakeFirst();
        if (redemption === undefined) return;
        await getExecutor()
            .updateTable('coupons')
            .set((eb) => ({ remaining_uses: eb('remaining_uses', '+', 1) }))
            .where('tenant_id', '=', redemption.tenant_id)
            .where('code', '=', redemption.code)
            .execute();
    }
}

// A failed insert aborts the whole transaction in Postgres. The throw rolls back to redeem's savepoint, which clears it.
async function recordRedemption({ tenantId, code, customerId, orderId }: Redemption): Promise<void> {
    try {
        await getExecutor()
            .insertInto('coupon_redemptions')
            .values({ tenant_id: tenantId, code, customer_id: customerId, order_id: orderId })
            .execute();
    } catch (error) {
        if (isUniqueViolation(error, 'coupon_redemptions_pkey')) {
            throw new CouponAlreadyUsedError(code, { cause: error });
        }
        throw error;
    }
}

function isUniqueViolation(error: unknown, constraint: string): boolean {
    return error instanceof pg.DatabaseError && error.code === '23505' && error.constraint === constraint;
}
