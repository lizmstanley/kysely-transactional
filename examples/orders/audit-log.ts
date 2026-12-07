import { getExecutor, transactional } from './database.js';

export interface RefusedOrder {
    readonly customerId: string;
    readonly detail: string;
}

/** Writes in a transaction of its own, so the record stays when the caller's transaction rolls back. */
export function recordRefusedOrder(tenantId: string, refusal: RefusedOrder): Promise<void> {
    return transactional(
        async () => {
            await getExecutor()
                .insertInto('audit_log')
                .values({
                    tenant_id: tenantId,
                    event: 'order_refused',
                    customer_id: refusal.customerId,
                    detail: refusal.detail,
                })
                .execute();
        },
        // A new transaction runs the begin hook again, with its own context.
        { propagation: 'REQUIRES_NEW', context: tenantId },
    );
}
