export class MissingDatabaseUrlError extends Error {
    override name = 'MissingDatabaseUrlError';

    constructor() {
        super('orders example: DATABASE_URL is not set');
    }
}

export class MissingTenantError extends Error {
    override name = 'MissingTenantError';

    constructor() {
        super('orders example: a transaction needs a tenant');
    }
}

export class UnknownTenantError extends Error {
    override name = 'UnknownTenantError';
    readonly tenantId: string;

    constructor(tenantId: string) {
        super('orders example: unknown tenant');
        this.tenantId = tenantId;
    }
}

export type InvalidOrderReason = 'no-lines' | 'bad-quantity' | 'duplicate-sku';

export class InvalidOrderError extends Error {
    override name = 'InvalidOrderError';
    readonly reason: InvalidOrderReason;

    constructor(reason: InvalidOrderReason) {
        super('orders example: invalid order request');
        this.reason = reason;
    }
}

export class UnknownProductError extends Error {
    override name = 'UnknownProductError';
    readonly sku: string;

    constructor(sku: string) {
        super('orders example: unknown product');
        this.sku = sku;
    }
}

export class OutOfStockError extends Error {
    override name = 'OutOfStockError';
    readonly sku: string;

    constructor(sku: string) {
        super('orders example: not enough stock');
        this.sku = sku;
    }
}

export class CouponUnavailableError extends Error {
    override name = 'CouponUnavailableError';
    readonly code: string;

    constructor(code: string) {
        super('orders example: coupon is unknown or has no uses left');
        this.code = code;
    }
}

export class CouponAlreadyUsedError extends Error {
    override name = 'CouponAlreadyUsedError';
    readonly code: string;

    constructor(code: string, options: ErrorOptions) {
        super('orders example: customer already used this coupon', options);
        this.code = code;
    }
}
