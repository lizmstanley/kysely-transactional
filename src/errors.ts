export class TransactionRequiredError extends Error {
    override name = 'TransactionRequiredError';

    constructor() {
        super('kysely-transactional: MANDATORY propagation requires an open transaction');
    }
}

export class TransactionNotAllowedError extends Error {
    override name = 'TransactionNotAllowedError';

    constructor() {
        super('kysely-transactional: NEVER propagation refuses to run inside an open transaction');
    }
}

export class TransactionNotOpenError extends Error {
    override name = 'TransactionNotOpenError';

    constructor() {
        super('kysely-transactional: afterCommit requires an open transaction');
    }
}

export class UnknownPropagationError extends Error {
    override name = 'UnknownPropagationError';
    readonly propagation: unknown;

    constructor(propagation: unknown) {
        super('kysely-transactional: unknown propagation');
        this.propagation = propagation;
    }
}

export class ConcurrentNestedTransactionError extends Error {
    override name = 'ConcurrentNestedTransactionError';

    constructor() {
        super('kysely-transactional: NESTED boundaries on one transaction must nest, not overlap');
    }
}
