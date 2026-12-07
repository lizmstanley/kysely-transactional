export class TransactionRequiredError extends Error {
    override name = 'TransactionRequiredError';

    constructor() {
        super('kysely-transactional: MANDATORY propagation requires an open transaction');
    }
}

export class TransactionNotAllowedError extends Error {
    override name = 'TransactionNotAllowedError';
    /** The wrapped function or method that refused to run; `undefined` for a `NEVER` boundary. */
    readonly call: string | undefined;

    constructor(call?: string) {
        super('kysely-transactional: NEVER propagation refuses to run inside an open transaction');
        this.call = call;
    }
}

export type TransactionHook = 'beforeCommit' | 'afterCommit' | 'afterRollback' | 'afterCompletion';

export class TransactionNotOpenError extends Error {
    override name = 'TransactionNotOpenError';
    /** The registration that was called with no open transaction. */
    readonly hook: TransactionHook;

    constructor(hook: TransactionHook) {
        super('kysely-transactional: registering transaction work requires an open transaction');
        this.hook = hook;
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

export class TransactionSettingsConflictError extends Error {
    override name = 'TransactionSettingsConflictError';
    readonly setting: 'isolationLevel' | 'readOnly';
    readonly requested: string | boolean;
    readonly open: string | boolean | undefined;

    constructor(
        setting: 'isolationLevel' | 'readOnly',
        requested: string | boolean,
        open: string | boolean | undefined,
    ) {
        super('kysely-transactional: a boundary that joins an open transaction cannot change its settings');
        this.setting = setting;
        this.requested = requested;
        this.open = open;
    }
}

export class InvalidStatementTimeoutError extends Error {
    override name = 'InvalidStatementTimeoutError';
    readonly statementTimeoutMs: unknown;

    constructor(statementTimeoutMs: unknown) {
        super('kysely-transactional: statementTimeoutMs must be an integer from 1 to 2147483647');
        this.statementTimeoutMs = statementTimeoutMs;
    }
}
