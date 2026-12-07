import { AsyncLocalStorage } from 'node:async_hooks';
import type { ControlledTransaction, Kysely, Transaction } from 'kysely';
import {
    TransactionNotAllowedError,
    TransactionNotOpenError,
    TransactionRequiredError,
    UnknownPropagationError,
} from './errors.js';

/**
 * - `REQUIRED`: join the open transaction, or open one.
 * - `REQUIRES_NEW`: open a separate transaction on its own connection, even inside an open one.
 *   The outer transaction keeps its connection meanwhile, so a full pool with no connection timeout waits forever.
 * - `MANDATORY`: join the open transaction, or throw {@link TransactionRequiredError}.
 * - `NEVER`: run without a transaction, or throw {@link TransactionNotAllowedError} inside one.
 */
export type Propagation = 'REQUIRED' | 'REQUIRES_NEW' | 'MANDATORY' | 'NEVER';

/**
 * Runs once when a boundary opens a transaction, before the boundary's function, for setup such as
 * `set_config(name, value, true)`. A throw rolls the transaction back and the boundary rejects with it.
 * @param context the opening boundary's `context`.
 */
export type OnBegin<DB, Context> = (trx: Transaction<DB>, context: Context | undefined) => Promise<void> | void;

export type AfterCommitWork = () => Promise<void> | void;

export interface TransactionalOptions<DB, Context = undefined> {
    readonly propagation?: Propagation;
    /** Replaces the manager's `onBegin` when this boundary opens a transaction. */
    readonly onBegin?: OnBegin<DB, Context>;
    /** Passed to the begin hook when this boundary opens a transaction; ignored when it joins one. */
    readonly context?: Context;
}

export interface TransactionManagerOptions<DB, Context = undefined> {
    /** The begin hook for every boundary that opens a transaction and sets none of its own. */
    readonly onBegin?: OnBegin<DB, Context>;
    /** Receives each error thrown by after-commit work. Defaults to `console.error`. */
    readonly onAfterCommitError?: (error: unknown) => Promise<void> | void;
}

export interface TransactionManager<DB, Context = undefined> {
    /**
     * Runs `fn` under a transaction boundary. A boundary that opened its transaction commits on return,
     * and on a throw rolls back and rethrows the original error. A boundary that joined one leaves
     * commit and rollback to the boundary that opened it.
     * @param options.propagation defaults to `REQUIRED`.
     * @param options.onBegin and `options.context` apply only when this boundary opens the transaction.
     * @returns what `fn` resolves to.
     * @throws {TransactionRequiredError} for `MANDATORY` with no open transaction.
     * @throws {TransactionNotAllowedError} for `NEVER` inside an open transaction.
     */
    transactional: <T>(fn: () => Promise<T>, options?: TransactionalOptions<DB, Context>) => Promise<T>;

    /**
     * Standard (TC39) method decorator: each call of the decorated method runs under `transactional`
     * with `options`. Accepts only methods that return a promise.
     */
    Transactional: (options?: TransactionalOptions<DB, Context>) => TransactionalMethodDecorator;

    /** @returns the open transaction of the current async context, or the root `Kysely` instance. */
    getExecutor: () => Kysely<DB>;

    /**
     * Schedules `work` to run once the open transaction commits: after the boundary that opened it
     * resolves, in registration order, one at a time, outside any transaction. Never runs if the
     * transaction rolls back. Errors go to `onAfterCommitError` and the next work still runs.
     * @throws {TransactionNotOpenError} when no transaction is open.
     */
    afterCommit: (work: AfterCommitWork) => void;
}

/**
 * @param db the root instance. Each manager keeps its own transaction context, so managers for
 * different databases do not see each other's transactions.
 */
export function createTransactionManager<DB, Context = undefined>(
    db: Kysely<DB>,
    managerOptions: TransactionManagerOptions<DB, Context> = {},
): TransactionManager<DB, Context> {
    const storage = new AsyncLocalStorage<TransactionState<DB>>();
    const reportAfterCommitError =
        managerOptions.onAfterCommitError ??
        ((error: unknown) => {
            console.error(error);
        });

    // Work that fn starts without awaiting keeps this context after the transaction ends.
    function openState(): TransactionState<DB> | undefined {
        const state = storage.getStore();
        return state?.isOpen ? state : undefined;
    }

    async function runInNewTransaction<T>(
        fn: () => Promise<T>,
        options: TransactionalOptions<DB, Context>,
    ): Promise<T> {
        const onBegin = options.onBegin ?? managerOptions.onBegin;
        // Started from the root instance: Kysely's Transaction.startTransaction() is unsupported.
        const trx = await db.startTransaction().execute();
        const state: TransactionState<DB> = { trx, isOpen: true, afterCommitWork: [] };
        let result: T;
        try {
            result = await storage.run(state, async () => {
                await onBegin?.(trx, options.context);
                return fn();
            });
        } catch (error) {
            await rollbackKeepingError(trx);
            throw error;
        } finally {
            state.isOpen = false;
        }
        try {
            await trx.commit().execute();
        } catch (error) {
            // Kysely keeps the connection after a failed commit unless the database aborted the transaction.
            await rollbackKeepingError(trx);
            throw error;
        }
        scheduleAfterCommit(state.afterCommitWork);
        return result;
    }

    // setImmediate lets the caller resume first; exit() keeps the work out of any still-open outer transaction.
    function scheduleAfterCommit(work: readonly AfterCommitWork[]): void {
        if (work.length === 0) return;
        setImmediate(() => {
            void storage.exit(() => runAfterCommit(work));
        });
    }

    async function runAfterCommit(work: readonly AfterCommitWork[]): Promise<void> {
        for (const item of work) {
            try {
                await item();
            } catch (error) {
                await reportKeepingProcessUp(error);
            }
        }
    }

    // A throw here would be an unhandled rejection, which ends the process, long after the caller returned.
    async function reportKeepingProcessUp(error: unknown): Promise<void> {
        try {
            await reportAfterCommitError(error);
        } catch (reportError) {
            console.error(reportError);
        }
    }

    async function transactional<T>(fn: () => Promise<T>, options: TransactionalOptions<DB, Context> = {}): Promise<T> {
        const propagation = options.propagation ?? 'REQUIRED';
        const isInTransaction = openState() !== undefined;
        switch (propagation) {
            case 'REQUIRED':
                return isInTransaction ? fn() : runInNewTransaction(fn, options);
            case 'REQUIRES_NEW':
                return runInNewTransaction(fn, options);
            case 'MANDATORY':
                if (!isInTransaction) throw new TransactionRequiredError();
                return fn();
            case 'NEVER':
                if (isInTransaction) throw new TransactionNotAllowedError();
                return fn();
            default: {
                const unknownPropagation: never = propagation;
                throw new UnknownPropagationError(unknownPropagation);
            }
        }
    }

    function Transactional(options?: TransactionalOptions<DB, Context>): TransactionalMethodDecorator {
        return (method) =>
            // The wrapper takes and returns what `method` does, which TypeScript cannot infer for a generic method type.
            function (this: ThisParameterType<typeof method>, ...args: Parameters<typeof method>) {
                return transactional(() => method.apply(this, args), options);
            } as typeof method;
    }

    function afterCommit(work: AfterCommitWork): void {
        const state = openState();
        if (state === undefined) throw new TransactionNotOpenError();
        state.afterCommitWork.push(work);
    }

    return {
        transactional,
        Transactional,
        getExecutor: () => openState()?.trx ?? db,
        afterCommit,
    };
}

// ClassMethodDecoratorContext requires `(...args: any) => any`; a narrower args type is rejected.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type AsyncMethod<This> = (this: This, ...args: any[]) => Promise<unknown>;

// Typed on the whole method so a generic method keeps its type parameters.
export type TransactionalMethodDecorator = <This, M extends AsyncMethod<This>>(
    method: M,
    context: ClassMethodDecoratorContext<This, M>,
) => M;

interface TransactionState<DB> {
    readonly trx: ControlledTransaction<DB>;
    readonly afterCommitWork: AfterCommitWork[];
    isOpen: boolean;
}

// The caller needs the error that ended the unit of work. Kysely releases the connection even when
// rollback fails, so a rollback failure leaves nothing for the caller to clean up.
async function rollbackKeepingError<DB>(trx: ControlledTransaction<DB>): Promise<void> {
    try {
        await trx.rollback().execute();
    } catch {
        return;
    }
}
