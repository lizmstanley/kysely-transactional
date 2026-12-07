import { AsyncLocalStorage } from 'node:async_hooks';
import type { ControlledTransaction, Kysely, Transaction } from 'kysely';
import {
    ConcurrentNestedTransactionError,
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
 * - `NESTED`: inside an open transaction, run under a savepoint: a throw rolls back to it and rethrows,
 *   leaving the outer transaction open; a return releases it. With no open transaction, act as `REQUIRED`.
 *   Nested boundaries on one transaction must not overlap except by nesting: one started while a
 *   sibling's is still running, or one that returns while a child it started is still running, throws
 *   {@link ConcurrentNestedTransactionError}.
 */
export type Propagation = 'REQUIRED' | 'REQUIRES_NEW' | 'MANDATORY' | 'NEVER' | 'NESTED';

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
     * @throws {ConcurrentNestedTransactionError} for `NESTED` boundaries that overlap without nesting.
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
     * transaction, or a nested boundary it was scheduled under, rolls back. Errors go to
     * `onAfterCommitError` and the next work still runs.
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
    const storage = new AsyncLocalStorage<TransactionContext<DB>>();
    const reportAfterCommitError =
        managerOptions.onAfterCommitError ??
        ((error: unknown) => {
            console.error(error);
        });

    // Work that fn starts without awaiting keeps this context after the transaction ends.
    function openContext(): TransactionContext<DB> | undefined {
        const context = storage.getStore();
        return context?.state.isOpen ? context : undefined;
    }

    async function runInNewTransaction<T>(
        fn: () => Promise<T>,
        options: TransactionalOptions<DB, Context>,
    ): Promise<T> {
        const onBegin = options.onBegin ?? managerOptions.onBegin;
        // Started from the root instance: Kysely's Transaction.startTransaction() is unsupported.
        const trx = await db.startTransaction().execute();
        const state: TransactionState<DB> = { trx, isOpen: true, afterCommitWork: [], savepoints: [] };
        let result: T;
        try {
            result = await storage.run({ state, savepoint: undefined }, async () => {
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

    async function runInSavepoint<T>(fn: () => Promise<T>, context: TransactionContext<DB>): Promise<T> {
        const { state } = context;
        // Checked and pushed before the first await, so a sibling started in the same tick sees this savepoint.
        if (state.savepoints.at(-1) !== context.savepoint) throw new ConcurrentNestedTransactionError();
        const savepoint: Savepoint = {
            name: `kysely_transactional_${String(state.savepoints.length + 1)}`,
            afterCommitWork: [],
            parent: context.savepoint,
            isOpen: true,
        };
        state.savepoints.push(savepoint);
        try {
            await state.trx.savepoint(savepoint.name).execute();
            const result = await runUnderSavepoint(fn, state, savepoint);
            afterCommitScope(savepoint.parent, state).afterCommitWork.push(...savepoint.afterCommitWork);
            return result;
        } finally {
            savepoint.isOpen = false;
            state.savepoints.splice(state.savepoints.indexOf(savepoint), 1);
        }
    }

    async function runUnderSavepoint<T>(
        fn: () => Promise<T>,
        state: TransactionState<DB>,
        savepoint: Savepoint,
    ): Promise<T> {
        const { trx } = state;
        let result: T;
        try {
            result = await storage.run({ state, savepoint }, fn);
            // Releasing would also release the savepoint of a child boundary fn left running.
            if (state.savepoints.at(-1) !== savepoint) throw new ConcurrentNestedTransactionError();
        } catch (error) {
            await rollbackToSavepointKeepingError(trx, savepoint.name);
            throw error;
        }
        await trx.releaseSavepoint(savepoint.name).execute();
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
        const context = openContext();
        const isInTransaction = context !== undefined;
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
            case 'NESTED':
                return isInTransaction ? runInSavepoint(fn, context) : runInNewTransaction(fn, options);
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
        const context = openContext();
        if (context === undefined) throw new TransactionNotOpenError();
        afterCommitScope(context.savepoint, context.state).afterCommitWork.push(work);
    }

    return {
        transactional,
        Transactional,
        getExecutor: () => openContext()?.state.trx ?? db,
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
    // Kysely tracks savepoint names in the transaction's type; these names are generated at run time.
    readonly trx: ControlledTransaction<DB, string[]>;
    readonly afterCommitWork: AfterCommitWork[];
    /** Savepoints of the nested boundaries still running, innermost last. */
    readonly savepoints: Savepoint[];
    isOpen: boolean;
}

interface Savepoint {
    readonly name: string;
    /** Moves to the enclosing scope on release; dropped on rollback. */
    readonly afterCommitWork: AfterCommitWork[];
    readonly parent: Savepoint | undefined;
    isOpen: boolean;
}

// Work that a boundary left running after it ended writes through the nearest enclosing scope still open.
function afterCommitScope<DB>(
    savepoint: Savepoint | undefined,
    state: TransactionState<DB>,
): { readonly afterCommitWork: AfterCommitWork[] } {
    let scope = savepoint;
    while (scope !== undefined && !scope.isOpen) scope = scope.parent;
    return scope ?? state;
}

interface TransactionContext<DB> {
    readonly state: TransactionState<DB>;
    /** The nested boundary this async context runs under, if any. */
    readonly savepoint: Savepoint | undefined;
}

// The caller needs the error that ended the unit of work. Kysely releases the connection even when
// rollback fails, so a rollback failure leaves nothing for the caller to clean up.
async function rollbackKeepingError<DB>(trx: ControlledTransaction<DB, string[]>): Promise<void> {
    try {
        await trx.rollback().execute();
    } catch {
        return;
    }
}

// Released after the rollback so a later sibling's savepoint of the same name does not stack on it.
async function rollbackToSavepointKeepingError<DB>(
    trx: ControlledTransaction<DB, string[]>,
    name: string,
): Promise<void> {
    try {
        await trx.rollbackToSavepoint(name).execute();
        await trx.releaseSavepoint(name).execute();
    } catch {
        return;
    }
}
