import { AsyncLocalStorage } from 'node:async_hooks';
import { sql, type ControlledTransaction, type IsolationLevel, type Kysely, type Transaction } from 'kysely';
import {
    ConcurrentNestedTransactionError,
    InvalidStatementTimeoutError,
    TransactionNotAllowedError,
    TransactionNotOpenError,
    type TransactionHook,
    TransactionRequiredError,
    TransactionSettingsConflictError,
    UnknownPropagationError,
} from './errors.js';
import { guardNeverInTransaction } from './never-in-transaction.js';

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

export type TransactionWork = () => Promise<void> | void;

/** How a transaction ended. A failed `COMMIT` reports `'rolledBack'`, even when a dropped connection leaves the real outcome unknown. */
export type TransactionOutcome = 'committed' | 'rolledBack';

export type AfterCompletionWork = (outcome: TransactionOutcome) => Promise<void> | void;

/** Postgres rejects Kysely's `'snapshot'`. */
type PostgresIsolationLevel = Exclude<IsolationLevel, 'snapshot'>;

export interface TransactionalOptions<DB, Context = undefined> {
    readonly propagation?: Propagation;
    /** Replaces the manager's `onBegin` when this boundary opens a transaction. */
    readonly onBegin?: OnBegin<DB, Context>;
    /** Passed to the begin hook when this boundary opens a transaction; ignored when it joins one. */
    readonly context?: Context;
    /**
     * Sets the isolation level when this boundary opens a transaction; unset keeps the database default.
     * A joining boundary that sets one other than the opener's explicit level throws
     * {@link TransactionSettingsConflictError}.
     */
    readonly isolationLevel?: PostgresIsolationLevel;
    /**
     * Opens the transaction `READ ONLY` (`true`) or `READ WRITE` (`false`); unset keeps the database
     * default. A joining boundary that sets one other than the open transaction's mode throws
     * {@link TransactionSettingsConflictError}. That mode is read write unless the opener set `true`,
     * which assumes a read write database default.
     */
    readonly readOnly?: boolean;
    /**
     * Limits each statement of a transaction this boundary opens, begin hook included, through
     * `SET LOCAL statement_timeout`. A statement past it fails, and the transaction rolls back unless
     * `rollbackFor` exempts the error. Ignored when the boundary joins a transaction.
     */
    readonly statementTimeoutMs?: number;
    /**
     * Decides whether a throw from the function rolls back the transaction this boundary opened; ignored
     * when it joins one. Unset, every throw rolls back. Returning `false` commits the work and still
     * rethrows the error. After a failed statement Postgres turns that commit into a rollback, and the
     * boundary rejects with the commit error instead. A throw from `rollbackFor` itself rolls back and
     * rejects with that throw.
     */
    readonly rollbackFor?: (error: unknown) => boolean;
}

export interface TransactionManagerOptions<DB, Context = undefined> {
    /** The begin hook for every boundary that opens a transaction and sets none of its own. */
    readonly onBegin?: OnBegin<DB, Context>;
    /** Receives each error thrown by after-commit, after-rollback, or after-completion work. Defaults to `console.error`. */
    readonly onAfterCompletionError?: (error: unknown) => Promise<void> | void;
}

export interface TransactionManager<DB, Context = undefined> {
    /**
     * Runs `fn` under a transaction boundary. A boundary that opened its transaction commits on return,
     * and on a throw rolls back and rethrows the original error. A boundary that joined one leaves
     * commit and rollback to the boundary that opened it.
     * @param options.propagation defaults to `REQUIRED`.
     * @param options.onBegin, `context`, `statementTimeoutMs`, and `rollbackFor` apply only when this boundary
     * opens the transaction. `isolationLevel` and `readOnly` set up a transaction it opens, and must match one it joins.
     * @returns what `fn` resolves to.
     * @throws {TransactionRequiredError} for `MANDATORY` with no open transaction.
     * @throws {TransactionNotAllowedError} for `NEVER` inside an open transaction.
     * @throws {ConcurrentNestedTransactionError} for `NESTED` boundaries that overlap without nesting.
     * @throws {TransactionSettingsConflictError} when a joining boundary asks for another isolation level or access mode.
     * @throws {InvalidStatementTimeoutError} when this boundary opens a transaction and `statementTimeoutMs` is
     * not an integer from 1 to 2147483647.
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
     * Schedules `work` to run inside the open transaction just before it commits, after the function of
     * the boundary that opened it returns, in registration order, one at a time. Work registered meanwhile
     * runs in the same pass. Work registered under a nested boundary joins the end of the enclosing list
     * when that boundary returns. A throw rolls the transaction back and the boundary rejects with it. Never runs
     * if the transaction, or a nested boundary it was scheduled under, rolls back first.
     * @throws {TransactionNotOpenError} when no transaction is open.
     */
    beforeCommit: (work: TransactionWork) => void;

    /**
     * Schedules `work` to run once the open transaction commits: after the boundary that opened it
     * settles, in registration order, one at a time, outside any transaction. Work registered under a
     * nested boundary joins the end of the enclosing list when that boundary returns. Never runs if the
     * transaction, or a nested boundary it was scheduled under, rolls back. Errors go to
     * `onAfterCompletionError` and the next work still runs.
     * @throws {TransactionNotOpenError} when no transaction is open.
     */
    afterCommit: (work: TransactionWork) => void;

    /**
     * Schedules `work` to run once the open transaction rolls back, like after-commit work. A nested
     * boundary rolling back to its savepoint does not run it, and does not drop it.
     * @throws {TransactionNotOpenError} when no transaction is open.
     */
    afterRollback: (work: TransactionWork) => void;

    /**
     * Schedules `work` to run once the open transaction ends either way, after its after-commit or
     * after-rollback work, like after-commit work. A nested boundary rolling back to its savepoint does
     * not run it, and does not drop it.
     * @throws {TransactionNotOpenError} when no transaction is open.
     */
    afterCompletion: (work: AfterCompletionWork) => void;

    /**
     * Wraps a client that calls other services, so a remote call cannot hold this manager's
     * connection and locks while it waits. Calling the wrapper, or a method read from it, throws
     * inside this manager's open transaction and passes through unchanged outside one. Methods every
     * object or function inherits, such as `toString`, pass through, and so does `constructor`.
     * Not covered: nested objects, a client an async method resolves to (wrap it again), and a frozen
     * object's own methods, which throw a `TypeError` when read.
     * @returns a proxy of `target` with the same type.
     * @throws {TransactionNotAllowedError} from each guarded call inside an open transaction, with
     * `call` naming the function or method.
     */
    neverInTransaction: <T extends object>(target: T) => T;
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
    const reportAfterCompletionError =
        managerOptions.onAfterCompletionError ??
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
        if (options.statementTimeoutMs !== undefined) assertStatementTimeout(options.statementTimeoutMs);
        const trx = await startTransaction(options);
        const state: TransactionState<DB> = {
            trx,
            isolationLevel: options.isolationLevel,
            isReadOnly: options.readOnly ?? false,
            isOpen: true,
            beforeCommitWork: [],
            afterCommitWork: [],
            afterRollbackWork: [],
            afterCompletionWork: [],
            savepoints: [],
        };
        let outcome: PromiseSettledResult<T>;
        try {
            outcome = await runUntilCommit(fn, options, state);
            await trx.commit().execute();
        } catch (error) {
            // Also after a failed commit: Kysely keeps the connection then unless the database aborted the transaction.
            await rollbackKeepingError(trx);
            scheduleAfterCompletion(state, 'rolledBack');
            throw error;
        }
        scheduleAfterCompletion(state, 'committed');
        if (outcome.status === 'rejected') throw outcome.reason;
        return outcome.value;
    }

    // A throw rolls back. Settles with fn's outcome when the transaction should commit.
    async function runUntilCommit<T>(
        fn: () => Promise<T>,
        options: TransactionalOptions<DB, Context>,
        state: TransactionState<DB>,
    ): Promise<PromiseSettledResult<T>> {
        const { statementTimeoutMs, rollbackFor } = options;
        const onBegin = options.onBegin ?? managerOptions.onBegin;
        const context: TransactionContext<DB> = { state, savepoint: undefined };
        try {
            const outcome = await storage.run(context, async () => {
                if (statementTimeoutMs !== undefined) await setStatementTimeout(state.trx, statementTimeoutMs);
                await onBegin?.(state.trx, options.context);
                return settle(fn);
            });
            if (outcome.status === 'rejected' && (rollbackFor?.(outcome.reason) ?? true)) throw outcome.reason;
            // An array iterator rereads the length each step, so work that earlier work registers also runs.
            await storage.run(context, async () => {
                for (const item of state.beforeCommitWork) await item();
            });
            return outcome;
        } finally {
            state.isOpen = false;
        }
    }

    // Started from the root instance: Kysely's Transaction.startTransaction() is unsupported.
    function startTransaction(options: TransactionalOptions<DB, Context>): Promise<ControlledTransaction<DB>> {
        let builder = db.startTransaction();
        if (options.isolationLevel !== undefined) builder = builder.setIsolationLevel(options.isolationLevel);
        if (options.readOnly !== undefined)
            builder = builder.setAccessMode(options.readOnly ? 'read only' : 'read write');
        return builder.execute();
    }

    function assertJoinable(context: TransactionContext<DB>, options: TransactionalOptions<DB, Context>): void {
        const { isolationLevel, readOnly } = options;
        const { state } = context;
        if (isolationLevel !== undefined && isolationLevel !== state.isolationLevel) {
            throw new TransactionSettingsConflictError('isolationLevel', isolationLevel, state.isolationLevel);
        }
        if (readOnly !== undefined && readOnly !== state.isReadOnly) {
            throw new TransactionSettingsConflictError('readOnly', readOnly, state.isReadOnly);
        }
    }

    async function runInSavepoint<T>(fn: () => Promise<T>, context: TransactionContext<DB>): Promise<T> {
        const { state } = context;
        // Checked and pushed before the first await, so a sibling started in the same tick sees this savepoint.
        if (state.savepoints.at(-1) !== context.savepoint) throw new ConcurrentNestedTransactionError();
        const savepoint: Savepoint = {
            name: `kysely_transactional_${String(state.savepoints.length + 1)}`,
            beforeCommitWork: [],
            afterCommitWork: [],
            parent: context.savepoint,
            isOpen: true,
        };
        state.savepoints.push(savepoint);
        try {
            await state.trx.savepoint(savepoint.name).execute();
            const result = await runUnderSavepoint(fn, state, savepoint);
            const scope = commitScope(savepoint.parent, state);
            scope.beforeCommitWork.push(...savepoint.beforeCommitWork);
            scope.afterCommitWork.push(...savepoint.afterCommitWork);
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
    function scheduleAfterCompletion(state: TransactionState<DB>, outcome: TransactionOutcome): void {
        const work: readonly TransactionWork[] = [
            ...(outcome === 'committed' ? state.afterCommitWork : state.afterRollbackWork),
            ...state.afterCompletionWork.map((item) => () => item(outcome)),
        ];
        if (work.length === 0) return;
        setImmediate(() => {
            void storage.exit(() => runAfterCompletion(work));
        });
    }

    async function runAfterCompletion(work: readonly TransactionWork[]): Promise<void> {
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
            await reportAfterCompletionError(error);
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
                if (!isInTransaction) return runInNewTransaction(fn, options);
                assertJoinable(context, options);
                return fn();
            case 'REQUIRES_NEW':
                return runInNewTransaction(fn, options);
            case 'MANDATORY':
                if (!isInTransaction) throw new TransactionRequiredError();
                assertJoinable(context, options);
                return fn();
            case 'NEVER':
                if (isInTransaction) throw new TransactionNotAllowedError();
                return fn();
            case 'NESTED':
                if (!isInTransaction) return runInNewTransaction(fn, options);
                assertJoinable(context, options);
                return runInSavepoint(fn, context);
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

    function contextToRegister(hook: TransactionHook): TransactionContext<DB> {
        const context = openContext();
        if (context === undefined) throw new TransactionNotOpenError(hook);
        return context;
    }

    function commitScopeToRegister(hook: TransactionHook): CommitScope {
        const { savepoint, state } = contextToRegister(hook);
        return commitScope(savepoint, state);
    }

    return {
        transactional,
        Transactional,
        getExecutor: () => openContext()?.state.trx ?? db,
        beforeCommit: (work) => {
            commitScopeToRegister('beforeCommit').beforeCommitWork.push(work);
        },
        afterCommit: (work) => {
            commitScopeToRegister('afterCommit').afterCommitWork.push(work);
        },
        afterRollback: (work) => {
            contextToRegister('afterRollback').state.afterRollbackWork.push(work);
        },
        afterCompletion: (work) => {
            contextToRegister('afterCompletion').state.afterCompletionWork.push(work);
        },
        neverInTransaction: (target) => guardNeverInTransaction(target, () => openContext() !== undefined),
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
    /** As the opener set it; `undefined` is the database default. */
    readonly isolationLevel: PostgresIsolationLevel | undefined;
    readonly isReadOnly: boolean;
    readonly beforeCommitWork: TransactionWork[];
    readonly afterCommitWork: TransactionWork[];
    readonly afterRollbackWork: TransactionWork[];
    readonly afterCompletionWork: AfterCompletionWork[];
    /** Savepoints of the nested boundaries still running, innermost last. */
    readonly savepoints: Savepoint[];
    isOpen: boolean;
}

/** Work that runs only if the writes before it commit. */
interface CommitScope {
    readonly beforeCommitWork: TransactionWork[];
    readonly afterCommitWork: TransactionWork[];
}

/** Its commit scope moves to the enclosing scope on release and is dropped on rollback. */
interface Savepoint extends CommitScope {
    readonly name: string;
    readonly parent: Savepoint | undefined;
    isOpen: boolean;
}

// Work that a boundary left running after it ended writes through the nearest enclosing scope still open.
function commitScope<DB>(savepoint: Savepoint | undefined, state: TransactionState<DB>): CommitScope {
    let scope = savepoint;
    while (scope !== undefined && !scope.isOpen) scope = scope.parent;
    return scope ?? state;
}

interface TransactionContext<DB> {
    readonly state: TransactionState<DB>;
    /** The nested boundary this async context runs under, if any. */
    readonly savepoint: Savepoint | undefined;
}

// Postgres caps statement_timeout at INT_MAX milliseconds.
const maxStatementTimeoutMs = 2_147_483_647;

function assertStatementTimeout(statementTimeoutMs: number): void {
    const isInRange =
        Number.isInteger(statementTimeoutMs) && statementTimeoutMs >= 1 && statementTimeoutMs <= maxStatementTimeoutMs;
    if (!isInRange) throw new InvalidStatementTimeoutError(statementTimeoutMs);
}

// set_config with is_local true is SET LOCAL with a bound parameter; a bare number string is milliseconds.
async function setStatementTimeout<DB>(trx: Transaction<DB>, statementTimeoutMs: number): Promise<void> {
    await sql`select set_config('statement_timeout', ${String(statementTimeoutMs)}, true)`.execute(trx);
}

// Captures fn's rejection so the caller can decide whether it rolls back.
async function settle<T>(fn: () => Promise<T>): Promise<PromiseSettledResult<T>> {
    try {
        return { status: 'fulfilled', value: await fn() };
    } catch (reason) {
        return { status: 'rejected', reason };
    }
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
