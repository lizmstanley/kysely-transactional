import { AsyncLocalStorage } from 'node:async_hooks';
import type { ControlledTransaction, Kysely } from 'kysely';
import { TransactionNotAllowedError, TransactionRequiredError, UnknownPropagationError } from './errors.js';

/**
 * - `REQUIRED`: join the open transaction, or open one.
 * - `REQUIRES_NEW`: open a separate transaction on its own connection, even inside an open one.
 *   The outer transaction keeps its connection meanwhile, so a full pool with no connection timeout waits forever.
 * - `MANDATORY`: join the open transaction, or throw {@link TransactionRequiredError}.
 * - `NEVER`: run without a transaction, or throw {@link TransactionNotAllowedError} inside one.
 */
export type Propagation = 'REQUIRED' | 'REQUIRES_NEW' | 'MANDATORY' | 'NEVER';

export interface TransactionalOptions {
    readonly propagation?: Propagation;
}

export interface TransactionManager<DB> {
    /**
     * Runs `fn` under a transaction boundary. A boundary that opened its transaction commits on return,
     * and on a throw rolls back and rethrows the original error. A boundary that joined one leaves
     * commit and rollback to the boundary that opened it.
     * @param options.propagation defaults to `REQUIRED`.
     * @returns what `fn` resolves to.
     * @throws {TransactionRequiredError} for `MANDATORY` with no open transaction.
     * @throws {TransactionNotAllowedError} for `NEVER` inside an open transaction.
     */
    transactional: <T>(fn: () => Promise<T>, options?: TransactionalOptions) => Promise<T>;

    /** @returns the open transaction of the current async context, or the root `Kysely` instance. */
    getExecutor: () => Kysely<DB>;
}

/**
 * @param db the root instance. Each manager keeps its own transaction context, so managers for
 * different databases do not see each other's transactions.
 */
export function createTransactionManager<DB>(db: Kysely<DB>): TransactionManager<DB> {
    const storage = new AsyncLocalStorage<TransactionState<DB>>();

    // Work that fn starts without awaiting keeps this context after the transaction ends.
    function openTransaction(): ControlledTransaction<DB> | undefined {
        const state = storage.getStore();
        return state?.isOpen ? state.trx : undefined;
    }

    async function runInNewTransaction<T>(fn: () => Promise<T>): Promise<T> {
        // Started from the root instance: Kysely's Transaction.startTransaction() is unsupported.
        const trx = await db.startTransaction().execute();
        const state = { trx, isOpen: true };
        let result: T;
        try {
            result = await storage.run(state, fn);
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
        return result;
    }

    async function transactional<T>(fn: () => Promise<T>, options: TransactionalOptions = {}): Promise<T> {
        const propagation = options.propagation ?? 'REQUIRED';
        const isInTransaction = openTransaction() !== undefined;
        switch (propagation) {
            case 'REQUIRED':
                return isInTransaction ? fn() : runInNewTransaction(fn);
            case 'REQUIRES_NEW':
                return runInNewTransaction(fn);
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

    return {
        transactional,
        getExecutor: () => openTransaction() ?? db,
    };
}

interface TransactionState<DB> {
    readonly trx: ControlledTransaction<DB>;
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
