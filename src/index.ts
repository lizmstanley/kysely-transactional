export {
    ConcurrentNestedTransactionError,
    InvalidStatementTimeoutError,
    TransactionNotAllowedError,
    TransactionNotOpenError,
    TransactionRequiredError,
    type TransactionHook,
    TransactionSettingsConflictError,
    UnknownPropagationError,
} from './errors.js';
export {
    createTransactionManager,
    type AfterCompletionWork,
    type OnBegin,
    type Propagation,
    type TransactionalOptions,
    type TransactionManager,
    type TransactionManagerOptions,
    type TransactionOutcome,
    type TransactionWork,
} from './transaction-manager.js';
