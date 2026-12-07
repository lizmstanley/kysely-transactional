export {
    ConcurrentNestedTransactionError,
    InvalidStatementTimeoutError,
    TransactionNotAllowedError,
    TransactionNotOpenError,
    TransactionRequiredError,
    TransactionSettingsConflictError,
    UnknownPropagationError,
} from './errors.js';
export {
    createTransactionManager,
    type AfterCommitWork,
    type OnBegin,
    type Propagation,
    type TransactionalOptions,
    type TransactionManager,
    type TransactionManagerOptions,
} from './transaction-manager.js';
