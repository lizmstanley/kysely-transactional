import { TransactionNotAllowedError } from './errors.js';

type AnyFunction = (...args: unknown[]) => unknown;

// Every object and function inherits these, and none calls a remote service. Guarding them would make
// logging or inspecting a wrapped client inside a transaction throw.
const builtInMethods: ReadonlySet<unknown> = new Set(
    [Object.prototype, Function.prototype].flatMap((prototype) =>
        Object.values(Object.getOwnPropertyDescriptors(prototype)).map((descriptor): unknown => descriptor.value),
    ),
);

export function guardNeverInTransaction<T extends object>(target: T, isInTransaction: () => boolean): T {
    function refuseInTransaction(call: string): void {
        if (isInTransaction()) throw new TransactionNotAllowedError(call);
    }

    const proxy: T = new Proxy(target, {
        apply(fn, thisArg: unknown, args: unknown[]) {
            const call = fn as unknown as AnyFunction;
            refuseInTransaction(call.name || 'anonymous function');
            return Reflect.apply(call, thisArg, args);
        },
        get(object, key) {
            const value: unknown = Reflect.get(object, key, object);
            if (typeof value !== 'function' || key === 'constructor' || builtInMethods.has(value)) return value;
            const method = value as AnyFunction;
            const call = methodName(object, key);
            return function guarded(this: unknown, ...args: unknown[]): unknown {
                refuseInTransaction(call);
                // The unwrapped object as `this`: class private fields reject the proxy.
                const result = Reflect.apply(method, this === proxy ? object : this, args);
                // A method that returns or resolves to its own object must not hand back an unguarded client.
                const guardSelf = (value: unknown): unknown => (value === object ? proxy : value);
                return result instanceof Promise ? result.then(guardSelf) : guardSelf(result);
            };
        },
    });
    return proxy;
}

function methodName(object: object, key: string | symbol): string {
    const owner = ownerName(object);
    return owner === '' ? String(key) : `${owner}.${String(key)}`;
}

function ownerName(object: object): string {
    if (typeof object === 'function') return object.name;
    const prototype: unknown = Object.getPrototypeOf(object);
    if (prototype === null || typeof prototype !== 'object') return '';
    const constructor: unknown = Reflect.get(prototype, 'constructor');
    if (typeof constructor !== 'function' || constructor === Object) return '';
    return constructor.name;
}
