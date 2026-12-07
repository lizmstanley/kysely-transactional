import type {
    ChargeRequest,
    ChargeResult,
    OrderConfirmation,
    OrderNotifier,
    PaymentGateway,
} from '../orders/order-service.js';
import { print } from './watch.js';

/** Stands in for a payment service. Declines every charge for the customers in `decliningCustomers`. */
export class DemoPaymentGateway implements PaymentGateway {
    readonly #decliningCustomers: ReadonlySet<string>;
    #chargeCount = 0;

    constructor(decliningCustomers: Iterable<string>) {
        this.#decliningCustomers = new Set(decliningCustomers);
    }

    get chargeCount(): number {
        return this.#chargeCount;
    }

    charge(request: ChargeRequest): Promise<ChargeResult> {
        this.#chargeCount += 1;
        const result: ChargeResult = this.#decliningCustomers.has(request.customerId)
            ? { status: 'declined', reason: 'card declined' }
            : { status: 'approved', paymentId: `pay-${request.orderId}` };
        print(
            `payment service, outside any transaction: charge ${String(request.amountCents)} cents for order ${request.orderId} -> ${result.status}`,
        );
        return Promise.resolve(result);
    }
}

/** Stands in for an email service. */
export class DemoNotifier implements OrderNotifier {
    readonly #confirmedOrderIds: string[] = [];

    get confirmedOrderIds(): readonly string[] {
        return this.#confirmedOrderIds.slice();
    }

    orderConfirmed(confirmation: OrderConfirmation): Promise<void> {
        this.#confirmedOrderIds.push(confirmation.orderId);
        print(`email service, after commit: confirmation sent for order ${confirmation.orderId}`);
        return Promise.resolve();
    }
}
