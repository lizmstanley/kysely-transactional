create table tenants (
    id text primary key,
    lock_timeout_ms integer not null check (lock_timeout_ms > 0)
);

create table products (
    id bigint generated always as identity primary key,
    tenant_id text not null references tenants (id),
    sku text not null,
    price_cents integer not null check (price_cents >= 0),
    stock integer not null check (stock >= 0),
    unique (tenant_id, sku)
);

create table orders (
    id bigint generated always as identity primary key,
    tenant_id text not null references tenants (id),
    customer_id text not null,
    status text not null check (status in ('pending', 'paid', 'payment_failed')),
    subtotal_cents integer not null check (subtotal_cents >= 0),
    discount_cents integer not null default 0,
    payment_id text,
    created_at timestamptz not null default now(),
    check (discount_cents between 0 and subtotal_cents)
);
create index orders_tenant_id_status_idx on orders (tenant_id, status);

create table order_lines (
    order_id bigint not null references orders (id),
    product_id bigint not null references products (id),
    quantity integer not null check (quantity > 0),
    price_cents integer not null check (price_cents >= 0),
    primary key (order_id, product_id)
);
create index order_lines_product_id_idx on order_lines (product_id);

create table coupons (
    tenant_id text not null references tenants (id),
    code text not null,
    percent_off integer not null check (percent_off between 1 and 100),
    remaining_uses integer not null check (remaining_uses >= 0),
    primary key (tenant_id, code)
);

-- The primary key allows one use per customer.
create table coupon_redemptions (
    tenant_id text not null,
    code text not null,
    customer_id text not null,
    order_id bigint not null unique references orders (id),
    primary key (tenant_id, code, customer_id),
    foreign key (tenant_id, code) references coupons (tenant_id, code)
);

-- No foreign key to orders: the row of a refused order rolls back, and its audit row stays.
create table audit_log (
    id bigint generated always as identity primary key,
    tenant_id text not null references tenants (id),
    event text not null check (event in ('order_refused')),
    customer_id text not null,
    detail text not null,
    created_at timestamptz not null default now()
);
