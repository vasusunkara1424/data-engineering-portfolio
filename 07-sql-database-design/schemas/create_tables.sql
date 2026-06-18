-- ============================================================
-- OLTP Schema (3NF) + Indexes
-- Roles: Database Engineer, SQL Developer
-- ============================================================

CREATE SCHEMA IF NOT EXISTS oltp;

-- Customers
CREATE TABLE oltp.customers (
    customer_id     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email           VARCHAR(255) UNIQUE NOT NULL,
    first_name      VARCHAR(100) NOT NULL,
    last_name       VARCHAR(100) NOT NULL,
    phone           VARCHAR(20),
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_customers_email     ON oltp.customers(email);
CREATE INDEX idx_customers_name      ON oltp.customers(last_name, first_name);
CREATE INDEX idx_customers_created   ON oltp.customers(created_at DESC);

-- Products
CREATE TABLE oltp.products (
    product_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sku             VARCHAR(50) UNIQUE NOT NULL,
    name            VARCHAR(200) NOT NULL,
    category        VARCHAR(100),
    brand           VARCHAR(100),
    unit_cost       NUMERIC(12, 2) CHECK (unit_cost >= 0),
    list_price      NUMERIC(12, 2) CHECK (list_price >= 0),
    stock_qty       INTEGER DEFAULT 0 CHECK (stock_qty >= 0),
    is_active       BOOLEAN DEFAULT TRUE,
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_products_sku        ON oltp.products(sku);
CREATE INDEX idx_products_category   ON oltp.products(category) WHERE is_active = TRUE;

-- Addresses
CREATE TABLE oltp.addresses (
    address_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id     UUID REFERENCES oltp.customers(customer_id) ON DELETE CASCADE,
    address_line1   VARCHAR(200),
    address_line2   VARCHAR(200),
    city            VARCHAR(100),
    state           VARCHAR(100),
    postal_code     VARCHAR(20),
    country         VARCHAR(100) DEFAULT 'US',
    is_default      BOOLEAN DEFAULT FALSE
);

-- Orders
CREATE TABLE oltp.orders (
    order_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id     UUID NOT NULL REFERENCES oltp.customers(customer_id),
    shipping_addr   UUID REFERENCES oltp.addresses(address_id),
    status          VARCHAR(50) DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING','CONFIRMED','SHIPPED','DELIVERED','CANCELLED','REFUNDED')),
    subtotal        NUMERIC(14, 2) DEFAULT 0,
    discount        NUMERIC(14, 2) DEFAULT 0,
    tax             NUMERIC(14, 2) DEFAULT 0,
    total           NUMERIC(14, 2) DEFAULT 0,
    ordered_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    shipped_at      TIMESTAMP,
    delivered_at    TIMESTAMP,
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_orders_customer     ON oltp.orders(customer_id);
CREATE INDEX idx_orders_status       ON oltp.orders(status);
CREATE INDEX idx_orders_ordered_at   ON oltp.orders(ordered_at DESC);
-- Partial index for active orders
CREATE INDEX idx_orders_active       ON oltp.orders(customer_id, ordered_at)
    WHERE status NOT IN ('DELIVERED', 'CANCELLED', 'REFUNDED');

-- Order Line Items
CREATE TABLE oltp.order_items (
    item_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id        UUID NOT NULL REFERENCES oltp.orders(order_id) ON DELETE CASCADE,
    product_id      UUID NOT NULL REFERENCES oltp.products(product_id),
    quantity        INTEGER NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    discount_pct    NUMERIC(5, 2)  DEFAULT 0 CHECK (discount_pct BETWEEN 0 AND 100),
    line_total      NUMERIC(14, 2) GENERATED ALWAYS AS
                    (ROUND(quantity * unit_price * (1 - discount_pct / 100), 2)) STORED
);

CREATE INDEX idx_order_items_order   ON oltp.order_items(order_id);
CREATE INDEX idx_order_items_product ON oltp.order_items(product_id);

-- Trigger: auto-update orders.total when items change
CREATE OR REPLACE FUNCTION oltp.update_order_total()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    UPDATE oltp.orders
    SET total = (
        SELECT COALESCE(SUM(line_total), 0)
        FROM oltp.order_items
        WHERE order_id = COALESCE(NEW.order_id, OLD.order_id)
    ),
    updated_at = CURRENT_TIMESTAMP -- add this col if not present
    WHERE order_id = COALESCE(NEW.order_id, OLD.order_id);
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_update_order_total
AFTER INSERT OR UPDATE OR DELETE ON oltp.order_items
FOR EACH ROW EXECUTE FUNCTION oltp.update_order_total();
