-- The operational database behind Meridian Retail's order system.
-- It runs in a Fabric SQL database, which is a normal OLTP engine: enforced keys, foreign keys,
-- CHECK constraints, triggers and stored procedures. Fabric mirrors every table here to OneLake
-- as Delta, with no pipeline to build.
--
-- Mirroring rules that shaped this schema:
--   * every table has a primary key (tables without one are not mirrored)
--   * no rowversion, sql_variant, xml or user-defined types (those columns are left out of the mirror)
--   * datetime2(3) instead of datetime2(7)

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'sales')
    EXEC('CREATE SCHEMA sales');
GO

IF OBJECT_ID('sales.stores') IS NULL
CREATE TABLE sales.stores (
    store_id     int          NOT NULL CONSTRAINT pk_stores PRIMARY KEY,
    store_name   varchar(100) NOT NULL,
    city         varchar(60)  NOT NULL,
    region       varchar(20)  NOT NULL CONSTRAINT ck_stores_region CHECK (region IN ('North', 'South', 'East', 'West', 'Central')),
    opened_on    date         NOT NULL
);
GO

IF OBJECT_ID('sales.customers') IS NULL
CREATE TABLE sales.customers (
    customer_id  int          NOT NULL CONSTRAINT pk_customers PRIMARY KEY,
    email        varchar(200) NOT NULL CONSTRAINT uq_customers_email UNIQUE,
    full_name    varchar(120) NOT NULL,
    city         varchar(60)  NOT NULL,
    region       varchar(20)  NOT NULL CONSTRAINT ck_customers_region CHECK (region IN ('North', 'South', 'East', 'West', 'Central')),
    segment      varchar(20)  NOT NULL CONSTRAINT ck_customers_segment CHECK (segment IN ('Consumer', 'Small Business', 'Corporate')),
    created_at   datetime2(3) NOT NULL CONSTRAINT df_customers_created DEFAULT SYSUTCDATETIME(),
    updated_at   datetime2(3) NOT NULL CONSTRAINT df_customers_updated DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID('sales.products') IS NULL
CREATE TABLE sales.products (
    product_id   int           NOT NULL CONSTRAINT pk_products PRIMARY KEY,
    sku          varchar(20)   NOT NULL CONSTRAINT uq_products_sku UNIQUE,
    product_name varchar(120)  NOT NULL,
    category     varchar(40)   NOT NULL,
    unit_cost    decimal(10,2) NOT NULL CONSTRAINT ck_products_cost CHECK (unit_cost > 0),
    list_price   decimal(10,2) NOT NULL,
    is_active    bit           NOT NULL CONSTRAINT df_products_active DEFAULT 1,
    updated_at   datetime2(3)  NOT NULL CONSTRAINT df_products_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT ck_products_margin CHECK (list_price >= unit_cost)
);
GO

IF OBJECT_ID('sales.orders') IS NULL
CREATE TABLE sales.orders (
    order_id     int          NOT NULL CONSTRAINT pk_orders PRIMARY KEY,
    customer_id  int          NOT NULL CONSTRAINT fk_orders_customer REFERENCES sales.customers (customer_id),
    store_id     int          NOT NULL CONSTRAINT fk_orders_store REFERENCES sales.stores (store_id),
    channel      varchar(20)  NOT NULL CONSTRAINT ck_orders_channel CHECK (channel IN ('Online', 'Store', 'Phone')),
    status       varchar(20)  NOT NULL CONSTRAINT ck_orders_status
                     CHECK (status IN ('Cart', 'Placed', 'Shipped', 'Delivered', 'Cancelled', 'Returned')),
    ordered_at   datetime2(3) NOT NULL,
    updated_at   datetime2(3) NOT NULL CONSTRAINT df_orders_updated DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID('sales.order_lines') IS NULL
CREATE TABLE sales.order_lines (
    order_id     int           NOT NULL CONSTRAINT fk_lines_order REFERENCES sales.orders (order_id) ON DELETE CASCADE,
    line_number  int           NOT NULL,
    product_id   int           NOT NULL CONSTRAINT fk_lines_product REFERENCES sales.products (product_id),
    quantity     int           NOT NULL CONSTRAINT ck_lines_quantity CHECK (quantity > 0),
    unit_price   decimal(10,2) NOT NULL,
    discount_pct decimal(4,3)  NOT NULL CONSTRAINT df_lines_discount DEFAULT 0
                     CONSTRAINT ck_lines_discount CHECK (discount_pct BETWEEN 0 AND 0.5),
    CONSTRAINT pk_order_lines PRIMARY KEY (order_id, line_number)
);
GO

-- One row the latency test keeps updating. The deploy script writes a timestamp here and
-- times how long the new value takes to appear in the OneLake copy.
IF OBJECT_ID('sales.heartbeat') IS NULL
CREATE TABLE sales.heartbeat (
    heartbeat_id int          NOT NULL CONSTRAINT pk_heartbeat PRIMARY KEY,
    sequence_no  int          NOT NULL,
    written_at   datetime2(3) NOT NULL
);
GO

-- updated_at is kept by the database itself, so no application can forget to set it.
CREATE OR ALTER TRIGGER sales.trg_customers_touch ON sales.customers AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    IF UPDATE(updated_at) RETURN;
    UPDATE c SET updated_at = SYSUTCDATETIME()
    FROM sales.customers AS c JOIN inserted AS i ON i.customer_id = c.customer_id;
END;
GO

CREATE OR ALTER TRIGGER sales.trg_products_touch ON sales.products AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    IF UPDATE(updated_at) RETURN;
    UPDATE p SET updated_at = SYSUTCDATETIME()
    FROM sales.products AS p JOIN inserted AS i ON i.product_id = p.product_id;
END;
GO

CREATE OR ALTER TRIGGER sales.trg_orders_touch ON sales.orders AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    IF UPDATE(updated_at) RETURN;
    UPDATE o SET updated_at = SYSUTCDATETIME()
    FROM sales.orders AS o JOIN inserted AS i ON i.order_id = o.order_id;
END;
GO
