-- The stored procedures the order application calls. The simulator only ever changes data
-- through these, so the rules a real app would enforce (valid status moves, prices taken
-- at order time) live in the database and every change lands in the mirror the same way.

IF NOT EXISTS (SELECT 1 FROM sys.sequences WHERE name = 'order_id_seq' AND schema_id = SCHEMA_ID('sales'))
    CREATE SEQUENCE sales.order_id_seq AS int START WITH 1000001 INCREMENT BY 1;
GO

-- Creates an order with its lines. @lines is JSON: [{"product_id": 3, "quantity": 2, "discount_pct": 0.1}]
-- The line price is the product's list price at this moment, so later price changes never
-- rewrite old orders. A 'Cart' order is one the customer has not checked out yet.
CREATE OR ALTER PROCEDURE sales.usp_place_order
    @customer_id int,
    @store_id    int,
    @channel     varchar(20),
    @lines       nvarchar(max),
    @status      varchar(20) = 'Placed',
    @order_id    int = NULL OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF @status NOT IN ('Cart', 'Placed')
        THROW 51000, 'A new order starts as Cart or Placed.', 1;

    SET @order_id = NEXT VALUE FOR sales.order_id_seq;

    BEGIN TRANSACTION;
        INSERT INTO sales.orders (order_id, customer_id, store_id, channel, status, ordered_at)
        VALUES (@order_id, @customer_id, @store_id, @channel, @status, SYSUTCDATETIME());

        INSERT INTO sales.order_lines (order_id, line_number, product_id, quantity, unit_price, discount_pct)
        SELECT @order_id,
               ROW_NUMBER() OVER (ORDER BY (SELECT NULL)),
               j.product_id, j.quantity, p.list_price, ISNULL(j.discount_pct, 0)
        FROM OPENJSON(@lines) WITH (product_id int, quantity int, discount_pct decimal(4,3)) AS j
        JOIN sales.products AS p ON p.product_id = j.product_id AND p.is_active = 1;

        IF @@ROWCOUNT = 0
            THROW 51001, 'An order needs at least one line with an active product.', 1;
    COMMIT TRANSACTION;
END;
GO

-- Moves an order along its life cycle. Anything else is refused, the way the real app would.
--   Cart -> Placed, Placed -> Shipped or Cancelled, Shipped -> Delivered, Delivered -> Returned
CREATE OR ALTER PROCEDURE sales.usp_set_order_status
    @order_id int,
    @status   varchar(20)
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @current varchar(20) = (SELECT status FROM sales.orders WHERE order_id = @order_id);
    IF @current IS NULL
        THROW 51002, 'Order not found.', 1;
    IF NOT (   (@current = 'Cart'      AND @status = 'Placed')
            OR (@current = 'Placed'    AND @status IN ('Shipped', 'Cancelled'))
            OR (@current = 'Shipped'   AND @status = 'Delivered')
            OR (@current = 'Delivered' AND @status = 'Returned'))
        THROW 51003, 'That status change is not allowed.', 1;

    UPDATE sales.orders SET status = @status WHERE order_id = @order_id;
END;
GO

-- A customer moves house. Reports care about this, so the gold layer keeps the history.
CREATE OR ALTER PROCEDURE sales.usp_move_customer
    @customer_id int,
    @city        varchar(60),
    @region      varchar(20)
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE sales.customers SET city = @city, region = @region WHERE customer_id = @customer_id;
END;
GO

-- A customer corrects their email. This is a fix, not a change in history.
CREATE OR ALTER PROCEDURE sales.usp_fix_email
    @customer_id int,
    @email       varchar(200)
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE sales.customers SET email = @email WHERE customer_id = @customer_id;
END;
GO

CREATE OR ALTER PROCEDURE sales.usp_change_price
    @product_id int,
    @list_price decimal(10,2)
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE sales.products SET list_price = @list_price WHERE product_id = @product_id;
END;
GO

-- Abandoned carts are deleted outright, so the mirror sees real hard deletes.
CREATE OR ALTER PROCEDURE sales.usp_purge_carts
    @older_than_minutes int = 0
AS
BEGIN
    SET NOCOUNT ON;
    DELETE FROM sales.orders
    WHERE status = 'Cart'
      AND ordered_at < DATEADD(minute, -@older_than_minutes, SYSUTCDATETIME());
    SELECT @@ROWCOUNT AS carts_deleted;
END;
GO

CREATE OR ALTER PROCEDURE sales.usp_beat
    @sequence_no int
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE sales.heartbeat SET sequence_no = @sequence_no, written_at = SYSUTCDATETIME() WHERE heartbeat_id = 1;
    IF @@ROWCOUNT = 0
        INSERT INTO sales.heartbeat (heartbeat_id, sequence_no, written_at) VALUES (1, @sequence_no, SYSUTCDATETIME());
END;
GO
