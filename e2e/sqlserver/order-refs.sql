-- Mapping table for the strangler-fig bridge. Not captured by CDC: it's plumbing, not business data.
USE shop;
GO
IF OBJECT_ID('dbo.order_refs') IS NULL
CREATE TABLE dbo.order_refs (
    external_order_id UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,   -- order id in the new Orders API
    order_id          BIGINT NULL REFERENCES dbo.orders(id),   -- legacy order id, null until the order arrives
    paid_at           DATETIME2(3) NULL                         -- set when PaymentCompleted is seen
);
GO
