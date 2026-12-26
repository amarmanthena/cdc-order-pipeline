-- Source OLTP schema with Change Data Capture enabled.
IF DB_ID('shop') IS NULL CREATE DATABASE shop;
GO
USE shop;
GO
IF OBJECT_ID('dbo.customers') IS NULL
CREATE TABLE dbo.customers (
    id         BIGINT IDENTITY PRIMARY KEY,
    name       NVARCHAR(200) NOT NULL,
    email      NVARCHAR(320) NOT NULL UNIQUE,
    tier       VARCHAR(20)   NOT NULL DEFAULT 'STANDARD',
    updated_at DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
IF OBJECT_ID('dbo.orders') IS NULL
CREATE TABLE dbo.orders (
    id          BIGINT IDENTITY PRIMARY KEY,
    customer_id BIGINT        NOT NULL REFERENCES dbo.customers(id),
    status      VARCHAR(20)   NOT NULL DEFAULT 'PLACED',
    amount      DECIMAL(12,2) NOT NULL,
    created_at  DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at  DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = 'shop' AND is_cdc_enabled = 1)
    EXEC sys.sp_cdc_enable_db;
GO
IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('dbo.customers'))
    EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'customers', @role_name = NULL;
IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('dbo.orders'))
    EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'orders', @role_name = NULL;
GO
IF NOT EXISTS (SELECT 1 FROM dbo.customers)
INSERT INTO dbo.customers (name, email, tier) VALUES
    ('Ada Lovelace', 'ada@example.com', 'GOLD'),
    ('Alan Turing',  'alan@example.com', 'STANDARD'),
    ('Grace Hopper', 'grace@example.com', 'PLATINUM');
GO
