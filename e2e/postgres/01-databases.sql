-- One Postgres for the demo, one database per owner: orders and payments for the .NET services
-- ("orders" comes from POSTGRES_DB), serving for the CDC pipeline's read model.
CREATE DATABASE payments;
CREATE DATABASE serving;
\connect serving
\i /e2e-sql/serving.sql
