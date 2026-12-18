-- DB nguồn: bảng SYNC_* được pipeline đồng bộ, AUDIT_LOG thì không (không khớp regex APP.SYNC_.*).
-- Bảng nào cũng cần PRIMARY KEY (sink upsert/delete theo khoá) và supplemental log ALL COLUMNS
-- (để UPDATE/DELETE trong redo log có đủ giá trị cột).
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE app.sync_customers (
  id          NUMBER(10)     PRIMARY KEY,
  name        VARCHAR2(100)  NOT NULL,
  email       VARCHAR2(200),
  updated_at  TIMESTAMP(6)   DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE TABLE app.sync_orders (
  id           NUMBER(10)     PRIMARY KEY,
  customer_id  NUMBER(10)     NOT NULL,
  amount       NUMBER(12, 2)  NOT NULL,
  status       VARCHAR2(20)   NOT NULL,
  created_at   TIMESTAMP(6)   DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE TABLE app.audit_log (
  id       NUMBER(10)     PRIMARY KEY,
  message  VARCHAR2(400)
);

ALTER TABLE app.sync_customers ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER TABLE app.sync_orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER TABLE app.audit_log ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

INSERT INTO app.sync_customers (id, name, email) VALUES (1, 'Alice', 'alice@example.com');
INSERT INTO app.sync_customers (id, name, email) VALUES (2, 'Bob', 'bob@example.com');
INSERT INTO app.sync_orders (id, customer_id, amount, status) VALUES (100, 1, 250.00, 'NEW');
INSERT INTO app.sync_orders (id, customer_id, amount, status) VALUES (101, 2, 99.90, 'PAID');
INSERT INTO app.audit_log (id, message) VALUES (1, 'not synced');
COMMIT;
