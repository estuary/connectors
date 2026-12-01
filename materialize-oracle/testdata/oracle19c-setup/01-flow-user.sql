-- Runs once, as SYSDBA in the CDB root, after the database is created.
-- The test user has only the privileges the connector documents.
ALTER SESSION SET CONTAINER = FREEPDB1;
CREATE USER flow IDENTIFIED BY flowpassword DEFAULT TABLESPACE USERS;
GRANT CREATE SESSION, CREATE TABLE TO flow;
ALTER USER flow QUOTA UNLIMITED ON USERS;
