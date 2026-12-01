-- Runs once, as SYSDBA in the CDB root. The image's XEPDB1 also serves the
-- FREEPDB1 service name. The test user has only the privileges the connector
-- documents.
ALTER SESSION SET CONTAINER = XEPDB1;
CREATE USER flow IDENTIFIED BY flowpassword DEFAULT TABLESPACE USERS;
GRANT CREATE SESSION, CREATE TABLE TO flow;
ALTER USER flow QUOTA UNLIMITED ON USERS;
