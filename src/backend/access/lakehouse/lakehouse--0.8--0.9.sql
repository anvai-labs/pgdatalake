-- From 0.8 to 0.9 (2026-12-25): the functions written in SQL and PL/pgSQL
-- use a fixed search_path that ends in pg_temp.
--
-- Most of them had it. These five had none, or one of their own.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.9'" to load this file. \quit

ALTER FUNCTION lakehouse.attach_table(regclass, text, text)
    SET search_path = pg_catalog, pg_temp;
ALTER FUNCTION lakehouse.grant_managed_read(uuid, regrole, oid, text, text, interval)
    SET search_path = pg_catalog, pg_temp;
ALTER FUNCTION lakehouse.revoke_managed_read(uuid, regrole)
    SET search_path = pg_catalog, pg_temp;
ALTER FUNCTION lakehouse.grant_operator_telemetry(text)
    SET search_path = pg_catalog, pg_temp;
ALTER FUNCTION lakehouse.revoke_operator_telemetry()
    SET search_path = pg_catalog, pg_temp;
