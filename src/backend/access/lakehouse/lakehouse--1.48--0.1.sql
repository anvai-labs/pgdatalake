-- From 1.48, the last experimental version, to 0.1 (2026-12-17).
--
-- Version 0.1 collapses the experimental versions 1.0 through 1.48 into one
-- install script whose objects are exactly 1.48's (lakehouse--0.1.sql), so
-- an installation at 1.48 moves to 0.1 without a change. An installation
-- below 1.48 updates to 1.48 with the binaries that still carry those
-- scripts first, or is recreated.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.1'" to load this file. \quit
