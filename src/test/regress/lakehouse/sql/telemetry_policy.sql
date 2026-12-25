-- telemetry policy layers (spec 19 §4a-gate): SUSET = admin policy via
-- config / ALTER SYSTEM / ALTER DATABASE / ALTER ROLE; superusers may
-- flip per session or delegate SET on the individual parameters.
-- another test may have created the extension; force a library load into
-- THIS backend either way: extension GUCs register per backend at load.
CREATE EXTENSION IF NOT EXISTS lakehouse;
SELECT lakehouse.version();

SHOW lakehouse.telemetry;
SET lakehouse.telemetry = on;
SHOW lakehouse.telemetry;
RESET lakehouse.telemetry;
SHOW lakehouse.telemetry;
SHOW lakehouse.telemetry_max_rows;
-- Both collectors ship off. A local override expires with its transaction.
DO $test$
BEGIN
    IF current_setting('lakehouse.scan_stats_sample_rate') <> '0' THEN
        RAISE EXCEPTION 'scan capture must be opt-in';
    END IF;
    SET LOCAL lakehouse.scan_stats_sample_rate = 0.25;
    IF current_setting('lakehouse.scan_stats_sample_rate') <> '0.25' THEN
        RAISE EXCEPTION 'sample rate override failed';
    END IF;
END
$test$;
DO $test$
BEGIN
    IF current_setting('lakehouse.scan_stats_sample_rate') <> '0' THEN
        RAISE EXCEPTION 'local sample rate leaked';
    END IF;
END
$test$;
