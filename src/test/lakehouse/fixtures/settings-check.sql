-- Run in a fresh superuser connection to a disposable preloaded cluster.
-- Exercise the actual assign hooks. Do not execute data queries at the limits.
CREATE TEMP TABLE setting_defaults AS
    SELECT name, setting, vartype, enumvals, min_val, max_val
    FROM pg_settings WHERE name LIKE 'lakehouse.%' AND context IN ('user', 'superuser');

BEGIN;
DO $$
DECLARE
    opt record;
    candidate text;
    applied text;
    cases integer := 0;
BEGIN
    IF NOT EXISTS (SELECT FROM setting_defaults WHERE name = 'lakehouse.metadata_validation_ttl_sec') THEN
        RAISE EXCEPTION 'preload the updated module before checking settings';
    END IF;
    FOR opt IN SELECT * FROM setting_defaults ORDER BY name LOOP
        FOR candidate IN
            SELECT DISTINCT unnest(CASE
                WHEN opt.vartype = 'enum' THEN opt.enumvals
                WHEN opt.vartype = 'bool' THEN ARRAY['on', 'off']
                WHEN opt.vartype IN ('integer', 'real') THEN ARRAY[opt.min_val, opt.max_val]
                WHEN opt.name = 'lakehouse.instance_cache_dirs' THEN ARRAY['none', '']
                ELSE ARRAY[NULL::text]
            END)
        LOOP
            IF candidate IS NULL THEN
                RAISE EXCEPTION 'missing test values for %', opt.name;
            END IF;
            PERFORM set_config(opt.name, candidate, true);
            SELECT setting INTO STRICT applied FROM pg_settings WHERE name = opt.name;
            IF opt.vartype IN ('integer', 'real') THEN
                IF applied::numeric IS DISTINCT FROM candidate::numeric THEN
                    RAISE EXCEPTION 'numeric setting did not round trip for %', opt.name;
                END IF;
            ELSIF applied IS DISTINCT FROM candidate THEN
                RAISE EXCEPTION 'setting did not round trip for %', opt.name;
            END IF;
            cases := cases + 1;
        END LOOP;
    END LOOP;
    RAISE NOTICE '% values checked for % session settings', cases, (SELECT count(*) FROM setting_defaults);
END $$;
ROLLBACK;

DO $$
BEGIN
    IF EXISTS (SELECT FROM setting_defaults d LEFT JOIN pg_settings s USING (name)
               WHERE s.setting IS DISTINCT FROM d.setting) THEN
        RAISE EXCEPTION 'session setting changed after ROLLBACK';
    END IF;
END $$;
DROP TABLE pg_temp.setting_defaults;
