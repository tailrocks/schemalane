-- Compare catalog metadata without reading the history relation. This runs
-- with pg_catalog first in search_path and the relation locked against DDL.
WITH expected_columns (num, name, type, modifier, required, has_default) AS (
    VALUES
        (1, 'installed_rank', 'int4'::regtype, -1, true, false),
        (2, 'version', 'varchar'::regtype, 54, false, false),
        (3, 'description', 'varchar'::regtype, 204, true, false),
        (4, 'type', 'varchar'::regtype, 24, true, false),
        (5, 'script', 'varchar'::regtype, 1004, true, false),
        (6, 'checksum', 'int4'::regtype, -1, false, false),
        (7, 'installed_by', 'varchar'::regtype, 104, true, false),
        (8, 'installed_on', 'timestamp'::regtype, -1, true, true),
        (9, 'execution_time', 'int4'::regtype, -1, true, false),
        (10, 'success', 'bool'::regtype, -1, true, false)
), columns AS (
    SELECT a.*, t.typcollation
    FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
    WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
), indexes AS (
    SELECT i.indexrelid, i.indisprimary, i.indkey[0] AS num,
           pg_am.amname = 'btree' AND c.relkind = 'i' AND c.reloptions IS NULL
               AND i.indisvalid AND i.indisready AND i.indislive AND i.indimmediate
               AND NOT i.indisexclusion AND NOT i.indisreplident
               AND NOT i.indnullsnotdistinct
               AND i.indisunique = i.indisprimary
               AND i.indnatts = 1 AND i.indnkeyatts = 1
               AND i.indoption[0] = 0 AND i.indcollation[0] = 0
               AND i.indexprs IS NULL AND i.indpred IS NULL
               AND op.opcnamespace = 'pg_catalog'::regnamespace
               AND op.opcname = CASE WHEN i.indisprimary THEN 'int4_ops' ELSE 'bool_ops' END
               AS canonical
    FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
    JOIN pg_am ON pg_am.oid = c.relam
    LEFT JOIN pg_opclass op ON op.oid = i.indclass[0] AND op.opcmethod = c.relam
    WHERE i.indrelid = $1
), constraints AS (
    SELECT k.*, NOT k.condeferrable AND NOT k.condeferred AND k.convalidated
               AND k.conenforced
               AND k.conislocal AND k.coninhcount = 0 AND k.conparentid = 0 AS canonical
    FROM pg_constraint k WHERE k.conrelid = $1
), default_matches AS (
    SELECT CASE WHEN d.adnum = 8 AND NOT EXISTS (
        -- Built-in objects are pinned. Any other dependency beyond the column
        -- itself must be rejected before deparsing the stored expression.
        SELECT 1 FROM pg_depend p
        WHERE p.classid = 'pg_attrdef'::regclass AND p.objid = d.oid AND NOT (
            p.refclassid = 'pg_class'::regclass AND p.refobjid = d.adrelid
            AND p.refobjsubid = d.adnum AND p.deptype = 'a'
        )
    ) THEN pg_get_expr(d.adbin, d.adrelid) = 'now()' ELSE false END AS canonical
    FROM pg_attrdef d WHERE d.adrelid = $1
)
SELECT
    (SELECT c.relpersistence = 'p' AND c.relreplident = 'd' AND c.reloptions IS NULL AND c.reloftype = 0
            AND (am.amname = 'heap' OR (
                c.relam = 0 AND current_setting('server_version_num')::integer < 120000
            ))
     FROM pg_class c LEFT JOIN pg_am am ON am.oid = c.relam WHERE c.oid = $1) IS TRUE
    AND NOT EXISTS (
        SELECT 1 FROM expected_columns e FULL JOIN columns a ON a.attnum = e.num
        WHERE (a.attname = e.name AND a.atttypid = e.type AND a.atttypmod = e.modifier
            AND a.attnotnull = e.required AND a.atthasdef = e.has_default
            AND a.attcollation = a.typcollation AND a.attidentity = ''
            AND a.attgenerated = ''
            AND a.attislocal AND a.attinhcount = 0 AND NOT a.atthasmissing) IS NOT TRUE
    )
    AND (SELECT count(*) = 1 AND bool_and(canonical) FROM default_matches)
    AND (SELECT count(*) FILTER (WHERE indisprimary) = 1
            AND bool_and(canonical IS TRUE)
            AND count(*) FILTER (WHERE NOT indisprimary AND num IS DISTINCT FROM 10) = 0
            AND count(*) FILTER (WHERE NOT indisprimary) <= 1
         FROM indexes)
    -- $2 requires the success index. The owner may create that index when it is
    -- the only missing canonical piece; every other use requires it already.
    AND (NOT $2 OR (
        (SELECT count(*) = 2 FROM indexes)
        AND EXISTS (SELECT 1 FROM indexes WHERE NOT indisprimary AND num = 10)
    ))
    AND (SELECT count(*) = 1 FROM constraints WHERE contype = 'p')
    AND EXISTS (
        SELECT 1 FROM constraints k JOIN indexes i ON i.indexrelid = k.conindid
        WHERE k.contype = 'p' AND k.canonical AND k.conkey = ARRAY[1]::smallint[]
            AND i.indisprimary AND i.num = 1
    )
    -- PostgreSQL 18 began storing regular table NOT NULL constraints here.
    AND NOT EXISTS (SELECT 1 FROM constraints WHERE contype NOT IN ('p', 'n'))
    AND NOT EXISTS (
        SELECT 1 FROM expected_columns e
        WHERE (SELECT count(*) FROM constraints k
               WHERE k.contype = 'n' AND k.canonical AND NOT k.connoinherit
                   AND k.conkey = ARRAY[e.num]::smallint[]) <> CASE
            WHEN e.required AND current_setting('server_version_num')::integer >= 180000 THEN 1
            ELSE 0 END
    )
    AND (SELECT count(*) FROM constraints WHERE contype = 'n') = CASE
        WHEN current_setting('server_version_num')::integer >= 180000
        THEN (SELECT count(*) FROM expected_columns WHERE required) ELSE 0 END
    AND NOT EXISTS (
        SELECT 1 FROM pg_constraint fk
        WHERE fk.confrelid = $1 OR (fk.conrelid = $1 AND fk.contype = 'f')
    )
    AND NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = $1)
    AND NOT EXISTS (SELECT 1 FROM pg_policy WHERE polrelid = $1)
    AND NOT EXISTS (SELECT 1 FROM pg_statistic_ext WHERE stxrelid = $1)
    AND NOT EXISTS (SELECT 1 FROM pg_rewrite WHERE ev_class = $1);
