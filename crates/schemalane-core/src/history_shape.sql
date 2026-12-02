-- Compare catalog metadata without reading the history relation. This runs
-- with pg_catalog first in search_path and the relation locked against DDL.
WITH expected_columns (num, name, type, modifier, required, has_default) AS (
    VALUES
        (1, 'installed_rank', 'pg_catalog.int4'::pg_catalog.regtype, -1, true, false),
        (2, 'version', 'pg_catalog.varchar'::pg_catalog.regtype, 54, false, false),
        (3, 'description', 'pg_catalog.varchar'::pg_catalog.regtype, 204, true, false),
        (4, 'type', 'pg_catalog.varchar'::pg_catalog.regtype, 24, true, false),
        (5, 'script', 'pg_catalog.varchar'::pg_catalog.regtype, 1004, true, false),
        (6, 'checksum', 'pg_catalog.int4'::pg_catalog.regtype, -1, false, false),
        (7, 'installed_by', 'pg_catalog.varchar'::pg_catalog.regtype, 104, true, false),
        (8, 'installed_on', 'pg_catalog.timestamp'::pg_catalog.regtype, -1, true, true),
        (9, 'execution_time', 'pg_catalog.int4'::pg_catalog.regtype, -1, true, false),
        (10, 'success', 'pg_catalog.bool'::pg_catalog.regtype, -1, true, false)
), columns AS (
    SELECT a.*, t.typcollation
    FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) a.atttypid
    WHERE a.attrelid OPERATOR(pg_catalog.=) $1 AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped
), indexes AS (
    SELECT i.indexrelid, i.indisprimary, i.indkey[0] AS num,
           pg_am.amname OPERATOR(pg_catalog.=) 'btree' AND c.relkind OPERATOR(pg_catalog.=) 'i' AND c.reloptions IS NULL
               AND i.indisvalid AND i.indisready AND i.indislive AND i.indimmediate
               AND NOT i.indisexclusion AND NOT i.indisreplident
               AND NOT i.indnullsnotdistinct
               AND i.indisunique OPERATOR(pg_catalog.=) i.indisprimary
               AND i.indnatts OPERATOR(pg_catalog.=) 1 AND i.indnkeyatts OPERATOR(pg_catalog.=) 1
               AND i.indoption[0] OPERATOR(pg_catalog.=) 0 AND i.indcollation[0] OPERATOR(pg_catalog.=) 0
               AND i.indexprs IS NULL AND i.indpred IS NULL
               AND op.opcnamespace OPERATOR(pg_catalog.=) 'pg_catalog'::pg_catalog.regnamespace
               AND op.opcname OPERATOR(pg_catalog.=) CASE WHEN i.indisprimary THEN 'int4_ops' ELSE 'bool_ops' END
               AS canonical
    FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) i.indexrelid
    JOIN pg_catalog.pg_am ON pg_am.oid OPERATOR(pg_catalog.=) c.relam
    LEFT JOIN pg_catalog.pg_opclass op ON op.oid OPERATOR(pg_catalog.=) i.indclass[0]
        AND op.opcmethod OPERATOR(pg_catalog.=) c.relam
    WHERE i.indrelid OPERATOR(pg_catalog.=) $1
), constraints AS (
    SELECT k.*, NOT k.condeferrable AND NOT k.condeferred AND k.convalidated
               AND k.conenforced
               AND k.conislocal AND k.coninhcount OPERATOR(pg_catalog.=) 0 AND k.conparentid OPERATOR(pg_catalog.=) 0 AS canonical
    FROM pg_catalog.pg_constraint k WHERE k.conrelid OPERATOR(pg_catalog.=) $1
), default_matches AS (
    SELECT CASE WHEN d.adnum OPERATOR(pg_catalog.=) 8 AND NOT EXISTS (
        -- Built-in objects are pinned. Any other dependency beyond the column
        -- itself must be rejected before deparsing the stored expression.
        SELECT 1 FROM pg_catalog.pg_depend p
        WHERE p.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_attrdef'::pg_catalog.regclass
          AND p.objid OPERATOR(pg_catalog.=) d.oid AND NOT (
            p.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
            AND p.refobjid OPERATOR(pg_catalog.=) d.adrelid
            AND p.refobjsubid OPERATOR(pg_catalog.=) d.adnum AND p.deptype OPERATOR(pg_catalog.=) 'a'
        )
    ) THEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) OPERATOR(pg_catalog.=) 'now()' ELSE false END AS canonical
    FROM pg_catalog.pg_attrdef d WHERE d.adrelid OPERATOR(pg_catalog.=) $1
)
SELECT
    (SELECT c.relpersistence OPERATOR(pg_catalog.=) 'p' AND c.relreplident OPERATOR(pg_catalog.=) 'd'
            AND c.reloptions IS NULL AND c.reloftype OPERATOR(pg_catalog.=) 0
            AND (am.amname OPERATOR(pg_catalog.=) 'heap' OR (
                c.relam OPERATOR(pg_catalog.=) 0
                AND pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.<) 120000
            ))
     FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_am am ON am.oid OPERATOR(pg_catalog.=) c.relam
     WHERE c.oid OPERATOR(pg_catalog.=) $1) IS TRUE
    AND NOT EXISTS (
        SELECT 1 FROM expected_columns e FULL JOIN columns a ON a.attnum OPERATOR(pg_catalog.=) e.num
        WHERE (a.attname OPERATOR(pg_catalog.=) e.name AND a.atttypid OPERATOR(pg_catalog.=) e.type
            AND a.atttypmod OPERATOR(pg_catalog.=) e.modifier
            AND a.attnotnull OPERATOR(pg_catalog.=) e.required AND a.atthasdef OPERATOR(pg_catalog.=) e.has_default
            AND a.attcollation OPERATOR(pg_catalog.=) a.typcollation
            AND a.attidentity OPERATOR(pg_catalog.=) ''
            AND a.attgenerated OPERATOR(pg_catalog.=) ''
            AND a.attislocal AND a.attinhcount OPERATOR(pg_catalog.=) 0 AND NOT a.atthasmissing) IS NOT TRUE
    )
    AND (SELECT pg_catalog.count(*) OPERATOR(pg_catalog.=) 1 AND pg_catalog.bool_and(canonical) FROM default_matches)
    AND (SELECT pg_catalog.count(*) FILTER (WHERE indisprimary) OPERATOR(pg_catalog.=) 1
            AND pg_catalog.bool_and(canonical IS TRUE)
            AND pg_catalog.count(*) FILTER (WHERE NOT indisprimary AND (num OPERATOR(pg_catalog.=) 10) IS NOT TRUE) OPERATOR(pg_catalog.=) 0
            AND pg_catalog.count(*) FILTER (WHERE NOT indisprimary) OPERATOR(pg_catalog.<=) 1
         FROM indexes)
    -- $2 requires the success index. The owner may create that index when it is
    -- the only missing canonical piece; every other use requires it already.
    AND (NOT $2 OR (
        (SELECT pg_catalog.count(*) OPERATOR(pg_catalog.=) 2 FROM indexes)
        AND EXISTS (SELECT 1 FROM indexes WHERE NOT indisprimary AND num OPERATOR(pg_catalog.=) 10)
    ))
    AND (SELECT pg_catalog.count(*) OPERATOR(pg_catalog.=) 1 FROM constraints WHERE contype OPERATOR(pg_catalog.=) 'p')
    AND EXISTS (
        SELECT 1 FROM constraints k JOIN indexes i ON i.indexrelid OPERATOR(pg_catalog.=) k.conindid
        WHERE k.contype OPERATOR(pg_catalog.=) 'p' AND k.canonical
            AND k.conkey OPERATOR(pg_catalog.=) ARRAY[1]::pg_catalog.int2[]
            AND i.indisprimary AND i.num OPERATOR(pg_catalog.=) 1
    )
    -- PostgreSQL 18 began storing regular table NOT NULL constraints here.
    AND NOT EXISTS (SELECT 1 FROM constraints WHERE contype OPERATOR(pg_catalog.<>) 'p' AND contype OPERATOR(pg_catalog.<>) 'n')
    AND NOT EXISTS (
        SELECT 1 FROM expected_columns e
        WHERE (SELECT pg_catalog.count(*) FROM constraints k
               WHERE k.contype OPERATOR(pg_catalog.=) 'n' AND k.canonical AND NOT k.connoinherit
                   AND k.conkey OPERATOR(pg_catalog.=) ARRAY[e.num]::pg_catalog.int2[]) OPERATOR(pg_catalog.<>) CASE
            WHEN e.required AND pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.>=) 180000 THEN 1
            ELSE 0 END
    )
    AND (SELECT pg_catalog.count(*) FROM constraints WHERE contype OPERATOR(pg_catalog.=) 'n') OPERATOR(pg_catalog.=) CASE
        WHEN pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.>=) 180000
        THEN (SELECT pg_catalog.count(*) FROM expected_columns WHERE required) ELSE 0 END
    AND NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint fk
        WHERE fk.confrelid OPERATOR(pg_catalog.=) $1 OR (fk.conrelid OPERATOR(pg_catalog.=) $1 AND fk.contype OPERATOR(pg_catalog.=) 'f')
    )
    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger WHERE tgrelid OPERATOR(pg_catalog.=) $1)
    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_policy WHERE polrelid OPERATOR(pg_catalog.=) $1)
    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_statistic_ext WHERE stxrelid OPERATOR(pg_catalog.=) $1)
    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite WHERE ev_class OPERATOR(pg_catalog.=) $1);
