-- Inspect the catalogs before any statements read or write the sidecar itself.
WITH expected_columns (num, name, type, modifier, required) AS (
    VALUES
        (1, 'seq', 'pg_catalog.int8'::pg_catalog.regtype, -1, true),
        (2, 'version', 'pg_catalog.varchar'::pg_catalog.regtype, 54, true),
        (3, 'migration_checksum', 'pg_catalog.int4'::pg_catalog.regtype, -1, false),
        (4, 'script', 'pg_catalog.varchar'::pg_catalog.regtype, 1004, true),
        (5, 'statement_ordinal', 'pg_catalog.int4'::pg_catalog.regtype, -1, true),
        (6, 'item_ordinal', 'pg_catalog.int4'::pg_catalog.regtype, -1, true),
        (7, 'kind', 'pg_catalog.varchar'::pg_catalog.regtype, 24, true),
        (8, 'relation_schema', 'pg_catalog.varchar'::pg_catalog.regtype, 204, false),
        (9, 'relation_name', 'pg_catalog.varchar'::pg_catalog.regtype, 204, true),
        (10, 'referenced_relation', 'pg_catalog.varchar'::pg_catalog.regtype, 204, false),
        (11, 'object_name', 'pg_catalog.varchar'::pg_catalog.regtype, 204, false),
        (12, 'resolved_name', 'pg_catalog.varchar'::pg_catalog.regtype, 204, false),
        (13, 'sql', 'pg_catalog.text'::pg_catalog.regtype, -1, true),
        (14, 'status', 'pg_catalog.varchar'::pg_catalog.regtype, 14, true),
        (15, 'installed_by', 'pg_catalog.varchar'::pg_catalog.regtype, 104, true),
        (16, 'created_on', 'pg_catalog.timestamp'::pg_catalog.regtype, -1, true),
        (17, 'applied_on', 'pg_catalog.timestamp'::pg_catalog.regtype, -1, false),
        (18, 'execution_time', 'pg_catalog.int4'::pg_catalog.regtype, -1, false),
        (19, 'flushed', 'pg_catalog.bool'::pg_catalog.regtype, -1, true),
        (20, 'idents', 'pg_catalog.text[]'::pg_catalog.regtype, -1, true),
        (21, 'staged_oid', 'pg_catalog.oid'::pg_catalog.regtype, -1, false),
        (22, 'created_oid', 'pg_catalog.oid'::pg_catalog.regtype, -1, false),
        (23, 'index_started', 'pg_catalog.bool'::pg_catalog.regtype, -1, true),
        (24, 'index_oid', 'pg_catalog.oid'::pg_catalog.regtype, -1, false),
        (25, 'search_path', 'pg_catalog.text'::pg_catalog.regtype, -1, true),
        (26, 'semantic_settings', 'pg_catalog.text[]'::pg_catalog.regtype, -1, true),
        (27, 'target_schema', 'pg_catalog.text'::pg_catalog.regtype, -1, true)
), columns AS (
    SELECT a.*, t.typcollation
    FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) a.atttypid
    WHERE a.attrelid OPERATOR(pg_catalog.=) $1 AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped
), expected_defaults (num, expression, qualified_expression) AS (
    VALUES (14, '''pending''::character varying', NULL),
           (16, 'now()', 'pg_catalog.now()'),
           (19, 'false', NULL),
           (20, '''{}''::text[]', '''{}''::pg_catalog.text[]'),
           (23, 'false', NULL)
), defaults AS (
    SELECT d.adnum, CASE WHEN NOT EXISTS (
        -- Do not deparse expressions with dependencies on non-pinned objects.
        SELECT 1 FROM pg_catalog.pg_depend p
        WHERE p.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_attrdef'::pg_catalog.regclass AND p.objid OPERATOR(pg_catalog.=) d.oid
          AND NOT (p.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
                   AND p.refobjid OPERATOR(pg_catalog.=) d.adrelid AND p.refobjsubid OPERATOR(pg_catalog.=) d.adnum AND p.deptype OPERATOR(pg_catalog.=) 'a')
    ) THEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) END AS expression
    FROM pg_catalog.pg_attrdef d WHERE d.adrelid OPERATOR(pg_catalog.=) $1
), indexes AS (
    SELECT i.*,
           am.amname OPERATOR(pg_catalog.=) 'btree' AND c.relkind OPERATOR(pg_catalog.=) 'i' AND c.reloptions IS NULL
               AND i.indisvalid AND i.indisready AND i.indislive AND i.indimmediate
               AND i.indisunique AND NOT i.indisexclusion AND NOT i.indisreplident
               AND NOT i.indnullsnotdistinct
               AND i.indnatts OPERATOR(pg_catalog.=) i.indnkeyatts AND i.indexprs IS NULL AND i.indpred IS NULL
               AS canonical
    FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) i.indexrelid
    JOIN pg_catalog.pg_am am ON am.oid OPERATOR(pg_catalog.=) c.relam
    WHERE i.indrelid OPERATOR(pg_catalog.=) $1
), expected_index_columns (is_primary, pos, num, opclass) AS (
    VALUES (true, 0, 1, 'int8_ops'), (false, 0, 4, 'text_ops'),
           (false, 1, 5, 'int4_ops'), (false, 2, 6, 'int4_ops')
), constraints AS (
    SELECT k.*, NOT k.condeferrable AND NOT k.condeferred AND k.convalidated
               AND k.conenforced
               AND k.conislocal AND k.coninhcount OPERATOR(pg_catalog.=) 0 AND k.conparentid OPERATOR(pg_catalog.=) 0 AS canonical
    FROM pg_catalog.pg_constraint k WHERE k.conrelid OPERATOR(pg_catalog.=) $1
)
SELECT
    (SELECT c.relpersistence OPERATOR(pg_catalog.=) 'p' AND c.relreplident OPERATOR(pg_catalog.=) 'd' AND c.reloptions IS NULL
            AND c.reloftype OPERATOR(pg_catalog.=) 0 AND NOT c.relispartition AND (am.amname OPERATOR(pg_catalog.=) 'heap' OR (
                c.relam OPERATOR(pg_catalog.=) 0 AND $2 OPERATOR(pg_catalog.<) 120000
            ))
     FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_am am ON am.oid OPERATOR(pg_catalog.=) c.relam
     WHERE c.oid OPERATOR(pg_catalog.=) $1) IS TRUE
    AND NOT EXISTS (
        SELECT 1 FROM expected_columns e FULL JOIN columns a ON a.attnum OPERATOR(pg_catalog.=) e.num
        LEFT JOIN expected_defaults d ON d.num OPERATOR(pg_catalog.=) e.num
        WHERE (a.attname OPERATOR(pg_catalog.=) e.name AND a.atttypid OPERATOR(pg_catalog.=) e.type AND a.atttypmod OPERATOR(pg_catalog.=) e.modifier
            AND a.attnotnull OPERATOR(pg_catalog.=) e.required AND a.atthasdef OPERATOR(pg_catalog.=) (d.num IS NOT NULL)
            AND a.attcollation OPERATOR(pg_catalog.=) a.typcollation
            AND a.attidentity OPERATOR(pg_catalog.=) CASE WHEN e.num OPERATOR(pg_catalog.=) 1 THEN 'a' ELSE '' END::pg_catalog."char"
            AND a.attgenerated OPERATOR(pg_catalog.=) '' AND a.attislocal AND a.attinhcount OPERATOR(pg_catalog.=) 0 AND NOT a.atthasmissing)
            IS NOT TRUE
    )
    AND NOT EXISTS (
        SELECT 1 FROM expected_defaults e FULL JOIN defaults d ON d.adnum OPERATOR(pg_catalog.=) e.num
        WHERE (d.expression OPERATOR(pg_catalog.=) e.expression
            OR d.expression OPERATOR(pg_catalog.=) e.qualified_expression) IS NOT TRUE
    )
    AND (SELECT pg_catalog.count(*) OPERATOR(pg_catalog.=) 2
            AND pg_catalog.count(*) FILTER (WHERE indisprimary AND indnkeyatts OPERATOR(pg_catalog.=) 1) OPERATOR(pg_catalog.=) 1
            AND pg_catalog.count(*) FILTER (WHERE NOT indisprimary AND indnkeyatts OPERATOR(pg_catalog.=) 3) OPERATOR(pg_catalog.=) 1
            AND pg_catalog.bool_and(canonical IS TRUE) FROM indexes)
    AND NOT EXISTS (
        SELECT 1 FROM expected_index_columns e JOIN indexes i ON i.indisprimary OPERATOR(pg_catalog.=) e.is_primary
        JOIN columns a ON a.attnum OPERATOR(pg_catalog.=) e.num
        LEFT JOIN pg_catalog.pg_opclass op ON op.oid OPERATOR(pg_catalog.=) i.indclass[e.pos]
        WHERE (i.indkey[e.pos] OPERATOR(pg_catalog.=) e.num AND i.indoption[e.pos] OPERATOR(pg_catalog.=) 0
            AND i.indcollation[e.pos] OPERATOR(pg_catalog.=) a.attcollation
            AND op.opcnamespace OPERATOR(pg_catalog.=) 'pg_catalog'::pg_catalog.regnamespace AND op.opcname OPERATOR(pg_catalog.=) e.opclass)
            IS NOT TRUE
    )
    AND (SELECT pg_catalog.count(*) OPERATOR(pg_catalog.=) 2 FROM constraints WHERE contype OPERATOR(pg_catalog.=) 'p' OR contype OPERATOR(pg_catalog.=) 'u')
    AND (SELECT pg_catalog.count(*) OPERATOR(pg_catalog.=) 2 FROM constraints k JOIN indexes i ON i.indexrelid OPERATOR(pg_catalog.=) k.conindid
         WHERE k.canonical AND (
             (k.contype OPERATOR(pg_catalog.=) 'p' AND i.indisprimary AND k.conkey OPERATOR(pg_catalog.=) ARRAY[1]::pg_catalog.int2[])
             OR (k.contype OPERATOR(pg_catalog.=) 'u' AND NOT i.indisprimary AND k.conkey OPERATOR(pg_catalog.=) ARRAY[4, 5, 6]::pg_catalog.int2[])
         ))
    -- PostgreSQL 18 began storing regular table NOT NULL constraints here.
    AND NOT EXISTS (SELECT 1 FROM constraints WHERE contype OPERATOR(pg_catalog.<>) 'p'
                      AND contype OPERATOR(pg_catalog.<>) 'u' AND contype OPERATOR(pg_catalog.<>) 'n')
    AND NOT EXISTS (
        SELECT 1 FROM expected_columns e
        WHERE (SELECT pg_catalog.count(*) FROM constraints k
               WHERE k.contype OPERATOR(pg_catalog.=) 'n' AND k.canonical AND NOT k.connoinherit
                   AND k.conkey OPERATOR(pg_catalog.=) ARRAY[e.num]::pg_catalog.int2[]) OPERATOR(pg_catalog.<>) CASE
            WHEN e.required AND $2 OPERATOR(pg_catalog.>=) 180000 THEN 1 ELSE 0 END
    )
    AND (SELECT pg_catalog.count(*) FROM constraints WHERE contype OPERATOR(pg_catalog.=) 'n') OPERATOR(pg_catalog.=) CASE
        WHEN $2 OPERATOR(pg_catalog.>=) 180000 THEN (SELECT pg_catalog.count(*) FROM expected_columns WHERE required)
        ELSE 0 END
    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_policy WHERE polrelid OPERATOR(pg_catalog.=) $1)
    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_statistic_ext WHERE stxrelid OPERATOR(pg_catalog.=) $1);
