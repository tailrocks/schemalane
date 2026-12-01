SELECT c.oid, pg_catalog.obj_description(c.oid, 'pg_class') AS marker,
       pg_catalog.current_setting('server_version_num')::pg_catalog.int4 AS server_version,
       COALESCE(
           c.relkind OPERATOR(pg_catalog.=) 'r'
           AND c.relowner OPERATOR(pg_catalog.=) actor.oid
           AND (n.nspowner OPERATOR(pg_catalog.=) actor.oid OR (
               n.nspowner OPERATOR(pg_catalog.=) database_owner.oid
               AND db.datdba OPERATOR(pg_catalog.=) actor.oid
           ))
           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i
                           WHERE i.inhparent OPERATOR(pg_catalog.=) c.oid
                              OR i.inhrelid OPERATOR(pg_catalog.=) c.oid)
           AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid OPERATOR(pg_catalog.=) c.oid)
           AND NOT EXISTS (
               SELECT 1 FROM pg_catalog.pg_constraint k
               WHERE k.confrelid OPERATOR(pg_catalog.=) c.oid
                  OR (k.conrelid OPERATOR(pg_catalog.=) c.oid AND k.contype OPERATOR(pg_catalog.=) 'f')
           )
           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class OPERATOR(pg_catalog.=) c.oid)
           AND NOT EXISTS (
               SELECT 1 FROM pg_catalog.aclexplode(COALESCE(n.nspacl, pg_catalog.acldefault('n', n.nspowner))) a
               WHERE a.grantee OPERATOR(pg_catalog.<>) n.nspowner AND a.privilege_type OPERATOR(pg_catalog.=) 'CREATE'
           )
           AND NOT EXISTS (
               SELECT 1 FROM pg_catalog.aclexplode(COALESCE(c.relacl, pg_catalog.acldefault('r', c.relowner))) a
               WHERE a.grantee OPERATOR(pg_catalog.<>) c.relowner
           )
           AND EXISTS (
               SELECT 1 FROM pg_catalog.pg_attribute a
               JOIN pg_catalog.pg_depend d ON d.refobjid OPERATOR(pg_catalog.=) a.attrelid
                   AND d.refobjsubid OPERATOR(pg_catalog.=) a.attnum AND d.deptype OPERATOR(pg_catalog.=) 'i'
                   AND d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
                   AND d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
                   AND d.objsubid OPERATOR(pg_catalog.=) 0
               JOIN pg_catalog.pg_class s ON s.oid OPERATOR(pg_catalog.=) d.objid
               JOIN pg_catalog.pg_sequence sequence ON sequence.seqrelid OPERATOR(pg_catalog.=) s.oid
               WHERE a.attrelid OPERATOR(pg_catalog.=) c.oid AND a.attname OPERATOR(pg_catalog.=) 'seq'
                 AND NOT a.attisdropped AND a.attidentity OPERATOR(pg_catalog.=) 'a'
                 AND s.relkind OPERATOR(pg_catalog.=) 'S' AND s.relowner OPERATOR(pg_catalog.=) c.relowner
                 AND s.relnamespace OPERATOR(pg_catalog.=) c.relnamespace
                 AND sequence.seqtypid OPERATOR(pg_catalog.=) 'pg_catalog.int8'::pg_catalog.regtype
                 AND sequence.seqstart OPERATOR(pg_catalog.=) 1
                 AND sequence.seqincrement OPERATOR(pg_catalog.=) 1
                 AND sequence.seqmin OPERATOR(pg_catalog.=) 1
                 AND sequence.seqmax OPERATOR(pg_catalog.=) 9223372036854775807
                 AND sequence.seqcache OPERATOR(pg_catalog.=) 1
                 AND NOT sequence.seqcycle
                 AND NOT EXISTS (
                     SELECT 1 FROM pg_catalog.aclexplode(COALESCE(s.relacl, pg_catalog.acldefault('S', s.relowner))) x
                     WHERE x.grantee OPERATOR(pg_catalog.<>) s.relowner
                 )
           )
           AND NOT EXISTS (
               SELECT 1 FROM pg_catalog.pg_attribute a CROSS JOIN LATERAL pg_catalog.aclexplode(a.attacl) x
               WHERE a.attrelid OPERATOR(pg_catalog.=) c.oid AND x.grantee OPERATOR(pg_catalog.<>) c.relowner
           ),
           false
       ) AS trusted
FROM (SELECT pg_catalog.to_regclass($1::pg_catalog.text) AS oid) target
LEFT JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) target.oid
LEFT JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
JOIN pg_catalog.pg_roles actor ON actor.rolname OPERATOR(pg_catalog.=) current_user
JOIN pg_catalog.pg_database db ON db.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
LEFT JOIN pg_catalog.pg_roles database_owner ON database_owner.rolname OPERATOR(pg_catalog.=) 'pg_database_owner';
