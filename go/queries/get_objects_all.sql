-- Copyright (c) 2025 ADBC Drivers Contributors
--
-- This file has been modified from its original version, which is
-- under the Apache License:
--
-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

WITH show_columns AS (
    SELECT
        "database_name" table_catalog,
        "schema_name" table_schema,
        "table_name" table_name,
        "column_name" column_name,
        TRY_PARSE_JSON("data_type") AS type_info
    FROM TABLE(RESULT_SCAN(:SHOW_COLUMNS_QUERY_ID))
    WHERE "database_name" ILIKE :CATALOG ESCAPE '!' AND "schema_name" ILIKE :DB_SCHEMA ESCAPE '!' AND "table_name" ILIKE :TABLE ESCAPE '!' AND "column_name" ILIKE :COLUMN ESCAPE '!'
),
columns AS (
    SELECT
        c.table_catalog,
        c.table_schema,
        c.table_name,
        ARRAY_AGG({
            'column_name': c.column_name,
            'ordinal_position': c.ordinal_position,
            'remarks': c.comment,
            'xdbc_type_name': c.data_type,
            'xdbc_is_nullable': c.is_nullable,
            'xdbc_nullable': c.is_nullable::boolean::int,
            'xdbc_column_def': c.column_default,
            'xdbc_is_autoincrement': c.is_identity = 'YES',
            'xdbc_is_generatedcolumn': c.kind IN ('VIRTUAL_COLUMN', 'VIRTUAL_COLUMN_MATERIALIZED'),
            'xdbc_column_size': CASE c.data_type
                WHEN 'BINARY' THEN sc.type_info:"byteLength"::int
                WHEN 'VECTOR' THEN sc.type_info:"dimension"::int
                ELSE COALESCE(c.character_maximum_length, c.numeric_precision)
            END,
            'xdbc_char_octet_length': IFF(c.data_type = 'BINARY', sc.type_info:"byteLength"::int, c.character_octet_length),
            'xdbc_decimal_digits': COALESCE(c.numeric_scale, c.datetime_precision),
            'xdbc_num_prec_radix': c.numeric_precision_radix
        }) WITHIN GROUP (ORDER BY ordinal_position) table_columns,
    FROM information_schema.columns c
    LEFT JOIN show_columns sc
      ON c.table_catalog = sc.table_catalog
     AND c.table_schema = sc.table_schema
     AND c.table_name = sc.table_name
     AND c.column_name = sc.column_name
    WHERE c.table_catalog ILIKE :CATALOG ESCAPE '!' AND c.table_schema ILIKE :DB_SCHEMA ESCAPE '!' AND c.table_name ILIKE :TABLE ESCAPE '!' AND c.column_name ILIKE :COLUMN ESCAPE '!'
    GROUP BY c.table_catalog, c.table_schema, c.table_name
),
pk_constraints AS (
    SELECT
        "database_name" table_catalog,
        "schema_name" table_schema,
        "table_name" table_name,
        "constraint_name" constraint_name,
        'PRIMARY KEY' constraint_type,
        ARRAY_AGG("column_name") WITHIN GROUP (ORDER BY "key_sequence") constraint_column_names,
        [] constraint_column_usage,
    FROM TABLE(RESULT_SCAN(:PK_QUERY_ID))
    WHERE table_catalog ILIKE :CATALOG ESCAPE '!' AND table_schema ILIKE :DB_SCHEMA ESCAPE '!' AND table_name ILIKE :TABLE ESCAPE '!'
    GROUP BY table_catalog, table_schema, table_name, "constraint_name"
),
unique_constraints AS (
    SELECT
        "database_name" table_catalog,
        "schema_name" table_schema,
        "table_name" table_name,
        "constraint_name" constraint_name,
        'UNIQUE' constraint_type,
        ARRAY_AGG("column_name") WITHIN GROUP (ORDER BY "key_sequence") constraint_column_names,
        [] constraint_column_usage,
    FROM TABLE(RESULT_SCAN(:UNIQUE_QUERY_ID))
    WHERE table_catalog ILIKE :CATALOG ESCAPE '!' AND table_schema ILIKE :DB_SCHEMA ESCAPE '!' AND table_name ILIKE :TABLE ESCAPE '!'
    GROUP BY table_catalog, table_schema, table_name, "constraint_name"
),
fk_constraints AS (
    SELECT
        "fk_database_name" table_catalog,
        "fk_schema_name" table_schema,
        "fk_table_name" table_name,
        "fk_name" constraint_name,
        'FOREIGN KEY' constraint_type,
        ARRAY_AGG("fk_column_name") WITHIN GROUP (ORDER BY "key_sequence") constraint_column_names,
        ARRAY_AGG({
            'fk_catalog': "pk_database_name",
            'fk_db_schema': "pk_schema_name",
            'fk_table': "pk_table_name",
            'fk_column_name': "pk_column_name"
        }) WITHIN GROUP (ORDER BY "key_sequence") constraint_column_usage,
    FROM TABLE(RESULT_SCAN(:FK_QUERY_ID))
    WHERE table_catalog ILIKE :CATALOG ESCAPE '!' AND table_schema ILIKE :DB_SCHEMA ESCAPE '!' AND table_name ILIKE :TABLE ESCAPE '!'
    GROUP BY table_catalog, table_schema, table_name, constraint_name
),
constraints AS (
    SELECT
        table_catalog,
        table_schema,
        table_name,
        ARRAY_AGG(NULLIF({
            'constraint_name': constraint_name,
            'constraint_type': constraint_type,
            'constraint_column_names': constraint_column_names,
            'constraint_column_usage': constraint_column_usage
        }, {})) table_constraints,
    FROM (
        SELECT * FROM pk_constraints
        UNION ALL
        SELECT * FROM unique_constraints
        UNION ALL
        SELECT * FROM fk_constraints
    )
    GROUP BY table_catalog, table_schema, table_name
),
tables AS (
SELECT
    table_catalog catalog_name,
    table_schema schema_name,
    ARRAY_AGG(NULLIF({
        'table_name': table_name,
        'table_type': table_type,
        'table_columns': COALESCE(table_columns, []),
        'table_constraints': COALESCE(table_constraints, [])
    }, {})) db_schema_tables
FROM information_schema.tables
LEFT JOIN columns
USING (table_catalog, table_schema, table_name)
LEFT JOIN constraints
USING (table_catalog, table_schema, table_name)
WHERE table_catalog ILIKE :CATALOG ESCAPE '!' AND table_schema ILIKE :DB_SCHEMA ESCAPE '!' AND table_name ILIKE :TABLE ESCAPE '!'
GROUP BY table_catalog, table_schema
),
db_schemas AS (
    SELECT
        catalog_name,
        schema_name,
        COALESCE(db_schema_tables, []) db_schema_tables,
    FROM information_schema.schemata
    LEFT JOIN tables
    USING (catalog_name, schema_name)
    WHERE catalog_name ILIKE :CATALOG ESCAPE '!' AND schema_name ILIKE :DB_SCHEMA ESCAPE '!'
)
SELECT
    {
        'catalog_name': database_name,
        'catalog_db_schemas': ARRAY_AGG(NULLIF({
            'db_schema_name': schema_name,
            'db_schema_tables': db_schema_tables
        }, {}))
    } get_objects
FROM
    information_schema.databases
LEFT JOIN db_schemas
ON database_name = catalog_name
WHERE database_name ILIKE :CATALOG ESCAPE '!'
GROUP BY database_name;
