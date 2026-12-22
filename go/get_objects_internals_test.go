// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package snowflake

import (
	"fmt"
	"strings"
	"testing"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestColumnTypeMetadata(t *testing.T) {
	for _, tc := range []struct {
		name            string
		native, sqlType int16
	}{
		{"NUMBER", 0, 3},
		{"FLOAT", 1, 8},
		{"DOUBLE", 1, 8},
		{"TEXT", 2, 12},
		{"VARIANT", 5, 2016},
		{"OBJECT", 9, -16384},
		{"ARRAY", 10, 50},
		{"BINARY", 11, -2},
		{"BOOLEAN", 13, 16},
		{"GEOGRAPHY", 14, 12},
		{"GEOMETRY", 15, 12},
		{"VECTOR", 16, 50},
		{"MAP", 17, -16384},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := driverbase.ColumnInfo{XdbcTypeName: &tc.name}
			setColumnTypeMetadata(&col)
			assert.Equal(t, &tc.native, col.XdbcDataType)
			assert.Equal(t, &tc.sqlType, col.XdbcSqlDataType)
			assert.Nil(t, col.XdbcDatetimeSub)
			assert.Nil(t, col.XdbcDecimalDigits)
			switch tc.name {
			case "FLOAT", "DOUBLE":
				assert.Equal(t, new(int32(53)), col.XdbcColumnSize)
				assert.Equal(t, new(int16(2)), col.XdbcNumPrecRadix)
			case "BOOLEAN":
				assert.Equal(t, new(int32(1)), col.XdbcColumnSize)
				assert.Nil(t, col.XdbcNumPrecRadix)
			default:
				assert.Nil(t, col.XdbcColumnSize)
			}
		})
	}
}

func TestColumnDatetimeMetadata(t *testing.T) {
	for _, tc := range []struct {
		name        string
		native, sub int16
		digits      *int16
		size        int32
	}{
		{"DATE", 3, 1, nil, 10},
		{"TIME", 12, 2, new(int16(0)), 8},
		{"TIME", 12, 2, new(int16(9)), 18},
		{"TIMESTAMP", 4, 3, new(int16(0)), 19},
		{"TIMESTAMP_NTZ", 8, 3, new(int16(1)), 21},
		{"DATETIME", 8, 3, new(int16(6)), 26},
		{"TIMESTAMP_LTZ", 6, 5, new(int16(3)), 23},
		{"TIMESTAMP_TZ", 7, 5, new(int16(9)), 29},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := driverbase.ColumnInfo{XdbcTypeName: &tc.name, XdbcDecimalDigits: tc.digits}
			setColumnTypeMetadata(&col)
			assert.Equal(t, &tc.native, col.XdbcDataType)
			assert.Equal(t, new(int16(9)), col.XdbcSqlDataType)
			assert.Equal(t, &tc.sub, col.XdbcDatetimeSub)
			assert.Equal(t, tc.digits, col.XdbcDecimalDigits)
			assert.Equal(t, &tc.size, col.XdbcColumnSize)
		})
	}
}

func TestColumnUnknownNativeType(t *testing.T) {
	for _, tc := range []struct {
		name    *string
		sqlType int16
	}{
		{nil, 0},
		{new("FUTURE_TYPE"), 0},
		{new("UUID"), -11},
	} {
		col := driverbase.ColumnInfo{XdbcTypeName: tc.name, XdbcColumnSize: new(int32(42))}
		setColumnTypeMetadata(&col)
		assert.Nil(t, col.XdbcDataType) // ID zero is a known Snowflake NUMBER.
		assert.Equal(t, &tc.sqlType, col.XdbcSqlDataType)
		assert.Nil(t, col.XdbcDatetimeSub)
		assert.Equal(t, tc.name, col.XdbcTypeName)
		assert.Equal(t, new(int32(42)), col.XdbcColumnSize)
	}
}

func TestShowColumnsScope(t *testing.T) {
	sp := func(s string) *string { return &s }

	tests := []struct {
		name                   string
		catalog, schema, table *string
		matchExactly           bool
		want                   string
	}{
		{"concrete names with underscores scope to the table", sp("DB_NAME"), sp("TEST_SCHEMA"), sp("LINEITEM"), false, ` IN TABLE "DB_NAME"."TEST_SCHEMA"."LINEITEM"`},
		{"underscore is treated as a literal, not a single-char wildcard", sp("FOO_BAR"), sp("SCH"), sp("TBL"), false, ` IN TABLE "FOO_BAR"."SCH"."TBL"`},
		{"wildcard table scopes to the schema", sp("DB_NAME"), sp("TEST_SCHEMA"), sp("%"), false, ` IN SCHEMA "DB_NAME"."TEST_SCHEMA"`},
		{"nil schema scopes to the database", sp("DB_NAME"), nil, nil, false, ` IN DATABASE "DB_NAME"`},
		{"nil catalog falls back to account", nil, nil, nil, false, " IN ACCOUNT"},
		{"percent catalog falls back to account", sp("%"), sp("S"), sp("T"), false, " IN ACCOUNT"},
		{"catalog containing percent falls back to account", sp("DB_%"), nil, nil, false, " IN ACCOUNT"},
		{"dot-star catalog falls back to account", sp(".*"), nil, nil, false, " IN ACCOUNT"},
		{"empty catalog falls back to account", sp(""), nil, nil, false, " IN ACCOUNT"},
		{"percent in table scopes to the schema", sp("DB"), sp("SCH"), sp("LINE%"), false, ` IN SCHEMA "DB"."SCH"`},
		{"embedded quote is escaped", sp(`DB"X`), sp("S"), sp("T"), false, ` IN TABLE "DB""X"."S"."T"`},
		{"disabled wildcards treat percent names literally", sp("%"), sp("%"), sp("%"), true, ` IN TABLE "%"."%"."%"`},
		{"disabled wildcards treat embedded percent and underscore literally", sp("DB_%"), sp("SCHEMA_%"), sp("TABLE_%"), true, ` IN TABLE "DB_%"."SCHEMA_%"."TABLE_%"`},
		{"disabled wildcards treat dot-star literally", sp(".*"), sp("S"), sp("T"), true, ` IN TABLE ".*"."S"."T"`},
		{"disabled wildcards with nil catalog fall back to account", nil, sp("S"), sp("T"), true, " IN ACCOUNT"},
		{"disabled wildcards with empty catalog fall back to account", sp(""), sp("S"), sp("T"), true, " IN ACCOUNT"},
		{"disabled wildcards with nil schema scope to literal database", sp("DB_%"), nil, sp("T"), true, ` IN DATABASE "DB_%"`},
		{"disabled wildcards with empty schema scope to literal database", sp("DB_%"), sp(""), sp("T"), true, ` IN DATABASE "DB_%"`},
		{"disabled wildcards with nil table scope to literal schema", sp("DB_%"), sp("SCHEMA_%"), nil, true, ` IN SCHEMA "DB_%"."SCHEMA_%"`},
		{"disabled wildcards with empty table scope to literal schema", sp("DB_%"), sp("SCHEMA_%"), sp(""), true, ` IN SCHEMA "DB_%"."SCHEMA_%"`},
		{"disabled wildcards escape embedded quotes", sp(`DB"%`), sp(`S"_`), sp(`T"%`), true, ` IN TABLE "DB""%"."S""_"."T""%"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, showColumnsScope(tt.catalog, tt.schema, tt.table, tt.matchExactly))
		})
	}
}

func TestShowTerseQuery(t *testing.T) {
	tests := []struct {
		query                        string
		objType                      string
		catalog, dbSchema, tableName *string
		matchExactly                 bool
	}{
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ DATABASES IN ACCOUNT`,
			objType: "DATABASES",
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ DATABASES LIKE 'foobar_catalog' IN ACCOUNT`,
			objType: "DATABASES",
			catalog: new("foobar_catalog"),
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ DATABASES IN ACCOUNT STARTS WITH 'foobar_catalog'`,
			objType:      "DATABASES",
			catalog:      new("foobar_catalog"),
			matchExactly: true,
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ DATABASES LIKE 'foobar%catalog' IN ACCOUNT`,
			objType: "DATABASES",
			catalog: new("foobar%catalog"),
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ DATABASES IN ACCOUNT STARTS WITH 'foobar%catalog'`,
			objType:      "DATABASES",
			catalog:      new("foobar%catalog"),
			matchExactly: true,
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ SCHEMAS IN ACCOUNT`,
			objType: "SCHEMAS",
		},
		{
			query:    `SHOW TERSE /* ADBC:getObjects */ SCHEMAS LIKE 'foobar_schema' IN ACCOUNT`,
			objType:  "SCHEMAS",
			dbSchema: new("foobar_schema"),
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ SCHEMAS IN ACCOUNT`,
			objType: "SCHEMAS",
			catalog: new("foobar_catalog"),
		},
		{
			query:    `SHOW TERSE /* ADBC:getObjects */ SCHEMAS LIKE 'foobar_schema' IN ACCOUNT`,
			objType:  "SCHEMAS",
			catalog:  new("foobar_catalog"),
			dbSchema: new("foobar_schema"),
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ SCHEMAS IN DATABASE "foobar_catalog"`,
			objType:      "SCHEMAS",
			catalog:      new("foobar_catalog"),
			matchExactly: true,
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ SCHEMAS IN DATABASE "foobar_catalog" STARTS WITH 'foobar_schema'`,
			objType:      "SCHEMAS",
			catalog:      new("foobar_catalog"),
			dbSchema:     new("foobar_schema"),
			matchExactly: true,
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ SCHEMAS IN ACCOUNT`,
			objType: "SCHEMAS",
			catalog: new("foobar%catalog"),
		},
		{
			query:    `SHOW TERSE /* ADBC:getObjects */ SCHEMAS LIKE 'foobar_schema' IN ACCOUNT`,
			objType:  "SCHEMAS",
			catalog:  new("foobar%catalog"),
			dbSchema: new("foobar_schema"),
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ SCHEMAS IN DATABASE "foobar%catalog"`,
			objType:      "SCHEMAS",
			catalog:      new("foobar%catalog"),
			matchExactly: true,
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ SCHEMAS IN DATABASE "foobar%catalog" STARTS WITH 'foobar_schema'`,
			objType:      "SCHEMAS",
			catalog:      new("foobar%catalog"),
			dbSchema:     new("foobar_schema"),
			matchExactly: true,
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ TABLES IN ACCOUNT`,
			objType: "TABLES",
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ TABLES IN ACCOUNT`,
			objType: "TABLES",
			catalog: new("foobar_catalog"),
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ TABLES IN DATABASE "foobar_catalog"`,
			objType:      "TABLES",
			catalog:      new("foobar_catalog"),
			matchExactly: true,
		},
		{
			query:    `SHOW TERSE /* ADBC:getObjects */ TABLES IN ACCOUNT`,
			objType:  "TABLES",
			catalog:  new("foobar_catalog"),
			dbSchema: new("foobar_schema"),
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ TABLES IN SCHEMA "foobar_catalog"."foobar_schema"`,
			objType:      "TABLES",
			catalog:      new("foobar_catalog"),
			dbSchema:     new("foobar_schema"),
			matchExactly: true,
		},
		{
			query:    `SHOW TERSE /* ADBC:getObjects */ TABLES IN ACCOUNT`,
			objType:  "TABLES",
			catalog:  new("foobar_catalog"),
			dbSchema: new("foobar%schema"),
		},
		{
			query:     `SHOW TERSE /* ADBC:getObjects */ TABLES LIKE 'foobar%table' IN DATABASE "foobarcatalog"`,
			objType:   "TABLES",
			catalog:   new("foobarcatalog"),
			dbSchema:  new("foobar%schema"),
			tableName: new("foobar%table"),
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ TABLES IN SCHEMA "foobar_catalog"."foobar%schema" STARTS WITH 'foobar%table'`,
			objType:      "TABLES",
			catalog:      new("foobar_catalog"),
			dbSchema:     new("foobar%schema"),
			tableName:    new("foobar%table"),
			matchExactly: true,
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ TABLES IN ACCOUNT`,
			objType: "TABLES",
			catalog: new("foobar%catalog"),
		},
		{
			query:    `SHOW TERSE /* ADBC:getObjects */ TABLES IN ACCOUNT`,
			objType:  "TABLES",
			catalog:  new("foobar%catalog"),
			dbSchema: new("foobar_schema"),
		},
		{
			query:   `SHOW TERSE /* ADBC:getObjects */ DATABASES LIKE 'DB\\\\name''_%' IN ACCOUNT`,
			objType: objDatabases,
			catalog: new(`DB\name'_%`),
		},
		{
			query:    `SHOW TERSE /* ADBC:getObjects */ SCHEMAS LIKE 'schema\\\\backslash' IN DATABASE "DB\name""X"`,
			objType:  objSchemas,
			catalog:  new(`DB\name"X`),
			dbSchema: new(`schema\backslash`),
		},
		{
			query:     `SHOW TERSE /* ADBC:getObjects */ TABLES LIKE 'T\\\\''_%' IN SCHEMA "DB\name"."S\name"`,
			objType:   objTables,
			catalog:   new(`DB\name`),
			dbSchema:  new(`S\name`),
			tableName: new(`T\'_%`),
		},
		{
			query:        `SHOW TERSE /* ADBC:getObjects */ TABLES IN SCHEMA "DB\name"."S\name" STARTS WITH 'T\\''_%'`,
			objType:      objTables,
			catalog:      new(`DB\name`),
			dbSchema:     new(`S\name`),
			tableName:    new(`T\'_%`),
			matchExactly: true,
		},
	}

	for _, tt := range tests {
		var testName strings.Builder
		testName.WriteString(tt.objType)
		if tt.catalog != nil {
			fmt.Fprintf(&testName, ";catalog=%s", *tt.catalog)
		}
		if tt.dbSchema != nil {
			fmt.Fprintf(&testName, ";schema=%s", *tt.dbSchema)
		}
		if tt.tableName != nil {
			fmt.Fprintf(&testName, ";table=%s", *tt.tableName)
		}
		if tt.matchExactly {
			testName.WriteString(";matchExactly")
		}
		t.Run(testName.String(), func(t *testing.T) {
			query, err := showTerseQuery(tt.objType, tt.catalog, tt.dbSchema, tt.tableName, tt.matchExactly)
			assert.NoError(t, err)
			require.Equal(t, tt.query, query)
		})
	}
}

func TestMetadataPatternArg(t *testing.T) {
	tests := []struct {
		name               string
		pattern            *string
		wildcards, literal string
	}{
		{"nil", nil, "%", "%"},
		{"empty", new(""), "", ""},
		{"plain", new("table"), "table", "table"},
		{"percent", new("%"), "%", "!%"},
		{"underscore", new("_"), "_", "!_"},
		{"escape character", new("!"), "!!", "!!"},
		{"mixed", new("a!_%!!b"), "a!!_%!!!!b", "a!!!_!%!!!!b"},
		{"quote and backslash", new(`a'\b`), `a'\b`, `a'\b`},
		{"trailing backslash", new(`a\`), `a\`, `a\`},
		{"backslashes before wildcards", new(`a\%\_`), `a\%\_`, `a\!%\!_`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arg := metadataPatternArg("TABLE", tt.pattern, false)
			assert.Equal(t, "TABLE", arg.Name)
			assert.Equal(t, tt.wildcards, arg.Value)
			arg = metadataPatternArg("TABLE", tt.pattern, true)
			assert.Equal(t, "TABLE", arg.Name)
			assert.Equal(t, tt.literal, arg.Value)
		})
	}
}

func TestAddLike(t *testing.T) {
	for _, tt := range []struct {
		name    string
		pattern *string
		want    string
	}{
		{"nil", nil, ""},
		{"empty", new(""), ""},
		{"percent sentinel", new("%"), ""},
		{"dot-star sentinel", new(".*"), ""},
		{"plain", new("table"), ` LIKE 'table'`},
		{"wildcard characters", new("a_%!"), ` LIKE 'a_%!'`},
		{"single quote", new(`'`), ` LIKE ''''`},
		{"leading quote", new(`'table`), ` LIKE '''table'`},
		{"trailing quote", new(`table'`), ` LIKE 'table'''`},
		{"embedded quote", new(`ta'ble`), ` LIKE 'ta''ble'`},
		{"consecutive quotes", new(`ta''ble`), ` LIKE 'ta''''ble'`},
		{"only consecutive quotes", new(`'''`), ` LIKE ''''''''`},
		{"embedded backslash", new(`schema\backslash`), ` LIKE 'schema\\\\backslash'`},
		{"trailing backslash", new(`table\`), ` LIKE 'table\\\\'`},
		{"only backslash", new(`\`), ` LIKE '\\\\'`},
		{"escape sequence text", new(`a\n\b`), ` LIKE 'a\\\\n\\\\b'`},
		{"backslash before quote", new(`ta\'ble`), ` LIKE 'ta\\\\''ble'`},
		{"two backslashes before quote", new(`ta\\'ble`), ` LIKE 'ta\\\\\\\\''ble'`},
		{"three backslashes before quote", new(`ta\\\'ble`), ` LIKE 'ta\\\\\\\\\\\\''ble'`},
		{"four backslashes before quote", new(`ta\\\\'ble`), ` LIKE 'ta\\\\\\\\\\\\\\\\''ble'`},
		{"consecutive quotes after backslash", new(`ta\''ble`), ` LIKE 'ta\\\\''''ble'`},
		{"quote before backslash", new(`ta'\ble`), ` LIKE 'ta''\\\\ble'`},
		{"backslashes before wildcards", new(`a\%\_`), ` LIKE 'a\\\\%\\\\_'`},
		{"wildcards before backslashes", new(`a%\_\`), ` LIKE 'a%\\\\_\\\\'`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var query strings.Builder
			addLike(&query, tt.pattern, false)
			assert.Equal(t, tt.want, query.String())
			query.Reset()
			addLike(&query, tt.pattern, true)
			assert.Empty(t, query.String())
		})
	}
}

func TestAddStartsWith(t *testing.T) {
	for _, tt := range []struct {
		name    string
		pattern *string
		want    string
	}{
		{"nil", nil, ""},
		{"empty", new(""), ""},
		{"wildcard characters", new("a_%!"), " STARTS WITH 'a_%!'"},
		{"quote and backslash", new(`a\n'b`), ` STARTS WITH 'a\\n''b'`},
		{"trailing backslash", new(`a\`), ` STARTS WITH 'a\\'`},
		{"backslash before quote", new(`a\'`), ` STARTS WITH 'a\\'''`},
		{"backslashes before wildcards", new(`a\%\_`), ` STARTS WITH 'a\\%\\_'`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var query strings.Builder
			addStartsWith(&query, tt.pattern, true)
			assert.Equal(t, tt.want, query.String())
			query.Reset()
			addStartsWith(&query, tt.pattern, false)
			assert.Empty(t, query.String())
		})
	}
}

func TestBuildShowTerseQuery(t *testing.T) {
	for _, tt := range []struct {
		name         string
		pattern      *string
		matchExactly bool
		want         string
	}{
		{"unfiltered", nil, true, `SHOW TERSE /* ADBC:getObjects */ TABLES IN SCHEMA "DB"."S"`},
		{"wildcards", new("T_%"), false, `SHOW TERSE /* ADBC:getObjects */ TABLES LIKE 'T_%' IN SCHEMA "DB"."S"`},
		{"LIKE quotes and backslashes", new(`T\n'X`), false, `SHOW TERSE /* ADBC:getObjects */ TABLES LIKE 'T\\\\n''X' IN SCHEMA "DB"."S"`},
		{"LIKE trailing backslash", new(`T\`), false, `SHOW TERSE /* ADBC:getObjects */ TABLES LIKE 'T\\\\' IN SCHEMA "DB"."S"`},
		{"literal", new("T_%"), true, `SHOW TERSE /* ADBC:getObjects */ TABLES IN SCHEMA "DB"."S" STARTS WITH 'T_%'`},
		{"quotes and backslashes", new(`T\n'X`), true, `SHOW TERSE /* ADBC:getObjects */ TABLES IN SCHEMA "DB"."S" STARTS WITH 'T\\n''X'`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, buildShowTerseQuery(objTables, tt.pattern, ` IN SCHEMA "DB"."S"`, tt.matchExactly))
		})
	}
}

func TestShowTerseEmptyLiteralFilters(t *testing.T) {
	for _, objType := range []string{objDatabases, objSchemas, objTables, objViews, objObjects} {
		t.Run(objType, func(t *testing.T) {
			filters := []*string{new("DB"), new("S"), new("T")}
			count := 3
			switch objType {
			case objDatabases:
				count = 1
			case objSchemas:
				count = 2
			}
			for i := range filters {
				original := filters[i]
				filters[i] = new("")
				query, err := showTerseQuery(objType, filters[0], filters[1], filters[2], true)
				require.NoError(t, err)
				if i < count {
					assert.True(t, strings.HasPrefix(query, "SELECT NULL::VARCHAR"))
					assert.True(t, strings.HasSuffix(query, "WHERE FALSE"))
				} else {
					assert.True(t, strings.HasPrefix(query, "SHOW TERSE"))
				}
				filters[i] = original
			}
		})
	}
	_, err := showTerseQuery("unsupported", nil, nil, nil, true)
	require.Error(t, err)
	assert.False(t, hasEmptyLiteralFilter(false, new("")))
	assert.False(t, hasEmptyLiteralFilter(true, nil, new("%")))
	assert.True(t, hasEmptyLiteralFilter(true, nil, new("")))
}
