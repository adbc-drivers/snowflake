// Copyright (c) 2025 ADBC Drivers Contributors
//
// This file has been modified from its original version, which is
// under the Apache License:
//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package snowflake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/snowflakedb/gosnowflake/v2"
	"golang.org/x/sync/errgroup"
)

const (
	defaultStatementQueueSize  = 100
	defaultPrefetchConcurrency = 5
)

//go:embed queries/get_objects_all.sql
var queryGetObjectsAll string

//go:embed queries/get_objects_dbschemas.sql
var queryGetObjectsDbSchemas string

//go:embed queries/get_objects_tables.sql
var queryGetObjectsTables string

//go:embed queries/get_objects_terse_catalogs.sql
var queryGetObjectsTerseCatalogs string

const geographyGeoArrowJson = `{"crs":"EPSG:4326","crs_type":"authority_code","edges":"spherical"}`

type snowflakeConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	QueryArrowStream(context.Context, string, ...driver.NamedValue) (gosnowflake.ArrowStreamLoader, error)
	UploadStreamWithConfig(context.Context, string, string, io.Reader, gosnowflake.UploadStreamConfig) error
}

type connectionImpl struct {
	driverbase.ConnectionImplBase

	cn   snowflakeConn
	db   *databaseImpl
	ctor driver.Connector

	activeTransaction     bool
	matchExactly          bool
	useHighPrecision      bool
	streamRetryEnabled    bool
	geographyOutputFormat string
	geometryOutputFormat  string
	maxTimestampPrecision MaxTimestampPrecision
}

// useGeoArrow reports whether the EWKB peek/GeoArrow path should be used.
// This is true when at least one of the geo output formats is EWKB.
func (c *connectionImpl) useGeoArrow() bool {
	return c.geographyOutputFormat == "EWKB" || c.geometryOutputFormat == "EWKB"
}

const (
	// Snowflake error numbers signalling a SHOW produced no usable result set.
	errShowNoMatch    = 2043 // the SHOW command matched nothing
	errObjectNotFound = 2003 // the scoped object does not exist or is not authorized
)

func isMetadataNotFound(err error) bool {
	var sfErr *gosnowflake.SnowflakeError
	return errors.As(err, &sfErr) && (sfErr.Number == errShowNoMatch || sfErr.Number == errObjectNotFound)
}

// hasEmptyLiteralFilter identifies filters that cannot match an object name.
func hasEmptyLiteralFilter(matchExactly bool, filters ...*string) bool {
	if matchExactly {
		for _, filter := range filters {
			if filter != nil && *filter == "" {
				return true
			}
		}
	}
	return false
}

func getQueryID(ctx context.Context, query string, driverConn driver.QueryerContext, emptyQuery string) (string, error) {
	rows, err := driverConn.QueryContext(ctx, query, nil)
	if err != nil {
		// A missing or inaccessible scoped object has no metadata to contribute.
		// Substitute a typed empty source so RESULT_SCAN remains valid.
		if emptyQuery != "" && query != emptyQuery && isMetadataNotFound(err) {
			return getQueryID(ctx, emptyQuery, driverConn, "")
		}
		return "", errToAdbcErr(adbc.StatusUnknown, err)
	}

	return rows.(gosnowflake.SnowflakeRows).GetQueryID(), rows.Close()
}

const (
	objSchemas   = "SCHEMAS"
	objDatabases = "DATABASES"
	objViews     = "VIEWS"
	objTables    = "TABLES"
	objObjects   = "OBJECTS"
)

// metadataPatternArg builds a pattern for ILIKE predicates using ESCAPE '!'.
func metadataPatternArg(name string, pattern *string, matchExactly bool) sql.NamedArg {
	if pattern == nil {
		return sql.Named(name, "%")
	}
	if matchExactly {
		return sql.Named(name, strings.NewReplacer("!", "!!", "%", "!%", "_", "!_").Replace(*pattern))
	}
	return sql.Named(name, strings.ReplaceAll(*pattern, "!", "!!"))
}

func addLike(query *strings.Builder, pattern *string, matchExactly bool) {
	if matchExactly || pattern == nil || len(*pattern) == 0 || *pattern == "%" || *pattern == ".*" {
		return
	}
	// SHOW LIKE interprets backslashes in both the pattern and the SQL string
	// literal, so a literal backslash needs four backslashes in the query.
	// Preserve '%' and '_' as wildcards, matching the bound metadata filters.
	fmt.Fprintf(query, " LIKE '%s'", strings.NewReplacer(`\`, `\\\\`, `'`, `''`).Replace(*pattern))
}

func addStartsWith(query *strings.Builder, pattern *string, matchExactly bool) {
	if !matchExactly || pattern == nil || len(*pattern) == 0 {
		return
	}
	// STARTS WITH only needs SQL string escaping, not LIKE pattern escaping.
	fmt.Fprintf(query, " STARTS WITH '%s'", strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(*pattern))
}

// buildShowTerseQuery keeps filters in the order required by SHOW syntax.
func buildShowTerseQuery(objType string, pattern *string, suffix string, matchExactly bool) string {
	var query strings.Builder
	query.WriteString("SHOW TERSE /* ADBC:getObjects */ ")
	query.WriteString(objType)
	addLike(&query, pattern, matchExactly)
	query.WriteString(suffix)
	addStartsWith(&query, pattern, matchExactly)
	return query.String()
}

// emptyShowTerseQuery exposes only the columns consumed by RESULT_SCAN templates.
func emptyShowTerseQuery(objType string) (string, error) {
	switch objType {
	case objDatabases:
		return `SELECT NULL::VARCHAR AS "name" WHERE FALSE`, nil
	case objSchemas:
		return `SELECT NULL::VARCHAR AS "name", NULL::VARCHAR AS "database_name" WHERE FALSE`, nil
	case objViews, objTables, objObjects:
		return `SELECT NULL::VARCHAR AS "name", NULL::VARCHAR AS "database_name", NULL::VARCHAR AS "schema_name", NULL::VARCHAR AS "kind" WHERE FALSE`, nil
	default:
		return "", fmt.Errorf("unimplemented object type")
	}
}

func showTerseQuery(objType string, catalog, dbSchema, tableName *string, matchExactly bool) (string, error) {
	var pattern *string
	var suffix string
	switch objType {
	case objDatabases:
		pattern, suffix = catalog, " IN ACCOUNT"
		if hasEmptyLiteralFilter(matchExactly, catalog) {
			return emptyShowTerseQuery(objType)
		}
	case objSchemas:
		pattern = dbSchema
		if hasEmptyLiteralFilter(matchExactly, catalog, dbSchema) {
			return emptyShowTerseQuery(objType)
		}
		if catalog == nil || (!matchExactly && isWildcardStr(*catalog)) {
			suffix = " IN ACCOUNT"
		} else {
			suffix = " IN DATABASE " + quoteIdentifier(*catalog)
		}
	case objViews, objTables, objObjects:
		pattern = tableName
		if hasEmptyLiteralFilter(matchExactly, catalog, dbSchema, tableName) {
			return emptyShowTerseQuery(objType)
		}
		if catalog == nil || (!matchExactly && isWildcardStr(*catalog)) {
			suffix = " IN ACCOUNT"
		} else if dbSchema == nil || (!matchExactly && isWildcardStr(*dbSchema)) {
			suffix = " IN DATABASE " + quoteIdentifier(*catalog)
		} else {
			suffix = " IN SCHEMA " + quoteIdentifier(*catalog) + "." + quoteIdentifier(*dbSchema)
		}
	default:
		return "", fmt.Errorf("unimplemented object type")
	}
	return buildShowTerseQuery(objType, pattern, suffix, matchExactly), nil
}

func goGetQueryID(ctx context.Context, conn driver.QueryerContext, grp *errgroup.Group, objType string, catalog, dbSchema, tableName *string, matchExactly bool, outQueryID *string) {
	grp.Go(func() error {
		emptyQuery, err := emptyShowTerseQuery(objType)
		if err != nil {
			return err
		}
		query, err := showTerseQuery(objType, catalog, dbSchema, tableName, matchExactly)
		if err != nil {
			return err
		}
		*outQueryID, err = getQueryID(ctx, query, conn, emptyQuery)
		return err
	})
}

func isWildcardStr(ident string) bool {
	return strings.ContainsAny(ident, "_%")
}

// scopeIdentifier reports whether ident can be used as a concrete object name to
// narrow the scope of the SHOW COLUMNS enrichment query (IN DATABASE/SCHEMA/
// TABLE). It deliberately treats '_' as a literal character rather than an ADBC
// single-character wildcard: only '%', the match-all sentinels, and nil force a
// broader scope. See showColumnsScope for why treating '_' literally here is
// safe despite the ADBC pattern semantics.
func scopeIdentifier(ident *string) (string, bool) {
	if ident == nil {
		return "", false
	}
	s := *ident
	if s == "" || s == "%" || s == ".*" || strings.Contains(s, "%") {
		return "", false
	}
	return s, true
}

// showColumnsScope returns the narrowest "IN ..." suffix for the SHOW COLUMNS
// query. SHOW COLUMNS cannot be filtered by table, so an IN ACCOUNT scope scans
// every column in the account (80+ seconds on large accounts).
//
// information_schema.columns supplies the authoritative column list. SHOW
// COLUMNS adds binary lengths and vector dimensions. Treating '_' as a literal
// can leave those sizes null for wildcard or case-insensitive matches, but it
// cannot remove a column from the result.
func showColumnsScope(catalog, dbSchema, tableName *string, matchExactly bool) string {
	if matchExactly {
		if catalog == nil || *catalog == "" {
			return " IN ACCOUNT"
		}
		if dbSchema == nil || *dbSchema == "" {
			return " IN DATABASE " + quoteIdentifier(*catalog)
		}
		if tableName == nil || *tableName == "" {
			return " IN SCHEMA " + quoteIdentifier(*catalog) + "." + quoteIdentifier(*dbSchema)
		}
		return " IN TABLE " + quoteIdentifier(*catalog) + "." + quoteIdentifier(*dbSchema) + "." + quoteIdentifier(*tableName)
	}

	cat, ok := scopeIdentifier(catalog)
	if !ok {
		return " IN ACCOUNT"
	}
	sch, ok := scopeIdentifier(dbSchema)
	if !ok {
		return " IN DATABASE " + quoteIdentifier(cat)
	}
	tbl, ok := scopeIdentifier(tableName)
	if !ok {
		return " IN SCHEMA " + quoteIdentifier(cat) + "." + quoteIdentifier(sch)
	}
	return " IN TABLE " + quoteIdentifier(cat) + "." + quoteIdentifier(sch) + "." + quoteIdentifier(tbl)
}

func (c *connectionImpl) GetObjects(ctx context.Context, depth adbc.ObjectDepth, catalog, dbSchema, tableName, columnName *string, tableType []string) (reader array.RecordReader, err error) {
	ctx, span := driverbase.StartSpan(ctx, "connectionImpl.GetObjects", c)
	defer driverbase.EndSpan(span, err)

	var (
		pkQueryID, fkQueryID, uniqueQueryID, terseDbQueryID string
		showSchemaQueryID, tableQueryID, columnsQueryID     string
	)

	conn := c.cn
	var hasViews, hasTables bool
	for _, t := range tableType {
		if strings.EqualFold("VIEW", t) {
			hasViews = true
		} else if strings.EqualFold("TABLE", t) {
			hasTables = true
		}
	}

	// force empty result from SHOW TABLES if tableType list is not empty
	// and does not contain TABLE or VIEW in the list.
	// we need this because we should have non-null db_schema_tables when
	// depth is Tables, Columns or All.
	var badTableType = "tabletypedoesnotexist"
	if len(tableType) > 0 && depth >= adbc.ObjectDepthTables && !hasViews && !hasTables {
		tableName = &badTableType
		tableType = []string{"TABLE"}
	}

	// Optimized path: read SHOW TERSE results directly instead of through
	// RESULT_SCAN SQL templates, reducing Snowflake round-trips from 3-4 to 1-2.
	if reader, err = c.getObjectsDirectPath(ctx, depth, catalog, dbSchema, tableName, tableType, hasViews, hasTables); reader != nil || err != nil {
		return
	}

	gQueryIDs, gQueryIDsCtx := errgroup.WithContext(ctx)
	query := queryGetObjectsAll
	switch depth {
	case adbc.ObjectDepthCatalogs:
		query = queryGetObjectsTerseCatalogs
		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objDatabases,
			catalog, dbSchema, tableName, c.matchExactly, &terseDbQueryID)
	case adbc.ObjectDepthDBSchemas:
		query = queryGetObjectsDbSchemas
		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objSchemas,
			catalog, dbSchema, tableName, c.matchExactly, &showSchemaQueryID)
		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objDatabases,
			catalog, dbSchema, tableName, c.matchExactly, &terseDbQueryID)
	case adbc.ObjectDepthTables:
		query = queryGetObjectsTables
		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objSchemas,
			catalog, dbSchema, tableName, c.matchExactly, &showSchemaQueryID)
		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objDatabases,
			catalog, dbSchema, tableName, c.matchExactly, &terseDbQueryID)

		objType := objObjects
		if len(tableType) == 1 {
			if strings.EqualFold("VIEW", tableType[0]) {
				objType = objViews
			} else if strings.EqualFold("TABLE", tableType[0]) {
				objType = objTables
			}
		}

		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objType,
			catalog, dbSchema, tableName, c.matchExactly, &tableQueryID)
	default:
		var suffix string
		if catalog == nil || (!c.matchExactly && isWildcardStr(*catalog)) {
			suffix = " IN ACCOUNT"
		} else {
			escapedCatalog := quoteIdentifier(*catalog)
			if dbSchema == nil || (!c.matchExactly && isWildcardStr(*dbSchema)) {
				suffix = " IN DATABASE " + escapedCatalog
			} else {
				escapedSchema := quoteIdentifier(*dbSchema)
				if tableName == nil || (!c.matchExactly && isWildcardStr(*tableName)) {
					suffix = " IN SCHEMA " + escapedCatalog + "." + escapedSchema
				} else {
					escapedTable := quoteIdentifier(*tableName)
					suffix = " IN TABLE " + escapedCatalog + "." + escapedSchema + "." + escapedTable
				}
			}
		}

		emptyPkUkQuery := `SELECT NULL::VARCHAR AS "database_name", NULL::VARCHAR AS "schema_name", NULL::VARCHAR AS "table_name", NULL::VARCHAR AS "constraint_name", NULL::VARCHAR AS "column_name", NULL::NUMBER AS "key_sequence" WHERE FALSE`
		emptyFkQuery := `SELECT NULL::VARCHAR AS "fk_database_name", NULL::VARCHAR AS "fk_schema_name", NULL::VARCHAR AS "fk_table_name", NULL::VARCHAR AS "fk_name", NULL::VARCHAR AS "fk_column_name", NULL::VARCHAR AS "pk_database_name", NULL::VARCHAR AS "pk_schema_name", NULL::VARCHAR AS "pk_table_name", NULL::VARCHAR AS "pk_column_name", NULL::NUMBER AS "key_sequence" WHERE FALSE`
		emptyColumnsQuery := `SELECT NULL::VARCHAR AS "database_name", NULL::VARCHAR AS "schema_name", NULL::VARCHAR AS "table_name", NULL::VARCHAR AS "column_name", NULL::VARCHAR AS "data_type" WHERE FALSE`

		// Detailed constraint info not available in information_schema
		// Need to dispatch SHOW queries and use conn.Raw to extract the queryID for reuse in GetObjects query
		gQueryIDs.Go(func() (err error) {
			query := "SHOW PRIMARY KEYS /* ADBC:getObjectsTables */" + suffix
			if hasEmptyLiteralFilter(c.matchExactly, catalog, dbSchema, tableName) {
				query = emptyPkUkQuery
			}
			pkQueryID, err = getQueryID(gQueryIDsCtx, query, conn, emptyPkUkQuery)
			return err
		})

		gQueryIDs.Go(func() (err error) {
			query := "SHOW IMPORTED KEYS /* ADBC:getObjectsTables */" + suffix
			if hasEmptyLiteralFilter(c.matchExactly, catalog, dbSchema, tableName) {
				query = emptyFkQuery
			}
			fkQueryID, err = getQueryID(gQueryIDsCtx, query, conn, emptyFkQuery)
			return err
		})

		gQueryIDs.Go(func() (err error) {
			query := "SHOW UNIQUE KEYS /* ADBC:getObjectsTables */" + suffix
			if hasEmptyLiteralFilter(c.matchExactly, catalog, dbSchema, tableName) {
				query = emptyPkUkQuery
			}
			uniqueQueryID, err = getQueryID(gQueryIDsCtx, query, conn, emptyPkUkQuery)
			return err
		})

		columnsSuffix := showColumnsScope(catalog, dbSchema, tableName, c.matchExactly)
		gQueryIDs.Go(func() (err error) {
			query := "SHOW COLUMNS /* ADBC:getObjects */" + columnsSuffix
			if hasEmptyLiteralFilter(c.matchExactly, catalog, dbSchema, tableName, columnName) {
				query = emptyColumnsQuery
			}
			columnsQueryID, err = getQueryID(gQueryIDsCtx, query, conn, emptyColumnsQuery)
			return err
		})

		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objDatabases,
			catalog, dbSchema, tableName, c.matchExactly, &terseDbQueryID)
		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objSchemas,
			catalog, dbSchema, tableName, c.matchExactly, &showSchemaQueryID)

		objType := objObjects
		if len(tableType) == 1 {
			if strings.EqualFold("VIEW", tableType[0]) {
				objType = objViews
			} else if strings.EqualFold("TABLE", tableType[0]) {
				objType = objTables
			}
		}
		goGetQueryID(gQueryIDsCtx, conn, gQueryIDs, objType,
			catalog, dbSchema, tableName, c.matchExactly, &tableQueryID)
	}

	// Need constraint subqueries to complete before we can query GetObjects
	if err = gQueryIDs.Wait(); err != nil {
		return nil, err
	}

	args := []sql.NamedArg{
		// Optional filter patterns
		metadataPatternArg("CATALOG", catalog, c.matchExactly),
		metadataPatternArg("DB_SCHEMA", dbSchema, c.matchExactly),
		metadataPatternArg("TABLE", tableName, c.matchExactly),
		metadataPatternArg("COLUMN", columnName, c.matchExactly),

		// QueryIDs for constraint data if depth is tables or deeper
		// or if the depth is catalog and catalog is null
		sql.Named("PK_QUERY_ID", pkQueryID),
		sql.Named("FK_QUERY_ID", fkQueryID),
		sql.Named("UNIQUE_QUERY_ID", uniqueQueryID),
		sql.Named("SHOW_DB_QUERY_ID", terseDbQueryID),
		sql.Named("SHOW_SCHEMA_QUERY_ID", showSchemaQueryID),
		sql.Named("SHOW_TABLE_QUERY_ID", tableQueryID),
		sql.Named("SHOW_COLUMNS_QUERY_ID", columnsQueryID),
	}

	nvargs := make([]driver.NamedValue, len(args))
	for i, arg := range args {
		nvargs[i] = driver.NamedValue{
			Name:    arg.Name,
			Ordinal: i + 1,
			Value:   arg.Value,
		}
	}

	if c.matchExactly {
		query = strings.ReplaceAll(query, " ILIKE ", " LIKE ")
	}

	var rows driver.Rows
	rows, err = conn.QueryContext(ctx, query, nvargs)
	if err != nil {
		err = errToAdbcErr(adbc.StatusIO, err)
		return nil, err
	}
	defer func() {
		err = errors.Join(err, rows.Close())
	}()

	catalogCh := make(chan driverbase.GetObjectsInfo, runtime.NumCPU())
	errCh := make(chan error)

	go func() {
		defer close(catalogCh)
		dest := make([]driver.Value, len(rows.Columns()))
		for {
			if err = rows.Next(dest); err != nil {
				if errors.Is(err, io.EOF) {
					return
				}
				errCh <- errToAdbcErr(adbc.StatusInvalidData, err)
				return
			}

			var getObjectsCatalog driverbase.GetObjectsInfo
			if err = getObjectsCatalog.Scan(dest[0]); err != nil {
				errCh <- errToAdbcErr(adbc.StatusInvalidData, err)
				return
			}

			for _, sch := range getObjectsCatalog.CatalogDbSchemas {
				for _, tab := range sch.DbSchemaTables {
					for i := range tab.TableColumns {
						setColumnTypeMetadata(&tab.TableColumns[i])
					}
				}
			}

			catalogCh <- getObjectsCatalog
		}
	}()

	reader, err = driverbase.BuildGetObjectsRecordReader(c.Alloc, catalogCh, errCh)
	return reader, err
}

// PrepareDriverInfo implements driverbase.DriverInfoPreparer.
func (c *connectionImpl) PrepareDriverInfo(ctx context.Context, infoCodes []adbc.InfoCode) error {
	if err := c.DriverInfo.RegisterInfoCode(adbc.InfoVendorSql, true); err != nil {
		return err
	}
	if err := c.DriverInfo.RegisterInfoCode(adbc.InfoVendorSubstrait, false); err != nil {
		return err
	}

	version, err := c.getStringQuery(ctx, "SELECT CURRENT_VERSION()")
	if err != nil {
		return err
	}
	return c.DriverInfo.RegisterInfoCode(adbc.InfoVendorVersion, version)
}

// ListTableTypes implements driverbase.TableTypeLister.
func (*connectionImpl) ListTableTypes(ctx context.Context) ([]string, error) {
	return []string{"TABLE", "VIEW"}, nil
}

// GetCurrentCatalog implements driverbase.CurrentNamespacer.
func (c *connectionImpl) GetCurrentCatalog(ctx context.Context) (string, error) {
	return c.getStringQuery(ctx, "SELECT CURRENT_DATABASE()")
}

// GetCurrentDbSchema implements driverbase.CurrentNamespacer.
func (c *connectionImpl) GetCurrentDbSchema(ctx context.Context) (string, error) {
	return c.getStringQuery(ctx, "SELECT CURRENT_SCHEMA()")
}

// SetCurrentCatalog implements driverbase.CurrentNamespacer.
func (c *connectionImpl) SetCurrentCatalog(ctx context.Context, value string) error {
	_, err := c.cn.ExecContext(ctx, fmt.Sprintf("USE DATABASE %s;", quoteIdentifier(value)), nil)
	return err
}

// SetCurrentDbSchema implements driverbase.CurrentNamespacer.
func (c *connectionImpl) SetCurrentDbSchema(ctx context.Context, value string) error {
	_, err := c.cn.ExecContext(ctx, fmt.Sprintf("USE SCHEMA %s;", quoteIdentifier(value)), nil)
	return err
}

// SetAutocommit implements driverbase.AutocommitSetter.
func (c *connectionImpl) SetAutocommit(ctx context.Context, enabled bool) error {
	if enabled {
		if c.activeTransaction {
			_, err := c.cn.ExecContext(ctx, "COMMIT", nil)
			if err != nil {
				return errToAdbcErr(adbc.StatusInternal, err)
			}
			c.activeTransaction = false
		}
		_, err := c.cn.ExecContext(ctx, "ALTER SESSION SET AUTOCOMMIT = true", nil)
		return err
	}

	if !c.activeTransaction {
		_, err := c.cn.ExecContext(ctx, "BEGIN", nil)
		if err != nil {
			return errToAdbcErr(adbc.StatusInternal, err)
		}
		c.activeTransaction = true
	}
	_, err := c.cn.ExecContext(ctx, "ALTER SESSION SET AUTOCOMMIT = false", nil)
	return err
}

// Provisional Flight SQL codes from https://github.com/apache/arrow/pull/56274.
// Use the generated constants once they are available in Arrow Go.
const (
	xdbcBoolean  flight.XdbcDataType = 16
	xdbcArray    flight.XdbcDataType = 50
	xdbcDecFloat flight.XdbcDataType = 2015
	xdbcJSON     flight.XdbcDataType = 2016
	xdbcMap      flight.XdbcDataType = -16384
	xdbcUUID     flight.XdbcDataType = -11
)

// setColumnTypeMetadata uses Snowflake's result type IDs for xdbc_data_type
// and Flight SQL types for xdbc_sql_data_type (apache/arrow#56279). Neither
// depends on the Arrow representation chosen for a particular connection.
// https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#type-codes
func setColumnTypeMetadata(col *driverbase.ColumnInfo) {
	setType := func(id int16, sqlType flight.XdbcDataType) {
		col.XdbcDataType = &id
		col.XdbcSqlDataType = new(int16(sqlType))
	}
	datetime := func(id int16, sub flight.XdbcDatetimeSubcode, width int32) {
		setType(id, flight.XdbcDataType_XDBC_DATETIME)
		col.XdbcDatetimeSub = new(int16(sub))
		// Snowflake SQLColumns uses the same base width for all timestamps.
		// Include the decimal point only when fractional seconds are present.
		if digits := col.XdbcDecimalDigits; digits != nil && *digits > 0 {
			width += 1 + int32(*digits)
		}
		col.XdbcColumnSize = &width
	}

	// INFORMATION_SCHEMA.COLUMNS reports canonical names, e.g. NUMBER
	// for INT and DECIMAL, and TEXT for both CHAR and VARCHAR.
	switch driverbase.ValueOrZero(col.XdbcTypeName) {
	case "NUMBER":
		setType(0, flight.XdbcDataType_XDBC_DECIMAL) // FIXED
	case "DECFLOAT":
		// Snowflake Connector for Python 5.4 maps DECFLOAT to FIXED.
		// DECFLOAT has 38 significant decimal digits and a variable scale.
		setType(0, xdbcDecFloat)
		col.XdbcColumnSize = new(int32(38))
		col.XdbcNumPrecRadix = new(int16(10))
	case "FLOAT", "DOUBLE":
		setType(1, flight.XdbcDataType_XDBC_DOUBLE) // REAL
		// Snowflake ODBC SQLColumns reports FLOAT precision in decimal digits.
		col.XdbcColumnSize = new(int32(15))
		col.XdbcNumPrecRadix = new(int16(10))
	case "TEXT":
		setType(2, flight.XdbcDataType_XDBC_VARCHAR)
	case "DATE":
		datetime(3, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_DATE, 10)
	case "TIMESTAMP":
		datetime(4, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_TIMESTAMP, 19)
	case "VARIANT":
		setType(5, xdbcJSON)
	case "TIMESTAMP_LTZ":
		datetime(6, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_TIMESTAMP_WITH_TIMEZONE, 19)
	case "TIMESTAMP_TZ":
		datetime(7, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_TIMESTAMP_WITH_TIMEZONE, 19)
	case "TIMESTAMP_NTZ", "DATETIME":
		datetime(8, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_TIMESTAMP, 19)
	case "OBJECT":
		setType(9, xdbcMap)
	case "ARRAY":
		setType(10, xdbcArray)
	case "BINARY":
		setType(11, flight.XdbcDataType_XDBC_BINARY)
	case "TIME":
		datetime(12, flight.XdbcDatetimeSubcode_XDBC_SUBCODE_TIME, 8)
	case "BOOLEAN":
		setType(13, xdbcBoolean)
		col.XdbcColumnSize = new(int32(1)) // Snowflake ODBC SQLColumns reports a size of 1.
	case "GEOGRAPHY":
		// Snowflake JDBC reports both spatial types as VARCHAR by default.
		setType(14, flight.XdbcDataType_XDBC_VARCHAR)
	case "GEOMETRY":
		setType(15, flight.XdbcDataType_XDBC_VARCHAR)
	case "VECTOR":
		setType(16, xdbcArray)
	case "MAP":
		setType(17, xdbcMap)
	case "UUID":
		col.XdbcSqlDataType = new(int16(xdbcUUID))
	default:
		// Zero is FIXED, so leave undocumented native IDs null.
		col.XdbcSqlDataType = new(int16(flight.XdbcDataType_XDBC_UNKNOWN_TYPE))
	}
}

var loc = time.Now().Location()

func descToField(name, typ, isnull, primary string, comment sql.NullString, useHighPrecision bool, maxTimestampPrecision MaxTimestampPrecision, geographyOutputFormat, geometryOutputFormat string) (field arrow.Field, err error) {
	field.Name = name
	if isnull == "Y" {
		field.Nullable = true
	}
	keys := []string{"DATA_TYPE", "PRIMARY_KEY"}
	vals := []string{typ, primary}
	if comment.Valid {
		keys = append(keys, "COMMENT")
		vals = append(vals, comment.String)
	}
	field.Metadata = arrow.NewMetadata(keys, vals)

	paren := strings.Index(typ, "(")
	if paren == -1 {
		// types without params
		switch typ {
		case "FLOAT":
			fallthrough
		case "DOUBLE":
			field.Type = arrow.PrimitiveTypes.Float64
		case "DATE":
			field.Type = arrow.FixedWidthTypes.Date32
		// array, object and variant are all represented as strings by
		// snowflake's return
		case "ARRAY":
			field.Type = arrow.BinaryTypes.String
			field.Metadata = arrow.MetadataFrom(map[string]string{
				"ARROW:extension:name": "arrow.json",
			})
		case "OBJECT":
			fallthrough
		case "VARIANT":
			field.Type = arrow.BinaryTypes.String
		case "UUID":
			field.Type = extensions.NewUUIDType()
		case "GEOGRAPHY":
			if geographyOutputFormat == "GEOJSON" {
				field.Type = arrow.BinaryTypes.String
			} else {
				field.Type = arrow.BinaryTypes.Binary
				field.Metadata = arrow.MetadataFrom(map[string]string{
					"ARROW:extension:name":     "geoarrow.wkb",
					"ARROW:extension:metadata": geographyGeoArrowJson,
				})
			}
		case "GEOMETRY":
			if geometryOutputFormat == "GEOJSON" {
				field.Type = arrow.BinaryTypes.String
			} else {
				field.Type = arrow.BinaryTypes.Binary
				field.Metadata = arrow.MetadataFrom(map[string]string{
					"ARROW:extension:name": "geoarrow.wkb",
				})
			}
		case "BOOLEAN":
			field.Type = arrow.FixedWidthTypes.Boolean
		default:
			err = adbc.Error{
				Msg:  fmt.Sprintf("Snowflake Data Type %s not implemented", typ),
				Code: adbc.StatusNotImplemented,
			}
		}
		return
	}

	prefix := typ[:paren]
	switch prefix {
	case "VARCHAR", "TEXT":
		field.Type = arrow.BinaryTypes.String
	case "BINARY", "VARBINARY":
		field.Type = arrow.BinaryTypes.Binary
	case "NUMBER":
		comma := strings.Index(typ, ",")
		scale, err := strconv.ParseInt(typ[comma+1:len(typ)-1], 10, 32)
		if err != nil {
			return field, adbc.Error{
				Msg:  "[snowflake] could not parse scale from type '" + typ + "'",
				Code: adbc.StatusInvalidData,
			}
		}
		if useHighPrecision {
			paren := strings.Index(typ, "(")
			precision, err := strconv.ParseInt(typ[paren+1:comma], 10, 32)
			if err != nil {
				return field, adbc.Error{
					Msg:  "[snowflake] could not parse precision from type '" + typ + "'",
					Code: adbc.StatusInvalidData,
				}
			}
			field.Type = &arrow.Decimal128Type{
				Precision: int32(precision),
				Scale:     int32(scale),
			}
		} else {
			if scale == 0 {
				field.Type = arrow.PrimitiveTypes.Int64
			} else {
				field.Type = arrow.PrimitiveTypes.Float64
			}
		}
	case "TIME":
		field.Type = arrow.FixedWidthTypes.Time64ns
	case "DATETIME":
		fallthrough
	case "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ":
		tz := ""
		switch prefix {
		case "TIMESTAMP_LTZ":
			tz = loc.String()
		case "TIMESTAMP_TZ":
			tz = "UTC"
		}
		scale, err := strconv.ParseInt(typ[paren+1:len(typ)-1], 10, 32)
		if err != nil {
			return field, adbc.Error{
				Msg:  "[snowflake] could not parse scale from type '" + typ + "'",
				Code: adbc.StatusInvalidData,
			}
		}
		unit := getArrowTimeUnit(scale, maxTimestampPrecision)
		field.Type = &arrow.TimestampType{Unit: unit, TimeZone: tz}
	default:
		err = adbc.Error{
			Msg:  fmt.Sprintf("Snowflake Data Type %s not implemented", typ),
			Code: adbc.StatusNotImplemented,
		}
	}
	return
}

func (c *connectionImpl) getStringQuery(ctx context.Context, query string) (value string, err error) {
	result, err := c.cn.QueryContext(ctx, query, nil)
	if err != nil {
		return "", errToAdbcErr(adbc.StatusInternal, err)
	}
	defer func() {
		err = errors.Join(err, result.Close())
	}()

	if len(result.Columns()) != 1 {
		return "", adbc.Error{
			Msg:  fmt.Sprintf("[Snowflake] Internal query returned wrong number of columns: %s", result.Columns()),
			Code: adbc.StatusInternal,
		}
	}

	var dest [1]driver.Value
	err = result.Next(dest[:])
	if err == io.EOF {
		return "", adbc.Error{
			Msg:  "[Snowflake] Internal query returned no rows",
			Code: adbc.StatusInternal,
		}
	} else if err != nil {
		return "", errToAdbcErr(adbc.StatusInternal, err)
	}

	value, ok := dest[0].(string)
	if !ok {
		return "", adbc.Error{
			Msg:  fmt.Sprintf("[Snowflake] Internal query returned wrong type of value: %s", dest[0]),
			Code: adbc.StatusInternal,
		}
	}

	return value, nil
}

func (c *connectionImpl) GetTableSchema(ctx context.Context, catalog *string, dbSchema *string, tableName string) (sc *arrow.Schema, err error) {
	ctx, span := driverbase.StartSpan(ctx, "connectionImpl.GetTableSchema", c)
	defer driverbase.EndSpan(span, err)

	tblParts := make([]string, 0, 3)
	if catalog != nil {
		tblParts = append(tblParts, quoteIdentifier(*catalog))
	}
	if dbSchema != nil {
		tblParts = append(tblParts, quoteIdentifier(*dbSchema))
	}
	tblParts = append(tblParts, quoteIdentifier(tableName))
	fullyQualifiedTable := strings.Join(tblParts, ".")

	var rows driver.Rows
	rows, err = c.cn.QueryContext(ctx, `DESC TABLE `+fullyQualifiedTable, nil)
	if err != nil {
		err = errToAdbcErr(adbc.StatusIO, err)
		return nil, err
	}
	defer func() {
		err = errors.Join(err, rows.Close())
	}()

	var (
		name, typ, isnull, primary string
		comment                    sql.NullString
		fields                     []arrow.Field
	)

	// columns are:
	// name, type, kind, isnull, primary, unique, def, check, expr, comment, policyName, privDomain
	dest := make([]driver.Value, len(rows.Columns()))
	for {
		if err = rows.Next(dest); err != nil {
			if errors.Is(err, io.EOF) {
				err = nil // don't return the io.EOF
				break
			}
			err = errToAdbcErr(adbc.StatusIO, err)
			return nil, err
		}

		name = dest[0].(string)
		typ = dest[1].(string)
		isnull = dest[3].(string)
		primary = dest[5].(string)
		if err = comment.Scan(dest[9]); err != nil {
			err = errToAdbcErr(adbc.StatusIO, err)
			return nil, err
		}

		var f arrow.Field
		f, err = descToField(name, typ, isnull, primary, comment, c.useHighPrecision, c.maxTimestampPrecision, c.geographyOutputFormat, c.geometryOutputFormat)
		if err != nil {
			return nil, err
		}
		fields = append(fields, f)
	}

	sc = arrow.NewSchema(fields, nil)
	return sc, err
}

// Commit commits any pending transactions on this connection, it should
// only be used if autocommit is disabled.
//
// Behavior is undefined if this is mixed with SQL transaction statements.
func (c *connectionImpl) Commit(ctx context.Context) error {
	// Finish the transaction even if the caller has given up on it, but keep
	// the context's values (tracing, gosnowflake query options).
	ctx = context.WithoutCancel(ctx)
	_, err := c.cn.ExecContext(ctx, "COMMIT", nil)
	if err != nil {
		return errToAdbcErr(adbc.StatusInternal, err)
	}

	_, err = c.cn.ExecContext(ctx, "BEGIN", nil)
	return errToAdbcErr(adbc.StatusInternal, err)
}

// Rollback rolls back any pending transactions. Only used if autocommit
// is disabled.
//
// Behavior is undefined if this is mixed with SQL transaction statements.
func (c *connectionImpl) Rollback(ctx context.Context) error {
	// Finish the transaction even if the caller has given up on it, but keep
	// the context's values (tracing, gosnowflake query options).
	ctx = context.WithoutCancel(ctx)
	_, err := c.cn.ExecContext(ctx, "ROLLBACK", nil)
	if err != nil {
		return errToAdbcErr(adbc.StatusInternal, err)
	}

	_, err = c.cn.ExecContext(ctx, "BEGIN", nil)
	return errToAdbcErr(adbc.StatusInternal, err)
}

// NewStatement initializes a new statement object tied to this connection
func (c *connectionImpl) NewStatement(ctx context.Context) (adbc.StatementWithContext, error) {
	stmtBase := driverbase.NewStatementImplBase(c.Base(), c.ErrorHelper)
	stmt := &statement{
		StatementImplBase:     stmtBase,
		alloc:                 c.db.Alloc,
		cnxn:                  c,
		queueSize:             defaultStatementQueueSize,
		prefetchConcurrency:   defaultPrefetchConcurrency,
		useHighPrecision:      c.useHighPrecision,
		streamRetryEnabled:    c.streamRetryEnabled,
		maxTimestampPrecision: c.maxTimestampPrecision,
		ingestOptions:         DefaultIngestOptions(),
	}
	return driverbase.NewStatement(stmt), nil
}

// Close closes this connection and releases any associated resources.
func (c *connectionImpl) Close(ctx context.Context) (err error) {
	_, span := driverbase.StartSpan(ctx, "connectionImpl.Close", c)
	defer driverbase.EndSpan(span, err)

	if c.cn == nil {
		err = adbc.Error{Code: adbc.StatusInvalidState}
		return err
	}

	defer func() {
		c.cn = nil
	}()
	return c.cn.Close()
}

// ReadPartition constructs a statement for a partition of a query. The
// results can then be read independently using the returned RecordReader.
//
// A partition can be retrieved by using ExecutePartitions on a statement.
func (c *connectionImpl) ReadPartition(ctx context.Context, serializedPartition []byte) (array.RecordReader, error) {
	return nil, adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "ReadPartition not yet implemented for snowflake driver",
	}
}

func (c *connectionImpl) GetOption(ctx context.Context, key string) (string, error) {
	switch key {
	case OptionMatchExactly:
		if c.matchExactly {
			return adbc.OptionValueEnabled, nil
		}
		return adbc.OptionValueDisabled, nil
	case OptionUseHighPrecision:
		if c.useHighPrecision {
			return adbc.OptionValueEnabled, nil
		}
		return adbc.OptionValueDisabled, nil
	case OptionStreamRetryEnabled:
		if c.streamRetryEnabled {
			return adbc.OptionValueEnabled, nil
		}
		return adbc.OptionValueDisabled, nil
	case OptionGeographyOutputFormat:
		return c.geographyOutputFormat, nil
	case OptionGeometryOutputFormat:
		return c.geometryOutputFormat, nil
	default:
		return c.Base().GetOption(ctx, key)
	}
}

func (c *connectionImpl) SetOption(ctx context.Context, key, value string) error {
	switch key {
	case OptionMatchExactly:
		switch value {
		case adbc.OptionValueEnabled:
			c.matchExactly = true
		case adbc.OptionValueDisabled:
			c.matchExactly = false
		default:
			return adbc.Error{
				Msg:  "[Snowflake] invalid value for option " + key + ": " + value,
				Code: adbc.StatusInvalidArgument,
			}
		}
		return nil
	case OptionUseHighPrecision:
		// statements will inherit the value of the OptionUseHighPrecision
		// from the connection, but the option can be overridden at the
		// statement level if SetOption is called on the statement.
		switch value {
		case adbc.OptionValueEnabled:
			c.useHighPrecision = true
		case adbc.OptionValueDisabled:
			c.useHighPrecision = false
		default:
			return adbc.Error{
				Msg:  "[Snowflake] invalid value for option " + key + ": " + value,
				Code: adbc.StatusInvalidArgument,
			}
		}
		return nil
	case OptionStreamRetryEnabled:
		switch value {
		case adbc.OptionValueEnabled:
			c.streamRetryEnabled = true
		case adbc.OptionValueDisabled:
			c.streamRetryEnabled = false
		default:
			return adbc.Error{
				Msg:  "[Snowflake] invalid value for option " + key + ": " + value,
				Code: adbc.StatusInvalidArgument,
			}
		}
		return nil
	case OptionGeographyOutputFormat:
		if err := validateGeoOutputFormat(key, value); err != nil {
			return err
		}
		_, err := c.cn.ExecContext(ctx, fmt.Sprintf("ALTER SESSION SET GEOGRAPHY_OUTPUT_FORMAT = '%s'", value), nil)
		if err != nil {
			return errToAdbcErr(adbc.StatusInternal, err)
		}
		c.geographyOutputFormat = value
		return nil
	case OptionGeometryOutputFormat:
		if err := validateGeoOutputFormat(key, value); err != nil {
			return err
		}
		_, err := c.cn.ExecContext(ctx, fmt.Sprintf("ALTER SESSION SET GEOMETRY_OUTPUT_FORMAT = '%s'", value), nil)
		if err != nil {
			return errToAdbcErr(adbc.StatusInternal, err)
		}
		c.geometryOutputFormat = value
		return nil
	default:
		return c.Base().SetOption(ctx, key, value)
	}
}
