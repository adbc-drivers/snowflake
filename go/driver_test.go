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

package snowflake_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"database/sql"
	sqldriver "database/sql/driver"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/adbc-drivers/driverbase-go/validation"
	driver "github.com/adbc-drivers/snowflake/go"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/google/uuid"
	"github.com/snowflakedb/gosnowflake/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

// quoteIdentifier quotes a Snowflake identifier to handle special characters and preserve case.
// This is used for table names, schema names, catalog names, and column names.
func quoteIdentifier(identifier string) string {
	escaped := strings.ReplaceAll(identifier, `"`, `""`)
	return fmt.Sprintf(`"%s"`, escaped)
}

type SnowflakeQuirks struct {
	dsn           string
	mem           *memory.CheckedAllocator
	connector     sqldriver.Connector
	catalogName   string
	schemaName    string
	vendorVersion *regexp.Regexp
}

func (s *SnowflakeQuirks) SetupDriver(t *testing.T) driverbase.DriverWithContext {
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	cfg, err := gosnowflake.ParseDSN(s.dsn)
	require.NoError(t, err)

	s.vendorVersion, err = regexp.Compile(`^[0-9]+\.[0-9]+\.[0-9]+$`)
	require.NoError(t, err)

	cfg.Schema = s.schemaName
	s.connector = gosnowflake.NewConnector(gosnowflake.SnowflakeDriver{}, *cfg)
	return driver.NewDriver(s.mem)
}

func (s *SnowflakeQuirks) TearDownDriver(t *testing.T, _ driverbase.DriverWithContext) {
	s.mem.AssertSize(t, 0)
}

func (s *SnowflakeQuirks) DatabaseOptions() map[string]string {
	return map[string]string{
		adbc.OptionKeyURI:   s.dsn,
		driver.OptionSchema: s.schemaName,
		// use int64 not decimal128 for the tests
		driver.OptionUseHighPrecision: adbc.OptionValueDisabled,
	}
}

func (s *SnowflakeQuirks) getSqlTypeFromArrowType(dt arrow.DataType) string {
	switch dt.ID() {
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64:
		return "INTEGER"
	case arrow.FLOAT32:
		return "float4"
	case arrow.FLOAT64:
		return "double"
	case arrow.STRING:
		return "text"
	default:
		return ""
	}
}

func getArr(arr arrow.Array) any {
	var (
		v   any
		err error
	)
	switch arr := arr.(type) {
	case *array.Int8:
		val := arr.Int8Values()
		v, err = gosnowflake.Array(&val)
	case *array.Uint8:
		val := arr.Uint8Values()
		v, err = gosnowflake.Array(&val)
	case *array.Int16:
		val := arr.Int16Values()
		v, err = gosnowflake.Array(&val)
	case *array.Uint16:
		val := arr.Uint16Values()
		v, err = gosnowflake.Array(&val)
	case *array.Int32:
		val := arr.Int32Values()
		v, err = gosnowflake.Array(&val)
	case *array.Uint32:
		val := arr.Uint32Values()
		v, err = gosnowflake.Array(&val)
	case *array.Int64:
		val := arr.Int64Values()
		v, err = gosnowflake.Array(&val)
	case *array.Uint64:
		val := arr.Uint64Values()
		v, err = gosnowflake.Array(&val)
	case *array.Float32:
		val := arr.Float32Values()
		v, err = gosnowflake.Array(&val)
	case *array.Float64:
		val := arr.Float64Values()
		v, err = gosnowflake.Array(&val)
	case *array.String:
		val := make([]string, arr.Len())
		for i := range arr.Len() {
			if arr.IsNull(i) {
				continue
			}
			val[i] = arr.Value(i)
		}
		v, err = gosnowflake.Array(&val)
	default:
		panic(fmt.Errorf("unimplemented type %s", arr.DataType()))
	}
	if err != nil {
		panic(err)
	}
	return v
}

func (s *SnowflakeQuirks) CreateSampleTable(tableName string, r arrow.RecordBatch) (err error) {
	var b strings.Builder
	b.WriteString("CREATE OR REPLACE TABLE ")
	b.WriteString(quoteIdentifier(tableName))
	b.WriteString(" (")

	for i := range r.NumCols() {
		if i != 0 {
			b.WriteString(", ")
		}
		f := r.Schema().Field(int(i))
		b.WriteString(quoteIdentifier(f.Name))
		b.WriteByte(' ')
		b.WriteString(s.getSqlTypeFromArrowType(f.Type))
	}

	b.WriteString(")")
	db := sql.OpenDB(s.connector)
	defer func() {
		err = errors.Join(err, db.Close())
	}()

	if _, err := db.Exec(b.String()); err != nil {
		return err
	}

	insertQuery := "INSERT INTO " + quoteIdentifier(tableName) + " VALUES ("
	bindings := strings.Repeat("?,", int(r.NumCols()))
	insertQuery += bindings[:len(bindings)-1] + ")"

	args := make([]any, 0, r.NumCols())
	for _, col := range r.Columns() {
		args = append(args, getArr(col))
	}

	_, err = db.Exec(insertQuery, args...)
	return err
}

func (s *SnowflakeQuirks) DropTable(cnxn adbc.ConnectionWithContext, tblname string) error {
	ctx := context.Background()
	stmt, err := cnxn.NewStatement(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err = stmt.Close(ctx); err != nil {
			panic(err)
		}
	}()

	if err = stmt.SetSqlQuery(ctx, `DROP TABLE IF EXISTS `+quoteIdentifier(tblname)); err != nil {
		return err
	}

	_, err = stmt.ExecuteUpdate(ctx)
	return err
}

func (s *SnowflakeQuirks) Alloc() memory.Allocator                     { return s.mem }
func (s *SnowflakeQuirks) BindParameter(_ int) string                  { return "?" }
func (s *SnowflakeQuirks) SupportsBulkIngest(string) bool              { return true }
func (s *SnowflakeQuirks) SupportsConcurrentStatements() bool          { return true }
func (s *SnowflakeQuirks) SupportsCurrentCatalogSchema() bool          { return true }
func (s *SnowflakeQuirks) SupportsExecuteSchema() bool                 { return true }
func (s *SnowflakeQuirks) SupportsGetSetOptions() bool                 { return true }
func (s *SnowflakeQuirks) SupportsGetTableSchema() bool                { return true }
func (s *SnowflakeQuirks) SupportsPartitionedData() bool               { return false }
func (s *SnowflakeQuirks) SupportsStatistics() bool                    { return true }
func (s *SnowflakeQuirks) SupportsTransactions() bool                  { return true }
func (s *SnowflakeQuirks) SupportsGetParameterSchema() bool            { return false }
func (s *SnowflakeQuirks) SupportsDynamicParameterBinding() bool       { return false }
func (s *SnowflakeQuirks) SupportsErrorIngestIncompatibleSchema() bool { return false }
func (s *SnowflakeQuirks) Catalog() string                             { return s.catalogName }
func (s *SnowflakeQuirks) DBSchema() string                            { return s.schemaName }
func (s *SnowflakeQuirks) GetMetadata(code adbc.InfoCode) any {
	switch code {
	case adbc.InfoDriverName:
		return "ADBC Driver Foundry Driver for Snowflake"
	// runtime/debug.ReadBuildInfo doesn't currently work for tests
	// github.com/golang/go/issues/33976
	case adbc.InfoDriverVersion:
		return "(unknown or development build)"
	case adbc.InfoDriverArrowVersion:
		return "v18.9.0"
	case adbc.InfoVendorVersion:
		return s.vendorVersion
	case adbc.InfoVendorArrowVersion:
		return "(unknown or development build)"
	case adbc.InfoDriverADBCVersion:
		return adbc.AdbcVersion1_1_0
	case adbc.InfoCode(flightsql.SqlInfoCatalogTerm):
		return "database"
	case adbc.InfoCode(flightsql.SqlInfoSchemaTerm):
		return "schema"
	case adbc.InfoVendorName:
		return "Snowflake"
	}

	return nil
}

func (s *SnowflakeQuirks) SampleTableSchemaMetadata(tblName string, dt arrow.DataType) arrow.Metadata {
	switch dt.ID() {
	case arrow.STRING:
		return arrow.MetadataFrom(map[string]string{
			"DATA_TYPE": "VARCHAR(16777216)", "PRIMARY_KEY": "N",
		})
	case arrow.INT64:
		return arrow.MetadataFrom(map[string]string{
			"DATA_TYPE": "NUMBER(38,0)", "PRIMARY_KEY": "N",
		})
	}
	return arrow.Metadata{}
}

func createTempSchema(database string, uri string) string {
	db, err := sql.Open("snowflake", uri)
	if err != nil {
		panic(err)
	}
	defer func() {
		err := db.Close()
		if err != nil {
			panic(err)
		}
	}()

	schemaName := strings.ToUpper("ADBC_TESTING_" + strings.ReplaceAll(uuid.New().String(), "-", "_"))
	_, err = db.Exec(`CREATE SCHEMA ` + database + `.` + schemaName)
	if err != nil {
		panic(err)
	}

	return schemaName
}

func dropTempSchema(uri, schema string) {
	db, err := sql.Open("snowflake", uri)
	if err != nil {
		panic(err)
	}
	defer func() {
		if err = db.Close(); err != nil {
			panic(err)
		}
	}()

	_, err = db.Exec(`DROP SCHEMA ` + schema)
	if err != nil {
		panic(err)
	}
}

func getSnowflakeURI(t *testing.T) string {
	t.Helper()
	uri := os.Getenv("SNOWFLAKE_URI")
	if uri == "" {
		t.Skip("no SNOWFLAKE_URI defined, skip snowflake driver tests")
	}
	return strings.TrimPrefix(uri, "snowflake://")
}

func withQuirks(t *testing.T, fn func(*SnowflakeQuirks)) {
	uri := getSnowflakeURI(t)
	database := os.Getenv("SNOWFLAKE_DATABASE")

	if database == "" {
		t.Skip("no SNOWFLAKE_DATABASE defined, skip snowflake driver tests")
	}

	// avoid multiple runs clashing by operating in a fresh schema and then
	// dropping that schema when we're done.
	q := &SnowflakeQuirks{dsn: uri, catalogName: database, schemaName: createTempSchema(database, uri)}
	t.Cleanup(func() {
		dropTempSchema(uri, q.schemaName)
	})

	fn(q)
}

func generateTraceparent() string {
	traceID := make([]byte, 16)
	_, _ = rand.Read(traceID)

	spanID := make([]byte, 8)
	_, _ = rand.Read(spanID)

	return fmt.Sprintf("00-%s-%s-01", hex.EncodeToString(traceID), hex.EncodeToString(spanID))
}

func TestValidation(t *testing.T) {
	withQuirks(t, func(q *SnowflakeQuirks) {
		suite.Run(t, &validation.DatabaseTests{Quirks: q})
		suite.Run(t, &validation.ConnectionTests{Quirks: q})
		suite.Run(t, &validation.StatementTests{Quirks: q})
	})
}

func TestSnowflake(t *testing.T) {
	withQuirks(t, func(q *SnowflakeQuirks) {
		suite.Run(t, &SnowflakeTests{Quirks: q})
	})
}

// ---- Additional Tests --------------------

type SnowflakeTests struct {
	suite.Suite

	Quirks *SnowflakeQuirks

	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
	stmt   adbc.StatementWithContext
}

func (suite *SnowflakeTests) SetupTest() {
	var err error
	suite.ctx = context.Background()
	suite.driver = suite.Quirks.SetupDriver(suite.T())
	suite.db, err = suite.driver.NewDatabaseWithContext(suite.ctx, suite.Quirks.DatabaseOptions())
	suite.NoError(err)
	suite.cnxn, err = suite.db.Open(suite.ctx)
	suite.NoError(err)
	suite.stmt, err = suite.cnxn.NewStatement(suite.ctx)
	suite.NoError(err)
}

func (suite *SnowflakeTests) TearDownTest() {
	suite.NoError(suite.stmt.Close(suite.ctx))
	suite.NoError(suite.cnxn.Close(suite.ctx))
	suite.Quirks.TearDownDriver(suite.T(), suite.driver)
	suite.cnxn = nil
	suite.NoError(suite.db.Close(suite.ctx))
	suite.db = nil
	suite.driver = nil
}

type customTransport struct {
	base   http.RoundTripper
	called bool
}

func (t *customTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.called = true
	return t.base.RoundTrip(r)
}

func (suite *SnowflakeTests) TestNewDatabaseWithOptions() {
	t := suite.T()

	drv := suite.Quirks.SetupDriver(t).(driver.Driver)

	t.Run("WithTransporter", func(t *testing.T) {
		transport := &customTransport{base: http.DefaultTransport}
		dbOptions := suite.Quirks.DatabaseOptions()
		// Add trace parent to the options.
		dbOptions[adbc.OptionKeyTelemetryTraceParent] = generateTraceparent()
		db, err := drv.NewDatabaseWithOptions(dbOptions,
			driver.WithTransporter(transport))
		suite.NoError(err)
		suite.NotNil(db)
		cnxn, err := db.Open(suite.ctx)
		suite.NoError(err)

		// Confirm database trace parent is non-empty and propagated to the connection trace parent
		dbImpl, ok := db.(driverbase.DatabaseImpl)
		suite.True(ok, "expecting db to implement interface 'driverbase.DatabaseImpl'")
		dTp := dbImpl.Base().GetTraceParent()
		cnxnImpl, ok := cnxn.(driverbase.ConnectionImpl)
		suite.True(ok, "expecting cnxn to implement interface 'driverbase.ConnectionImpl'")
		cTp := cnxnImpl.Base().GetTraceParent()
		suite.NotEmpty(t, dTp)
		suite.NotEmpty(t, cTp)
		suite.Equal(dTp, cTp, "expecting database and connection trace parent to be equal")

		suite.NoError(db.Close(suite.ctx))
		suite.NoError(cnxn.Close(suite.ctx))
		suite.True(transport.called)
	})
}

func (suite *SnowflakeTests) TestSqlIngestTimestamp() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest"))

	sessionTimezone := "UTC"
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf(`ALTER SESSION SET TIMEZONE = "%s"`, sessionTimezone)))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	sc := arrow.NewSchema([]arrow.Field{{
		Name: "col", Type: arrow.FixedWidthTypes.Timestamp_us,
		Nullable: true,
	}, {
		Name: "col2", Type: arrow.FixedWidthTypes.Time64us,
		Nullable: true,
	}, {
		Name: "col3", Type: arrow.PrimitiveTypes.Int64,
		Nullable: true,
	},
	}, nil)

	bldr := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer bldr.Release()

	tbldr := bldr.Field(0).(*array.TimestampBuilder)
	tbldr.AppendValues([]arrow.Timestamp{0, 0, 42}, []bool{false, true, true})
	tmbldr := bldr.Field(1).(*array.Time64Builder)
	tmbldr.AppendValues([]arrow.Time64{420000, 0, 86000}, []bool{true, false, true})
	ibldr := bldr.Field(2).(*array.Int64Builder)
	ibldr.AppendValues([]int64{-1, 25, 0}, []bool{true, true, false})

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest" ORDER BY "col" ASC NULLS FIRST`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()
	suite.Truef(array.RecordEqual(rec, result), "expected: %s\ngot: %s", rec, result)
	suite.False(rdr.Next())

	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestRecordAndStreamAreEquivalent() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_bind"))
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_bind_stream"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{
			Name: "col_string", Type: arrow.BinaryTypes.String,
			Nullable: true,
		},
		{
			Name: "col_binary", Type: arrow.BinaryTypes.Binary,
			Nullable: true,
		},
		{
			Name: "col_boolean", Type: arrow.FixedWidthTypes.Boolean,
			Nullable: true,
		},
		{
			Name: "col_date32", Type: arrow.FixedWidthTypes.Date32,
			Nullable: true,
		},
		{
			Name: "col_time64ns", Type: arrow.FixedWidthTypes.Time64ns,
			Nullable: true,
		},
		{
			Name: "col_time64us", Type: arrow.FixedWidthTypes.Time64us,
			Nullable: true,
		},
		{
			Name: "col_time32ms", Type: arrow.FixedWidthTypes.Time32ms,
			Nullable: true,
		},
		{
			Name: "col_time32s", Type: arrow.FixedWidthTypes.Time32s,
			Nullable: true,
		},
		{
			Name: "col_timestamp_ns", Type: arrow.FixedWidthTypes.Timestamp_ns,
			Nullable: true,
		},
		{
			Name: "col_timestamp_us", Type: arrow.FixedWidthTypes.Timestamp_us,
			Nullable: true,
		},
		{
			Name: "col_timestamp_s", Type: arrow.FixedWidthTypes.Timestamp_s,
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{-1, 0, 25}, nil)
	bldr.Field(1).(*array.Float64Builder).AppendValues([]float64{-1.1, 0, 25.95}, nil)
	bldr.Field(2).(*array.StringBuilder).AppendValues([]string{"first", "second", "third"}, nil)
	bldr.Field(3).(*array.BinaryBuilder).AppendValues([][]byte{[]byte("first"), []byte("second"), []byte("third")}, nil)
	bldr.Field(4).(*array.BooleanBuilder).AppendValues([]bool{true, false, true}, nil)
	bldr.Field(5).(*array.Date32Builder).AppendValues([]arrow.Date32{1, 2, 3}, nil)
	bldr.Field(6).(*array.Time64Builder).AppendValues([]arrow.Time64{1, 2, 3}, nil)
	bldr.Field(7).(*array.Time64Builder).AppendValues([]arrow.Time64{1, 2, 3}, nil)
	bldr.Field(8).(*array.Time32Builder).AppendValues([]arrow.Time32{1, 2, 3}, nil)
	bldr.Field(9).(*array.Time32Builder).AppendValues([]arrow.Time32{1, 2, 3}, nil)
	bldr.Field(10).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(11).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(12).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	stream, err := array.NewRecordReader(sc, []arrow.RecordBatch{rec})
	suite.Require().NoError(err)
	defer stream.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_bind"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_bind" ORDER BY "col_int64" ASC`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	resultBind := rdr.RecordBatch()

	// New session to clean up TEMPORARY resources in Snowflake associated with the previous one
	suite.NoError(suite.stmt.Close(suite.ctx))
	suite.NoError(suite.cnxn.Close(suite.ctx))
	suite.cnxn, err = suite.db.Open(suite.ctx)
	suite.NoError(err)
	suite.stmt, err = suite.cnxn.NewStatement(suite.ctx)
	suite.NoError(err)

	suite.Require().NoError(suite.stmt.BindStream(suite.ctx, stream))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_bind_stream"))
	n, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_bind_stream" ORDER BY "col_int64" ASC`))
	rdr, n, err = suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	resultBindStream := rdr.RecordBatch()

	suite.Truef(array.RecordEqual(resultBind, resultBindStream), "expected: %s\ngot: %s", resultBind, resultBindStream)
	suite.False(rdr.Next())

	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestRoundtripTypes() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_roundtrip"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{
			Name: "col_string", Type: arrow.BinaryTypes.String,
			Nullable: true,
		},
		{
			Name: "col_binary", Type: arrow.BinaryTypes.Binary,
			Nullable: true,
		},
		{
			Name: "col_boolean", Type: arrow.FixedWidthTypes.Boolean,
			Nullable: true,
		},
		{
			Name: "col_date32", Type: arrow.FixedWidthTypes.Date32,
			Nullable: true,
		},
		{
			Name: "col_time64ns", Type: arrow.FixedWidthTypes.Time64ns,
			Nullable: true,
		},
		{
			Name: "col_time64us", Type: arrow.FixedWidthTypes.Time64us,
			Nullable: true,
		},
		{
			Name: "col_time32ms", Type: arrow.FixedWidthTypes.Time32ms,
			Nullable: true,
		},
		{
			Name: "col_time32s", Type: arrow.FixedWidthTypes.Time32s,
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{-1, 0, 25}, nil)
	bldr.Field(1).(*array.Float64Builder).AppendValues([]float64{-1.1, 0, 25.95}, nil)
	bldr.Field(2).(*array.StringBuilder).AppendValues([]string{"first", "second", "third"}, nil)
	bldr.Field(3).(*array.BinaryBuilder).AppendValues([][]byte{[]byte("first"), []byte("second"), []byte("third")}, nil)
	bldr.Field(4).(*array.BooleanBuilder).AppendValues([]bool{true, false, true}, nil)
	bldr.Field(5).(*array.Date32Builder).AppendValues([]arrow.Date32{1, 2, 3}, nil)
	bldr.Field(6).(*array.Time64Builder).AppendValues([]arrow.Time64{1, 2, 3}, nil)
	bldr.Field(7).(*array.Time64Builder).AppendValues([]arrow.Time64{1, 2, 3}, nil)
	bldr.Field(8).(*array.Time32Builder).AppendValues([]arrow.Time32{1, 2, 3}, nil)
	bldr.Field(9).(*array.Time32Builder).AppendValues([]arrow.Time32{1, 2, 3}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_roundtrip"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_roundtrip" ORDER BY "col_int64" ASC`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()
	suite.Truef(array.RecordEqual(rec, result), "expected: %s\ngot: %s", rec, result)
	suite.False(rdr.Next())

	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestTimestampTypes() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_timestamps"))

	sessionTimezone := "America/Phoenix"
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf(`ALTER SESSION SET TIMEZONE = "%s"`, sessionTimezone)))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_timestamp_ns", Type: arrow.FixedWidthTypes.Timestamp_ns,
			Nullable: true,
		},
		{
			Name: "col_timestamp_us", Type: arrow.FixedWidthTypes.Timestamp_us,
			Nullable: true,
		},
		{
			Name: "col_timestamp_ms", Type: arrow.FixedWidthTypes.Timestamp_ms,
			Nullable: true,
		},
		{
			Name: "col_timestamp_s", Type: arrow.FixedWidthTypes.Timestamp_s,
			Nullable: true,
		},
		{
			Name: "col_timestamp_s_tz", Type: &arrow.TimestampType{Unit: arrow.Second, TimeZone: "EST"},
			Nullable: true,
		},
		{
			Name: "col_timestamp_s_ntz", Type: &arrow.TimestampType{Unit: arrow.Second},
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	bldr.Field(1).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(2).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(3).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(4).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(5).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	bldr.Field(6).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_timestamps"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_timestamps" ORDER BY "col_int64" ASC`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_timestamp_ns", Type: &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: sessionTimezone},
			Nullable: true,
		},
		{
			Name: "col_timestamp_us", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: sessionTimezone},
			Nullable: true,
		},
		{
			Name: "col_timestamp_ms", Type: &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: sessionTimezone},
			Nullable: true,
		},
		{
			Name: "col_timestamp_s", Type: &arrow.TimestampType{Unit: arrow.Second, TimeZone: sessionTimezone},
			Nullable: true,
		},
		{
			Name: "col_timestamp_s_tz", Type: &arrow.TimestampType{Unit: arrow.Second, TimeZone: sessionTimezone},
			Nullable: true,
		},
		{
			Name: "col_timestamp_s_ntz", Type: &arrow.TimestampType{Unit: arrow.Second},
			Nullable: true,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_timestamp_ns": 1,
			"col_timestamp_us": 1,
			"col_timestamp_ms": 1,
			"col_timestamp_s": 1,
			"col_timestamp_s_tz": 1,
			"col_timestamp_s_ntz": 1
		},
		{
			"col_int64": 2,
			"col_timestamp_ns": 2,
			"col_timestamp_us": 2,
			"col_timestamp_ms": 2,
			"col_timestamp_s": 2,
			"col_timestamp_s_tz": 2,
			"col_timestamp_s_ntz": 2
		},
		{
			"col_int64": 3,
			"col_timestamp_ns": 3,
			"col_timestamp_us": 3,
			"col_timestamp_ms": 3,
			"col_timestamp_s": 3,
			"col_timestamp_s_tz": 3,
			"col_timestamp_s_ntz": 3
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestDate64Type() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_date64"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_date64", Type: arrow.FixedWidthTypes.Date64,
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	bldr.Field(1).(*array.Date64Builder).AppendValues([]arrow.Date64{86400000, 172800000, 259200000}, nil) // 1,2,3 days of milliseconds

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_date64"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_date64" ORDER BY "col_int64" ASC`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_date64", Type: arrow.FixedWidthTypes.Date32,
			Nullable: true,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_date64": 1
		},
		{
			"col_int64": 2,
			"col_date64": 2
		},
		{
			"col_int64": 3,
			"col_date64": 3
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestHighPrecision() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_high_precision"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{
			Name: "col_decimal128_whole", Type: &arrow.Decimal128Type{Precision: 38, Scale: 0},
			Nullable: true,
		},
		{
			Name: "col_decimal128_fractional", Type: &arrow.Decimal128Type{Precision: 38, Scale: 2},
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	bldr.Field(1).(*array.Float64Builder).AppendValues([]float64{1.2, 2.34, 3.456}, nil)
	bldr.Field(2).(*array.Decimal128Builder).AppendValues([]decimal128.Num{decimal128.FromI64(123), decimal128.FromI64(456), decimal128.FromI64(789)}, nil)
	num1, err := decimal128.FromString("123", 38, 2)
	suite.Require().NoError(err)
	num2, err := decimal128.FromString("456.7", 38, 2)
	suite.Require().NoError(err)
	num3, err := decimal128.FromString("891.01", 38, 2)
	suite.Require().NoError(err)
	bldr.Field(3).(*array.Decimal128Builder).AppendValues([]decimal128.Num{num1, num2, num3}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_high_precision"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_high_precision" ORDER BY "col_int64" ASC`))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueEnabled))
	defer func() {
		suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueDisabled))
	}()
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{ // INT64 -> DECIMAL(38, 0) on roundtrip
			Name: "col_int64", Type: &arrow.Decimal128Type{Precision: 38, Scale: 0},
			Nullable: true,
		},
		{ // Preserved on roundtrip
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{ // Preserved on roundtrip
			Name: "col_decimal128_whole", Type: &arrow.Decimal128Type{Precision: 38, Scale: 0},
			Nullable: true,
		},
		{ // Preserved on roundtrip
			Name: "col_decimal128_fractional", Type: &arrow.Decimal128Type{Precision: 38, Scale: 2},
			Nullable: true,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_float64": 1.2,
			"col_decimal128_whole": 123,
			"col_decimal128_fractional": 123.00
		},
		{
			"col_int64": 2,
			"col_float64": 2.34,
			"col_decimal128_whole": 456,
			"col_decimal128_fractional": 456.70
		},
		{
			"col_int64": 3,
			"col_float64": 3.456,
			"col_decimal128_whole": 789,
			"col_decimal128_fractional": 891.01
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestLowPrecision() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_high_precision"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{
			Name: "col_decimal128_whole", Type: &arrow.Decimal128Type{Precision: 38, Scale: 0},
			Nullable: true,
		},
		{
			Name: "col_decimal128_fractional", Type: &arrow.Decimal128Type{Precision: 38, Scale: 2},
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	bldr.Field(1).(*array.Float64Builder).AppendValues([]float64{1.2, 2.34, 3.456}, nil)
	bldr.Field(2).(*array.Decimal128Builder).AppendValues([]decimal128.Num{decimal128.FromI64(123), decimal128.FromI64(456), decimal128.FromI64(789)}, nil)
	num1, err := decimal128.FromString("123", 38, 2)
	suite.Require().NoError(err)
	num2, err := decimal128.FromString("456.7", 38, 2)
	suite.Require().NoError(err)
	num3, err := decimal128.FromString("891.01", 38, 2)
	suite.Require().NoError(err)
	bldr.Field(3).(*array.Decimal128Builder).AppendValues([]decimal128.Num{num1, num2, num3}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_high_precision"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_high_precision" ORDER BY "col_int64" ASC`))
	// OptionUseHighPrecision already disabled
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{ // Preserved on roundtrip
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{ // Preserved on roundtrip
			Name: "col_float64", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
		{ // DECIMAL(38, 0) -> INT64 on roundtrip
			Name: "col_decimal128_whole", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{ // DECIMAL(38, 2) -> FLOAT64 on roundtrip
			Name: "col_decimal128_fractional", Type: arrow.PrimitiveTypes.Float64,
			Nullable: true,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_float64": 1.2,
			"col_decimal128_whole": 123,
			"col_decimal128_fractional": 123.00
		},
		{
			"col_int64": 2,
			"col_float64": 2.34,
			"col_decimal128_whole": 456,
			"col_decimal128_fractional": 456.70
		},
		{
			"col_int64": 3,
			"col_float64": 3.456,
			"col_decimal128_whole": 789,
			"col_decimal128_fractional": 891.01
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestStructType() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_struct"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_struct", Type: arrow.StructOf([]arrow.Field{
				{Name: "name", Type: arrow.BinaryTypes.String},
				{Name: "age", Type: arrow.PrimitiveTypes.Int64},
			}...),
			Nullable: true,
		},
		{
			Name: "col_struct_of_struct", Type: arrow.StructOf([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64},
				{Name: "nested", Type: arrow.StructOf([]arrow.Field{
					{Name: "nested_id", Type: arrow.PrimitiveTypes.Int64},
					{Name: "ready", Type: arrow.FixedWidthTypes.Boolean},
				}...)},
			}...),
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

	struct1bldr := bldr.Field(1).(*array.StructBuilder)
	struct1bldr.AppendValues([]bool{true, true, true})
	struct1bldr.FieldBuilder(0).(*array.StringBuilder).AppendValues([]string{"one", "two", "three"}, nil)
	struct1bldr.FieldBuilder(1).(*array.Int64Builder).AppendValues([]int64{10, 20, 30}, nil)

	struct2bldr := bldr.Field(2).(*array.StructBuilder)
	struct2bldr.AppendValues([]bool{true, false, true})
	struct2bldr.FieldBuilder(0).(*array.Int64Builder).AppendValues([]int64{1, 0, 3}, nil)

	struct3bldr := struct2bldr.FieldBuilder(1).(*array.StructBuilder)
	struct3bldr.AppendValues([]bool{true, false, true})
	struct3bldr.FieldBuilder(0).(*array.Int64Builder).AppendValues([]int64{1, 0, 3}, nil)
	struct3bldr.FieldBuilder(1).(*array.BooleanBuilder).AppendValues([]bool{true, false, false}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_struct"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_struct" ORDER BY "col_int64" ASC`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_struct", Type: arrow.BinaryTypes.String,
			Nullable: true,
		},
		{
			Name: "col_struct_of_struct", Type: arrow.BinaryTypes.String,
			Nullable: true,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_struct": "{\n  \"age\": 10,\n  \"name\": \"one\"\n}",
			"col_struct_of_struct": "{\n  \"id\": 1,\n  \"nested\": {\n    \"nested_id\": 1,\n    \"ready\": true\n  }\n}"
		},
		{
			"col_int64": 2,
			"col_struct": "{\n  \"age\": 20,\n  \"name\": \"two\"\n}"
		},
		{
			"col_int64": 3,
			"col_struct": "{\n  \"age\": 30,\n  \"name\": \"three\"\n}",
			"col_struct_of_struct": "{\n  \"id\": 3,\n  \"nested\": {\n    \"nested_id\": 3,\n    \"ready\": false\n  }\n}"
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)
	logicalTypeStruct, ok := result.Schema().Field(1).Metadata.GetValue("logicalType")
	suite.True(ok)
	suite.Equal("OBJECT", logicalTypeStruct)
	logicalTypeStructStruct, ok := result.Schema().Field(2).Metadata.GetValue("logicalType")
	suite.True(ok)
	suite.Equal("OBJECT", logicalTypeStructStruct)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestMapType() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_map"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_map", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64),
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

	mapbldr := bldr.Field(1).(*array.MapBuilder)
	keybldr := mapbldr.KeyBuilder().(*array.StringBuilder)
	itembldr := mapbldr.ItemBuilder().(*array.Int64Builder)

	mapbldr.Append(true)
	keybldr.Append("key1")
	itembldr.Append(1)
	// keybldr.Append("key1a") TODO(joellubi): Snowflake returns 'SQL execution internal error', seemingly for repetition levels > 0
	// itembldr.Append(11)
	mapbldr.Append(true)
	keybldr.Append("key2")
	itembldr.Append(2)
	mapbldr.Append(true)
	keybldr.Append("key3")
	itembldr.Append(3)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_map"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_map" ORDER BY "col_int64" ASC`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_map", Type: arrow.BinaryTypes.String,
			Nullable: true,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_map": "{\n  \"key1\": 1\n}"
		},
		{
			"col_int64": 2,
			"col_map": "{\n  \"key2\": 2\n}"
		},
		{
			"col_int64": 3,
			"col_map": "{\n  \"key3\": 3\n}"
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)
	logicalTypeMap, ok := result.Schema().Field(1).Metadata.GetValue("logicalType")
	suite.True(ok)
	suite.Equal("OBJECT", logicalTypeMap)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestSqlIngestListType() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_list"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_list", Type: arrow.ListOf(arrow.BinaryTypes.String),
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

	listbldr := bldr.Field(1).(*array.ListBuilder)
	listvalbldr := listbldr.ValueBuilder().(*array.StringBuilder)
	listbldr.Append(true)
	listvalbldr.Append("one")
	// listvalbldr.Append("one2") TODO(joellubi): Snowflake returns 'SQL execution internal error', seemingly for repetition levels > 0
	listbldr.Append(true)
	listvalbldr.Append("two")
	listbldr.Append(true)
	listvalbldr.Append("three")

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_list"))
	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(3, n)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT * FROM "bulk_ingest_list" ORDER BY "col_int64" ASC`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(3, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_list", Type: arrow.BinaryTypes.String,
			Nullable: true,
		},
	}, nil)

	expectedRecord, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), expectedSchema, bytes.NewReader([]byte(`
	[
		{
			"col_int64": 1,
			"col_list": "[\n  \"one\"\n]"
		},
		{
			"col_int64": 2,
			"col_list": "[\n  \"two\"\n]"
		},
		{
			"col_int64": 3,
			"col_list": "[\n  \"three\"\n]"
		}
	]
	`)))
	suite.Require().NoError(err)
	defer expectedRecord.Release()

	suite.Truef(array.RecordEqual(expectedRecord, result), "expected: %s\ngot: %s", expectedRecord, result)
	extensionName, ok := result.Schema().Field(1).Metadata.GetValue("ARROW:extension:name")
	suite.Require().True(ok)
	suite.Equal("arrow.json", extensionName)

	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestStatementEmptyResultSet() {
	// Regression test for https://github.com/apache/arrow-adbc/issues/863
	suite.NoError(suite.stmt.SetSqlQuery(suite.ctx, "SHOW WAREHOUSES"))

	// XXX: there IS data in this result set, but Snowflake doesn't
	// appear to support getting the results as Arrow
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.True(rdr.Next())
	rec := rdr.RecordBatch()
	suite.Equal(n, rec.NumRows())

	// Snowflake may add more columns to the result of this query in the future,
	// so we just test a subset known to be supported at the time of writing
	expectedFieldNames := []string{
		"name",
		"state",
		"type",
		"size",
		"running",
		"queued",
		"is_default",
		"is_current",
		"auto_suspend",
		"auto_resume",
		"available",
		"provisioning",
		"quiescing",
		"other",
		"created_on",
		"resumed_on",
		"updated_on",
		"owner",
		"comment",
		"resource_monitor",
		"actives",
		"pendings",
		"failed",
		"suspended",
		"uuid",
		"owner_role_type",
	}

	fields := rec.Schema().Fields()
outer: // Check that each of the expected field names are in the result schema
	for _, expectedFieldName := range expectedFieldNames {
		for _, f := range fields {
			if f.Name == expectedFieldName {
				continue outer
			}
		}
		suite.Failf("unexpected result schema", "column '%s' expected but not found", expectedFieldName)
	}

	suite.False(rdr.Next())
	suite.NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestGetObjectsColumnMetadata() {
	r := suite.Require()
	ctx := suite.ctx
	catalog, schema := suite.Quirks.Catalog(), suite.Quirks.DBSchema()
	table := "ADBCXDBC"
	type columnCase struct {
		decl, typeName string
		snowflakeType  int16
		size           int32
		sqlType        int16
		digits, sub    int16
		radix          int16
		octets         int32
	}
	// Snowflake result type ID, column size, Flight SQL type, decimal digits,
	// datetime subcode, precision radix and octet length. -1 denotes null.
	cases := []columnCase{
		{"INT IDENTITY NOT NULL", "NUMBER", 0, 38, 3, 0, -1, 10, -1},
		{"NUMBER(18,4) DEFAULT 42", "NUMBER", 0, 18, 3, 4, -1, 10, -1},
		{"DECIMAL(12,0)", "NUMBER", 0, 12, 3, 0, -1, 10, -1},
		{"INT", "NUMBER", 0, 38, 3, 0, -1, 10, -1},
		{"INT AS (c3 + 1)", "NUMBER", 0, 38, 3, 0, -1, 10, -1},
		{"DECFLOAT", "DECFLOAT", 0, 38, 2015, -1, -1, 10, -1},
		{"FLOAT", "FLOAT", 1, 15, 8, -1, -1, 10, -1},
		{"VARCHAR(23) NOT NULL", "TEXT", 2, 23, 12, -1, -1, -1, 92},
		{"CHAR(6)", "TEXT", 2, 6, 12, -1, -1, -1, 24},
		{"BINARY(17)", "BINARY", 11, 17, -2, -1, -1, -1, 17},
		{"BOOLEAN", "BOOLEAN", 13, 1, 16, -1, -1, -1, -1},
		{"DATE", "DATE", 3, 10, 9, -1, 1, -1, -1},
		{"TIME(3)", "TIME", 12, 12, 9, 3, 2, -1, -1},
		{"TIME(0)", "TIME", 12, 8, 9, 0, 2, -1, -1},
		{"TIMESTAMP_NTZ(0)", "TIMESTAMP_NTZ", 8, 19, 9, 0, 3, -1, -1},
		{"TIMESTAMP_LTZ(4)", "TIMESTAMP_LTZ", 6, 24, 9, 4, 5, -1, -1},
		{"TIMESTAMP_TZ(6)", "TIMESTAMP_TZ", 7, 26, 9, 6, 5, -1, -1},
		{"TIMESTAMP_NTZ", "TIMESTAMP_NTZ", 8, 29, 9, 9, 3, -1, -1},
		{"VARIANT", "VARIANT", 5, -1, 2016, -1, -1, -1, -1},
		{"OBJECT", "OBJECT", 9, -1, -16384, -1, -1, -1, -1},
		{"ARRAY", "ARRAY", 10, -1, 50, -1, -1, -1, -1},
		{"GEOGRAPHY", "GEOGRAPHY", 14, -1, 12, -1, -1, -1, -1},
		{"GEOMETRY", "GEOMETRY", 15, -1, 12, -1, -1, -1, -1},
		{"VECTOR(FLOAT, 3)", "VECTOR", 16, 3, 50, -1, -1, -1, -1},
	}

	definitions := make([]string, len(cases))
	for i, tc := range cases {
		definitions[i] = fmt.Sprintf("c%d %s", i, tc.decl)
	}
	exec := func(query string) {
		suite.T().Helper()
		r.NoError(suite.stmt.SetSqlQuery(ctx, query))
		_, err := suite.stmt.ExecuteUpdate(ctx)
		r.NoError(err)
	}
	exec("CREATE TEMPORARY TABLE " + table + " (" + strings.Join(definitions, ", ") + ")")
	defer exec("DROP TABLE " + table)

	for _, mode := range []string{adbc.OptionValueDisabled, adbc.OptionValueEnabled} {
		suite.Run("high_precision="+mode, func() {
			r := suite.Require()
			opts := suite.cnxn.(adbc.GetSetOptionsWithContext)
			r.NoError(opts.SetOption(ctx, driver.OptionUseHighPrecision, mode))
			reader, err := suite.cnxn.GetObjects(ctx, adbc.ObjectDepthAll, &catalog, &schema, &table, nil, nil)
			r.NoError(err)
			defer reader.Release()
			r.True(reader.Next())
			rec := reader.RecordBatch()
			r.EqualValues(1, rec.NumRows())
			schemas := rec.Column(1).(*array.List).ListValues().(*array.Struct)
			r.Equal(1, schemas.Len())
			tables := schemas.Field(1).(*array.List).ListValues().(*array.Struct)
			r.Equal(1, tables.Len())
			r.Equal(table, tables.Field(0).(*array.String).Value(0))
			cols := tables.Field(2).(*array.List).ListValues().(*array.Struct)
			r.Equal(len(cases), cols.Len())
			field := func(name string) arrow.Array {
				idx, ok := cols.DataType().(*arrow.StructType).FieldIdx(name)
				r.True(ok, name)
				return cols.Field(idx)
			}
			names := field("column_name").(*array.String)
			byName := make(map[string]int, cols.Len())
			for i := range cols.Len() {
				r.False(names.IsNull(i))
				r.NotContains(byName, names.Value(i))
				byName[names.Value(i)] = i
			}

			positions := field("ordinal_position").(*array.Int32)
			snowflakeTypes := field("xdbc_data_type").(*array.Int16)
			sqlTypes := field("xdbc_sql_data_type").(*array.Int16)
			typeNames := field("xdbc_type_name").(*array.String)
			nullable := field("xdbc_nullable").(*array.Int16)
			isNullable := field("xdbc_is_nullable").(*array.String)
			defaults := field("xdbc_column_def").(*array.String)
			auto := field("xdbc_is_autoincrement").(*array.Boolean)
			generated := field("xdbc_is_generatedcolumn").(*array.Boolean)
			for _, name := range []string{"ordinal_position", "xdbc_data_type", "xdbc_sql_data_type", "xdbc_type_name",
				"xdbc_nullable", "xdbc_is_nullable", "xdbc_is_autoincrement", "xdbc_is_generatedcolumn"} {
				r.Zero(field(name).NullN(), name)
			}
			for _, name := range []string{"remarks", "xdbc_scope_catalog", "xdbc_scope_schema", "xdbc_scope_table"} {
				r.Equal(cols.Len(), field(name).NullN(), name)
			}
			checkInt16 := func(name string, i int, want int16) {
				suite.T().Helper()
				values := field(name).(*array.Int16)
				r.Equal(want == -1, values.IsNull(i), "%s %s", names.Value(i), name)
				if want != -1 {
					r.Equal(want, values.Value(i), "%s %s", names.Value(i), name)
				}
			}
			checkInt32 := func(name string, i int, want int32) {
				suite.T().Helper()
				values := field(name).(*array.Int32)
				r.Equal(want == -1, values.IsNull(i), "%s %s", names.Value(i), name)
				if want != -1 {
					r.Equal(want, values.Value(i), "%s %s", names.Value(i), name)
				}
			}
			for ordinal, tc := range cases {
				name := fmt.Sprintf("C%d", ordinal)
				i, ok := byName[name]
				r.True(ok, "missing %s %s", name, tc.decl)
				r.Equal(int32(ordinal+1), positions.Value(i), tc.decl)
				r.Equal(tc.snowflakeType, snowflakeTypes.Value(i), tc.decl)
				r.Equal(tc.sqlType, sqlTypes.Value(i), tc.decl)
				r.Equal(tc.typeName, typeNames.Value(i), tc.decl)
				checkInt32("xdbc_column_size", i, tc.size)
				checkInt16("xdbc_decimal_digits", i, tc.digits)
				checkInt16("xdbc_datetime_sub", i, tc.sub)
				checkInt16("xdbc_num_prec_radix", i, tc.radix)
				checkInt32("xdbc_char_octet_length", i, tc.octets)
				r.Equal(ordinal == 0, auto.Value(i), tc.decl)
				r.Equal(ordinal == 4, generated.Value(i), tc.decl)
				if strings.Contains(tc.decl, "NOT NULL") {
					r.Equal(int16(0), nullable.Value(i), tc.decl)
					r.Equal("NO", isNullable.Value(i), tc.decl)
				} else {
					r.Equal(int16(1), nullable.Value(i), tc.decl)
					r.Equal("YES", isNullable.Value(i), tc.decl)
				}
				r.Equal(ordinal != 1, defaults.IsNull(i), tc.decl)
				if ordinal == 1 {
					r.Equal("42", defaults.Value(i), tc.decl)
				}
			}
			r.False(reader.Next())
			r.NoError(reader.Err())
		})
	}
}

func (suite *SnowflakeTests) TestMetadataGetObjectsColumnsXdbc() {

	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest"))

	rec, _, err := array.RecordFromJSON(suite.Quirks.Alloc(), arrow.NewSchema(
		[]arrow.Field{
			{Name: "int64s", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "strings", Type: arrow.BinaryTypes.String, Nullable: true},
		}, nil), strings.NewReader(`[
			{"int64s": 42, "strings": "foo"},
			{"int64s": -42, "strings": null},
			{"int64s": 0, "strings": ""}
		]`))
	suite.Require().NoError(err)
	defer rec.Release()

	suite.Require().NoError(suite.Quirks.CreateSampleTable("bulk_ingest", rec))
	suite.Require().NoError(suite.Quirks.CreateSampleTable("bulk_ingest2", rec))

	db := sql.OpenDB(suite.Quirks.connector)
	defer testutil.CheckedClose(suite.T(), db)

	_, err = db.ExecContext(suite.ctx, `ALTER TABLE "bulk_ingest2" ADD CONSTRAINT bulk_ingest2_pk PRIMARY KEY ("int64s", "strings")`)
	suite.Require().NoError(err)

	_, err = db.ExecContext(suite.ctx, `ALTER TABLE "bulk_ingest" ADD CONSTRAINT bulk_ingest_pk PRIMARY KEY ("int64s", "strings")`)
	suite.Require().NoError(err)

	_, err = db.ExecContext(suite.ctx, `ALTER TABLE "bulk_ingest" ADD CONSTRAINT uniq_col UNIQUE ("int64s")`)
	suite.Require().NoError(err)

	_, err = db.ExecContext(suite.ctx, `ALTER TABLE "bulk_ingest" ADD CONSTRAINT bulk_ingest_fk FOREIGN KEY ("int64s", "strings") REFERENCES "bulk_ingest2"`)
	suite.Require().NoError(err)

	var (
		expectedColnames    = []string{"int64s", "strings"}
		expectedPositions   = []string{"1", "2"}
		expectedDataTypes   = []string{"NUMBER", "TEXT"}
		expectedComments    = []string{"", ""}
		expectedConstraints = []struct {
			Name, Type string
		}{
			{Name: "BULK_INGEST_PK", Type: "PRIMARY KEY"},
			{Name: "BULK_INGEST_FK", Type: "FOREIGN KEY"},
			{Name: "UNIQ_COL", Type: "UNIQUE"},
		}
		expectedXdbcDataType     = []string{"0", "2"}
		expectedXdbcTypeName     = []string{"NUMBER", "TEXT"}
		expectedXdbcSqlDataType  = []string{"3", "12"}
		expectedXdbcNullable     = []string{"1", "1"}
		expectedXdbcIsNullable   = []string{"YES", "YES"}
		expectedXdbcScale        = []string{"0", "0"}
		expectedXdbcNumPrecRadix = []string{"10", "0"}
		expectedXdbcCharMaxLen   = []string{"38", "16777216"}
		// Snowflake distinguishes maximum characters from bytes (up to four per UTF-8 character).
		// https://docs.snowflake.com/en/sql-reference/info-schema/columns
		expectedXdbcCharOctetLen = []string{"0", "67108864"}
		expectedXdbcDateTimeSub  = []string{"0", "0"}
	)

	rdr, err := suite.cnxn.GetObjects(suite.ctx, adbc.ObjectDepthColumns, nil, nil, nil, nil, nil)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Truef(adbc.GetObjectsSchema.Equal(rdr.Schema()), "expected: %s\ngot: %s", adbc.GetObjectsSchema, rdr.Schema())
	suite.True(rdr.Next())
	rec = rdr.RecordBatch()
	suite.Greater(rec.NumRows(), int64(0))
	var (
		foundExpected        = false
		catalogDbSchemasList = rec.Column(1).(*array.List)
		catalogDbSchemas     = catalogDbSchemasList.ListValues().(*array.Struct)
		dbSchemaNames        = catalogDbSchemas.Field(0).(*array.String)
		dbSchemaTablesList   = catalogDbSchemas.Field(1).(*array.List)
		dbSchemaTables       = dbSchemaTablesList.ListValues().(*array.Struct)
		tableColumnsList     = dbSchemaTables.Field(2).(*array.List)
		tableColumns         = tableColumnsList.ListValues().(*array.Struct)
		tableConstraintsList = dbSchemaTables.Field(3).(*array.List)
		tableConstraints     = tableConstraintsList.ListValues().(*array.Struct)

		colnames          = make([]string, 0)
		positions         = make([]string, 0)
		comments          = make([]string, 0)
		constraints       = make([]struct{ Name, Type string }, 0)
		xdbcDataTypes     = make([]string, 0)
		dataTypes         = make([]string, 0)
		xdbcTypeNames     = make([]string, 0)
		xdbcCharMaxLens   = make([]string, 0)
		xdbcScales        = make([]string, 0)
		xdbcNumPrecRadixs = make([]string, 0)
		xdbcNullables     = make([]string, 0)
		xdbcSqlDataTypes  = make([]string, 0)
		xdbcDateTimeSub   = make([]string, 0)
		xdbcCharOctetLen  = make([]string, 0)
		xdbcIsNullables   = make([]string, 0)
	)
	for row := range rec.NumRows() {
		dbSchemaIdxStart, dbSchemaIdxEnd := catalogDbSchemasList.ValueOffsets(int(row))
		for dbSchemaIdx := dbSchemaIdxStart; dbSchemaIdx < dbSchemaIdxEnd; dbSchemaIdx++ {
			schemaName := dbSchemaNames.Value(int(dbSchemaIdx))
			tblIdxStart, tblIdxEnd := dbSchemaTablesList.ValueOffsets(int(dbSchemaIdx))
			for tblIdx := tblIdxStart; tblIdx < tblIdxEnd; tblIdx++ {
				tableName := dbSchemaTables.Field(0).(*array.String).Value(int(tblIdx))

				if strings.EqualFold(schemaName, suite.Quirks.DBSchema()) && strings.EqualFold("bulk_ingest", tableName) {
					foundExpected = true

					colIdxStart, colIdxEnd := tableColumnsList.ValueOffsets(int(tblIdx))
					for colIdx := colIdxStart; colIdx < colIdxEnd; colIdx++ {
						name := tableColumns.Field(0).(*array.String).Value(int(colIdx))
						colnames = append(colnames, strings.ToLower(name))

						pos := tableColumns.Field(1).(*array.Int32).Value(int(colIdx))
						positions = append(positions, strconv.Itoa(int(pos)))

						comments = append(comments, tableColumns.Field(2).(*array.String).Value(int(colIdx)))

						suite.False(tableColumns.Field(3).IsNull(int(colIdx)))
						xdt := tableColumns.Field(3).(*array.Int16).Value(int(colIdx))
						xdbcDataTypes = append(xdbcDataTypes, strconv.Itoa(int(xdt)))

						dataType := tableColumns.Field(4).(*array.String).Value(int(colIdx))
						dataTypes = append(dataTypes, dataType)
						xdbcTypeNames = append(xdbcTypeNames, dataType)

						// these are column size attributes used for either precision for numbers OR the length for text
						maxLenOrPrecision := tableColumns.Field(5).(*array.Int32).Value(int(colIdx))
						xdbcCharMaxLens = append(xdbcCharMaxLens, strconv.Itoa(int(maxLenOrPrecision)))

						scale := tableColumns.Field(6).(*array.Int16).Value(int(colIdx))
						xdbcScales = append(xdbcScales, strconv.Itoa(int(scale)))

						radix := tableColumns.Field(7).(*array.Int16).Value(int(colIdx))
						xdbcNumPrecRadixs = append(xdbcNumPrecRadixs, strconv.Itoa(int(radix)))

						isnull := tableColumns.Field(8).(*array.Int16).Value(int(colIdx))
						xdbcNullables = append(xdbcNullables, strconv.Itoa(int(isnull)))

						sqlType := tableColumns.Field(10).(*array.Int16).Value(int(colIdx))
						xdbcSqlDataTypes = append(xdbcSqlDataTypes, strconv.Itoa(int(sqlType)))

						dtPrec := tableColumns.Field(11).(*array.Int16).Value(int(colIdx))
						xdbcDateTimeSub = append(xdbcDateTimeSub, strconv.Itoa(int(dtPrec)))

						charOctetLen := tableColumns.Field(12).(*array.Int32).Value(int(colIdx))
						xdbcCharOctetLen = append(xdbcCharOctetLen, strconv.Itoa(int(charOctetLen)))

						xdbcIsNullables = append(xdbcIsNullables, tableColumns.Field(13).(*array.String).Value(int(colIdx)))
					}

					conIdxStart, conIdxEnd := tableConstraintsList.ValueOffsets(int(tblIdx))
					for conIdx := conIdxStart; conIdx < conIdxEnd; conIdx++ {
						constraints = append(
							constraints,
							struct {
								Name string
								Type string
							}{
								Name: tableConstraints.Field(0).(*array.String).Value(int(conIdx)),
								Type: tableConstraints.Field(1).(*array.String).Value(int(conIdx)),
							})

					}
				}
			}
		}
	}

	suite.False(rdr.Next())
	suite.True(foundExpected)
	suite.ElementsMatch(expectedColnames, colnames)
	suite.ElementsMatch(expectedPositions, positions)
	suite.ElementsMatch(expectedComments, comments)
	suite.ElementsMatch(expectedConstraints, constraints)
	suite.ElementsMatch(expectedXdbcDataType, xdbcDataTypes)
	suite.ElementsMatch(expectedDataTypes, dataTypes)
	suite.ElementsMatch(expectedXdbcTypeName, xdbcTypeNames)
	suite.ElementsMatch(expectedXdbcCharMaxLen, xdbcCharMaxLens)
	suite.ElementsMatch(expectedXdbcScale, xdbcScales)
	suite.ElementsMatch(expectedXdbcNumPrecRadix, xdbcNumPrecRadixs)
	suite.ElementsMatch(expectedXdbcNullable, xdbcNullables)
	suite.ElementsMatch(expectedXdbcSqlDataType, xdbcSqlDataTypes)
	suite.ElementsMatch(expectedXdbcDateTimeSub, xdbcDateTimeSub)
	suite.ElementsMatch(expectedXdbcCharOctetLen, xdbcCharOctetLen)
	suite.ElementsMatch(expectedXdbcIsNullable, xdbcIsNullables)

}

func (suite *SnowflakeTests) TestMetadataGetObjectsColumnsBinaryXdbc() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "binary_columns"))

	db := sql.OpenDB(suite.Quirks.connector)
	defer testutil.CheckedClose(suite.T(), db)

	_, err := db.ExecContext(suite.ctx, `CREATE TABLE "binary_columns" (COL_BINARY BINARY, COL_BINARY_N BINARY(10))`)
	suite.Require().NoError(err)
	defer func() {
		_ = suite.Quirks.DropTable(suite.cnxn, "binary_columns")
	}()

	var (
		expectedColnames  = []string{"col_binary", "col_binary_n"}
		expectedTypeNames = []string{"BINARY", "BINARY"}
		expectedColSizes  = []string{"8388608", "10"}
	)

	catalog := suite.Quirks.Catalog()
	schema := suite.Quirks.DBSchema()
	filterTable := "binary_columns"

	rdr, err := suite.cnxn.GetObjects(suite.ctx, adbc.ObjectDepthColumns, &catalog, &schema, &filterTable, nil, nil)
	suite.Require().NoError(err)
	defer rdr.Release()

	var (
		foundExpected = false
		colnames      = make([]string, 0)
		typeNames     = make([]string, 0)
		colSizes      = make([]string, 0)
	)

	for rdr.Next() {
		rec := rdr.RecordBatch()
		catalogDbSchemasList := rec.Column(1).(*array.List)
		catalogDbSchemas := catalogDbSchemasList.ListValues().(*array.Struct)
		dbSchemaNames := catalogDbSchemas.Field(0).(*array.String)
		dbSchemaTablesList := catalogDbSchemas.Field(1).(*array.List)
		dbSchemaTables := dbSchemaTablesList.ListValues().(*array.Struct)
		tableColumnsList := dbSchemaTables.Field(2).(*array.List)
		tableColumns := tableColumnsList.ListValues().(*array.Struct)

		for row := range rec.NumRows() {
			dbSchemaIdxStart, dbSchemaIdxEnd := catalogDbSchemasList.ValueOffsets(int(row))
			for dbSchemaIdx := dbSchemaIdxStart; dbSchemaIdx < dbSchemaIdxEnd; dbSchemaIdx++ {
				schemaName := dbSchemaNames.Value(int(dbSchemaIdx))
				tblIdxStart, tblIdxEnd := dbSchemaTablesList.ValueOffsets(int(dbSchemaIdx))
				for tblIdx := tblIdxStart; tblIdx < tblIdxEnd; tblIdx++ {
					tableName := dbSchemaTables.Field(0).(*array.String).Value(int(tblIdx))
					if strings.EqualFold(schemaName, suite.Quirks.DBSchema()) && strings.EqualFold("binary_columns", tableName) {
						foundExpected = true

						colIdxStart, colIdxEnd := tableColumnsList.ValueOffsets(int(tblIdx))
						for colIdx := colIdxStart; colIdx < colIdxEnd; colIdx++ {
							name := tableColumns.Field(0).(*array.String).Value(int(colIdx))
							colnames = append(colnames, strings.ToLower(name))

							typeNames = append(typeNames, tableColumns.Field(4).(*array.String).Value(int(colIdx)))

							colSize := tableColumns.Field(5).(*array.Int32).Value(int(colIdx))
							colSizes = append(colSizes, strconv.Itoa(int(colSize)))
							suite.Equal(int16(11), array.ValueAsAny(tableColumns.Field(3), int(colIdx)))
							suite.Equal(int16(-2), array.ValueAsAny(tableColumns.Field(10), int(colIdx)))
							suite.Equal(colSize, array.ValueAsAny(tableColumns.Field(12), int(colIdx)))
						}
					}
				}
			}
		}
	}

	suite.NoError(rdr.Err())
	suite.True(foundExpected)
	suite.ElementsMatch(expectedColnames, colnames)
	suite.ElementsMatch(expectedTypeNames, typeNames)
	suite.ElementsMatch(expectedColSizes, colSizes)
}

func (suite *SnowflakeTests) TestNewDatabaseGetSetOptions() {
	key1, val1 := "key1", "val1"
	key2, val2 := "key2", "val2"

	db, err := suite.driver.NewDatabaseWithContext(suite.ctx, map[string]string{
		key1: val1,
		key2: val2,
	})
	suite.Require().NoError(err)
	suite.Require().NotNil(db)
	defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)

	getSetDB, ok := db.(adbc.GetSetOptionsWithContext)
	suite.Require().True(ok)

	optVal1, err := getSetDB.GetOption(suite.ctx, key1)
	suite.Require().NoError(err)
	suite.Equal(optVal1, val1)
	optVal2, err := getSetDB.GetOption(suite.ctx, key2)
	suite.Require().NoError(err)
	suite.Equal(optVal2, val2)

	// set a new value for key1 and check that it was set
	newVal1 := "newval1"
	err = getSetDB.SetOption(suite.ctx, key1, newVal1)
	suite.Require().NoError(err)
	optVal1, err = getSetDB.GetOption(suite.ctx, key1)
	suite.Require().NoError(err)
	suite.Equal(optVal1, newVal1)
	// check that key2 is unchanged
	optVal2, err = getSetDB.GetOption(suite.ctx, key2)
	suite.Require().NoError(err)
	suite.Equal(optVal2, val2)
}

func (suite *SnowflakeTests) TestTimestampSnow() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `ALTER SESSION SET TIMEZONE = "America/New_York"`))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SHOW WAREHOUSES"))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.True(rdr.Next())
	rec := rdr.RecordBatch()
	for _, f := range rec.Schema().Fields() {
		st, ok := f.Metadata.GetValue("SNOWFLAKE_TYPE")
		if !ok {
			continue
		}
		if st == "timestamp_ltz" {
			suite.Require().IsType(&arrow.TimestampType{}, f.Type)
			suite.Equal("America/New_York", f.Type.(*arrow.TimestampType).TimeZone)
		}
	}
}

func (suite *SnowflakeTests) TestBooleanType() {
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "select * from (SELECT CAST(TRUE  as BOOLEAN) as BOOLEANTYPE) as \"_\" where 0 = 1"))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	for _, f := range rdr.Schema().Fields() {
		st, ok := f.Metadata.GetValue("SNOWFLAKE_TYPE")
		if !ok {
			continue
		}
		if st == "boolean" {
			suite.Require().IsType(&arrow.BooleanType{}, f.Type)
		}
	}
}

func (suite *SnowflakeTests) TestGeometryAsGeoArrow() {
	// With geography/geometry output format set to EWKB: columns returned as geoarrow.wkb binary
	opts := suite.Quirks.DatabaseOptions()
	opts[driver.OptionGeographyOutputFormat] = "EWKB"
	opts[driver.OptionGeometryOutputFormat] = "EWKB"

	db, err := suite.driver.NewDatabaseWithContext(suite.ctx, opts)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)

	cnxn, err := db.Open(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), cnxn, suite.ctx)

	stmt, err := cnxn.NewStatement(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)

	suite.Require().NoError(stmt.SetSqlQuery(suite.ctx,
		"SELECT TO_GEOGRAPHY('POINT(-122.35 47.62)') AS geog, TO_GEOMETRY('POINT(0 0)') AS geom"))
	rdr, _, err := stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.True(rdr.Next())
	rec := rdr.RecordBatch()

	// GEOGRAPHY column should be binary with geoarrow.wkb extension
	geogField := rec.Schema().Field(0)
	suite.Equal(arrow.BINARY, geogField.Type.ID())
	extName, ok := geogField.Metadata.GetValue("ARROW:extension:name")
	suite.True(ok)
	suite.Equal("geoarrow.wkb", extName)

	// GEOMETRY column should also be binary with geoarrow.wkb extension
	geomField := rec.Schema().Field(1)
	suite.Equal(arrow.BINARY, geomField.Type.ID())
	extName, ok = geomField.Metadata.GetValue("ARROW:extension:name")
	suite.True(ok)
	suite.Equal("geoarrow.wkb", extName)
}

func (suite *SnowflakeTests) TestGeometryAsText() {
	// Default behavior (GeoJSON): GEOGRAPHY/GEOMETRY returned as UTF-8 strings
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx,
		"SELECT TO_GEOGRAPHY('POINT(-122.35 47.62)') AS geog, TO_GEOMETRY('POINT(0 0)') AS geom"))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.True(rdr.Next())
	rec := rdr.RecordBatch()

	// GEOGRAPHY column should be UTF-8 string
	geogField := rec.Schema().Field(0)
	suite.Equal(arrow.STRING, geogField.Type.ID())
	_, hasExt := geogField.Metadata.GetValue("ARROW:extension:name")
	suite.False(hasExt, "GeoJSON format should not set geoarrow extension metadata")

	// GEOMETRY column should also be UTF-8 string
	geomField := rec.Schema().Field(1)
	suite.Equal(arrow.STRING, geomField.Type.ID())
	_, hasExt = geomField.Metadata.GetValue("ARROW:extension:name")
	suite.False(hasExt, "GeoJSON format should not set geoarrow extension metadata")

	// Verify we get actual text data (GeoJSON format)
	geogCol := rec.Column(0).(*array.String)
	suite.Contains(geogCol.Value(0), "Point")
}

func (suite *SnowflakeTests) TestUntypedNullLiteral() {
	// An untyped NULL literal shares UUID's "text, length 0" result metadata;
	// it must stay utf8 rather than be misclassified as a UUID column.
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT NULL AS N"))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()
	suite.Truef(arrow.TypeEqual(arrow.BinaryTypes.String, rdr.Schema().Field(0).Type),
		"SELECT NULL: expected utf8, got %s", rdr.Schema().Field(0).Type)
}

func (suite *SnowflakeTests) TestTimestampPrecisionJson() {
	opts := suite.Quirks.DatabaseOptions()
	opts[driver.OptionMaxTimestampPrecision] = driver.OptionValueMicroseconds

	db, err := suite.driver.NewDatabaseWithContext(suite.ctx, opts)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)
	cnxn, err := db.Open(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), cnxn, suite.ctx)
	stmt, err := cnxn.NewStatement(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)

	id := uuid.New()
	tempTable := "pk_" + strings.ReplaceAll(id.String(), "-", "")

	query := fmt.Sprintf(`CREATE OR REPLACE TABLE %s.%s.%s (
	id INT PRIMARY KEY,
	name STRING);`, suite.Quirks.catalogName, suite.Quirks.schemaName, tempTable)

	suite.Require().NoError(stmt.SetSqlQuery(suite.ctx, query))
	_, err = stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	defer func() {
		cleanup, err := cnxn.NewStatement(suite.ctx)
		suite.Require().NoError(err)
		defer testutil.CheckedCloseWithContext(suite.T(), cleanup, suite.ctx)
		query := fmt.Sprintf("DROP TABLE %s.%s.%s", suite.Quirks.catalogName, suite.Quirks.schemaName, tempTable)
		suite.Require().NoError(cleanup.SetSqlQuery(suite.ctx, query))
		_, err = cleanup.ExecuteUpdate(suite.ctx)
		suite.NoError(err)
	}()

	query = fmt.Sprintf("SHOW PRIMARY KEYS IN TABLE %s.%s.%s", suite.Quirks.catalogName, suite.Quirks.schemaName, tempTable)
	suite.Require().NoError(stmt.SetSqlQuery(suite.ctx, query))
	rdr, _, err := stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	hasRecord := rdr.Next()
	suite.Require().NoError(rdr.Err(), "query: %s", query)
	suite.Require().True(hasRecord, "query: %s", query)
	rec := rdr.RecordBatch()
	suite.Require().NotNil(rec)
	suite.Require().EqualValues(1, rec.NumRows())

	getColIdx := func(name string) int {
		indices := rec.Schema().FieldIndices(name)
		suite.Require().Len(indices, 1, "column: %s", name)
		return indices[0]
	}

	dbName := rec.Column(getColIdx("database_name")).(*array.String).Value(0)
	schema := rec.Column(getColIdx("schema_name")).(*array.String).Value(0)
	tbl := rec.Column(getColIdx("table_name")).(*array.String).Value(0)
	column := rec.Column(getColIdx("column_name")).(*array.String).Value(0)
	keySeq := rec.Column(getColIdx("key_sequence")).(*array.Int64).Value(0)

	createdCol, ok := rec.Column(getColIdx("created_on")).(*array.Timestamp)
	suite.Require().True(ok)
	suite.Require().False(createdCol.IsNull(0))
	// The option caps precision; SHOW results can still use milliseconds.
	unit := createdCol.DataType().(*arrow.TimestampType).Unit
	created := createdCol.Value(0).ToTime(unit)

	suite.True(strings.EqualFold(dbName, suite.Quirks.catalogName))
	suite.True(strings.EqualFold(schema, suite.Quirks.schemaName))
	suite.True(strings.EqualFold(tbl, tempTable))
	suite.True(strings.EqualFold(column, "id"))
	suite.EqualValues(1, keySeq)
	suite.WithinDuration(time.Now().UTC(), created, 2*time.Minute,
		"created_on: raw=%d type=%s", createdCol.Value(0), createdCol.DataType())
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestTimestampPrecision() {

	query_ntz := "select TO_TIMESTAMP_NTZ('0001-01-01 00:00:00.000000000') as Jan01_0001, TO_TIMESTAMP_NTZ('2025-06-02 10:37:56.123456789') as June02_2025, TO_TIMESTAMP_NTZ('9999-12-31 23:59:59.999999999') As December31_9999"
	// Use explicit UTC timezone offset to avoid session timezone dependency
	query_tz := "select '0001-01-01 00:00:00.000000000 +0000'::TIMESTAMP_TZ as Jan01_0001, '2025-06-02 10:37:56.123456789 +0000'::TIMESTAMP_TZ as June02_2025, '9999-12-31 23:59:59.999999999 +0000'::TIMESTAMP_TZ As December31_9999"

	v1, _ := arrow.TimestampFromTime(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC), arrow.Microsecond)
	v2, _ := arrow.TimestampFromTime(time.Date(2025, 6, 2, 10, 37, 56, 123456789, time.UTC), arrow.Microsecond)
	v3, _ := arrow.TimestampFromTime(time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC), arrow.Microsecond)

	// Expected values
	expectedMicrosecondsResults := []arrow.Timestamp{
		v1,
		v2,
		v3,
	}

	expectedNanosecondResults := []arrow.Timestamp{
		//overflows to August 30, 1754 at 22:43:41.128654 UTC.
		arrow.Timestamp(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()),
		arrow.Timestamp(time.Date(2025, 6, 2, 10, 37, 56, 123456789, time.UTC).UnixNano()),
		//overflows to March 30, 1816 at 05:56:08.066278 UTC.
		arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC).UnixNano()),
	}

	suite.queryTimestamps(query_ntz, expectedMicrosecondsResults, expectedNanosecondResults)
	suite.queryTimestamps(query_tz, expectedMicrosecondsResults, expectedNanosecondResults)
}

func (suite *SnowflakeTests) TestTimezonePrecision() {

	location, _ := time.LoadLocation("America/Los_Angeles")

	// Test millisecond precision (3 digits) - TIMESTAMP_TZ(3)
	query_ms := "SELECT '2025-11-24 12:30:00.123 -0800'::TIMESTAMP_TZ(3) as tz3_ms"
	ms_time := time.Date(2025, 11, 24, 12, 30, 0, 123000000, location)
	ms1, _ := arrow.TimestampFromTime(ms_time, arrow.Millisecond)

	expectedMillisecondsResults_ms := []arrow.Timestamp{ms1}
	expectedNanosecondResults_ms := []arrow.Timestamp{
		arrow.Timestamp(ms_time.UnixMilli()),
	}

	suite.queryTimestamps(query_ms, expectedMillisecondsResults_ms, expectedNanosecondResults_ms, false)

	// Test microsecond precision (6 digits) - use TO_TIMESTAMP_TZ and auto-detect precision
	query_us := "SELECT TO_TIMESTAMP_TZ('2025-11-24 12:30:00.123456 -0800') as tz6_us"
	us_time := time.Date(2025, 11, 24, 12, 30, 0, 123456000, location)
	us1, _ := arrow.TimestampFromTime(us_time, arrow.Microsecond)

	expectedMicrosecondsResults_us := []arrow.Timestamp{us1}
	// TO_TIMESTAMP_TZ without explicit scale returns nanosecond precision
	expectedNanosecondResults_us := []arrow.Timestamp{
		arrow.Timestamp(us_time.UnixNano()),
	}

	suite.queryTimestamps(query_us, expectedMicrosecondsResults_us, expectedNanosecondResults_us, false)

	// Test nanosecond precision (9 digits) - use TO_TIMESTAMP_TZ and auto-detect precision
	query_ns := "SELECT TO_TIMESTAMP_TZ('2025-11-24 12:30:00.123456789 -0800') as tz9_ns"
	ns_time := time.Date(2025, 11, 24, 12, 30, 0, 123456789, location)
	ns1, _ := arrow.TimestampFromTime(ns_time, arrow.Microsecond)

	expectedMicrosecondsResults_ns := []arrow.Timestamp{ns1}
	expectedNanosecondResults_ns := []arrow.Timestamp{
		arrow.Timestamp(ns_time.UnixNano()),
	}

	suite.queryTimestamps(query_ns, expectedMicrosecondsResults_ns, expectedNanosecondResults_ns, false)
}

func (suite *SnowflakeTests) queryTimestamps(query string, expectedMicrosecondResults []arrow.Timestamp, expectedNanosecondResults []arrow.Timestamp, testOverflow ...bool) {
	// Default testOverflow to true if not specified
	shouldTestOverflow := true
	if len(testOverflow) > 0 {
		shouldTestOverflow = testOverflow[0]
	}

	// with max microseconds precision
	rec := suite.getTimestamps(query, driver.OptionValueMicroseconds)
	if rec != nil {
		defer rec.Release()
	}
	suite.validateTimestamps(query, rec, expectedMicrosecondResults)

	// with the default nanoseconds precision
	rec = suite.getTimestamps(query, driver.OptionValueNanoseconds)
	if rec != nil {
		defer rec.Release()
	}
	suite.validateTimestamps(query, rec, expectedNanosecondResults)

	// set the strict option to error on overflow
	if shouldTestOverflow {
		rec = suite.getTimestamps(query, driver.OptionValueNanosecondsNoOverflow)
		suite.validateTimestamps(query, rec, nil) // dont expect any results
	}
}

func (suite *SnowflakeTests) getTimestamps(query string, maxTimestampPrecision string) arrow.RecordBatch {

	// with max microseconds precision
	opts := suite.Quirks.DatabaseOptions()
	if maxTimestampPrecision != "" {
		opts[driver.OptionMaxTimestampPrecision] = maxTimestampPrecision
	}
	db, err := suite.driver.NewDatabaseWithContext(suite.ctx, opts)
	suite.Require().NoError(err, "query: %s, precision: %s", query, maxTimestampPrecision)
	defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)
	cnxn, err := db.Open(suite.ctx)
	suite.Require().NoError(err, "query: %s, precision: %s", query, maxTimestampPrecision)
	defer testutil.CheckedCloseWithContext(suite.T(), cnxn, suite.ctx)
	stmt, err := cnxn.NewStatement(suite.ctx)
	suite.Require().NoError(err)
	defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)
	suite.Require().NoError(stmt.SetSqlQuery(suite.ctx, query))
	rdr, _, err := stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err, "query: %s, precision: %s", query, maxTimestampPrecision)

	defer rdr.Release()

	if maxTimestampPrecision == driver.OptionValueNanosecondsNoOverflow {
		suite.Require().False(rdr.Next(), "query: %s, precision: %s", query, maxTimestampPrecision)
		suite.Require().ErrorContains(rdr.Err(), "overflows when converted to nanoseconds",
			"query: %s, precision: %s", query, maxTimestampPrecision)
		return nil
	}

	hasRecord := rdr.Next()
	suite.Require().NoError(rdr.Err(), "query: %s, precision: %s", query, maxTimestampPrecision)
	suite.Require().True(hasRecord, "query: %s, precision: %s", query, maxTimestampPrecision)
	rec := rdr.RecordBatch()
	suite.Require().NotNil(rec)
	rec.Retain()

	return rec
}

func (suite *SnowflakeTests) validateTimestamps(query string, rec arrow.RecordBatch, expected []arrow.Timestamp) {
	if expected != nil {
		suite.Require().NotNil(rec, "query: %s", query)
		suite.Require().EqualValues(len(expected), rec.NumCols())
		for i := range rec.NumCols() {
			col := rec.Column(int(i)).(*array.Timestamp)
			suite.Require().EqualValues(1, col.Len())
			actual := col.Value(0)
			suite.Equal(expected[i], actual, "Mismatch in column %d for the query %s", i, query)
		}
	}
}

func (suite *SnowflakeTests) TestUseHighPrecision() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "NUMBERTYPETEST"))

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `CREATE OR REPLACE TABLE NUMBERTYPETEST (
		NUMBERDECIMAL NUMBER(38,0),
		NUMBERFLOAT NUMBER(15,2)
	)`))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `INSERT INTO NUMBERTYPETEST (NUMBERDECIMAL, NUMBERFLOAT)
		VALUES (1, 1234567.894), (12345678901234567890123456789012345678, 9876543210.987)`))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueEnabled))
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT * FROM NUMBERTYPETEST"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(2, n)
	suite.Truef(arrow.TypeEqual(&arrow.Decimal128Type{Precision: 38, Scale: 0}, rdr.Schema().Field(0).Type), "expected decimal(38, 0), got %s", rdr.Schema().Field(0).Type)
	suite.Truef(arrow.TypeEqual(&arrow.Decimal128Type{Precision: 15, Scale: 2}, rdr.Schema().Field(1).Type), "expected decimal(15, 2), got %s", rdr.Schema().Field(1).Type)

	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueDisabled))
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT * FROM NUMBERTYPETEST"))
	rdr, n, err = suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(2, n)
	suite.Truef(arrow.TypeEqual(arrow.PrimitiveTypes.Int64, rdr.Schema().Field(0).Type), "expected int64, got %s", rdr.Schema().Field(0).Type)
	suite.Truef(arrow.TypeEqual(arrow.PrimitiveTypes.Float64, rdr.Schema().Field(1).Type), "expected float64, got %s", rdr.Schema().Field(1).Type)
	suite.True(rdr.Next())
	rec := rdr.RecordBatch()

	suite.Equal(1234567.89, rec.Column(1).(*array.Float64).Value(0))
	suite.Equal(9876543210.99, rec.Column(1).(*array.Float64).Value(1))
}

func (suite *SnowflakeTests) TestDecimalHighPrecision() {
	for sign := range 2 {
		for scale := range 3 {
			for precision := 3; precision <= 38; precision++ {
				numberString := strings.Repeat("9", precision-scale) + "." + strings.Repeat("9", scale)
				if sign == 1 {
					numberString = "-" + numberString
				}
				query := "SELECT CAST('" + numberString + fmt.Sprintf("' AS NUMBER(%d, %d)) AS RESULT", precision, scale)
				number, err := decimal128.FromString(numberString, int32(precision), int32(scale))
				suite.NoError(err)

				suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueEnabled))
				suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, query))
				rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
				suite.Require().NoError(err)
				defer rdr.Release()

				suite.EqualValues(1, n)
				suite.Truef(arrow.TypeEqual(&arrow.Decimal128Type{Precision: int32(precision), Scale: int32(scale)}, rdr.Schema().Field(0).Type), "expected decimal(%d, %d), got %s", precision, scale, rdr.Schema().Field(0).Type)
				suite.True(rdr.Next())
				rec := rdr.RecordBatch()

				suite.Equal(number, rec.Column(0).(*array.Decimal128).Value(0))
			}
		}
	}
}

func (suite *SnowflakeTests) TestNonIntDecimalLowPrecision() {
	for sign := range 2 {
		for precision := 3; precision <= 38; precision++ {
			scale := 2
			numberString := strings.Repeat("9", precision-scale) + ".99"
			if sign == 1 {
				numberString = "-" + numberString
			}
			query := "SELECT CAST('" + numberString + fmt.Sprintf("' AS NUMBER(%d, %d)) AS RESULT", precision, scale)
			decimalNumber, err := decimal128.FromString(numberString, int32(precision), int32(scale))
			suite.NoError(err)
			number := decimalNumber.ToFloat64(int32(scale))

			suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueDisabled))
			suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, query))
			rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
			suite.Require().NoError(err)
			defer rdr.Release()

			suite.EqualValues(1, n)
			suite.Truef(arrow.TypeEqual(arrow.PrimitiveTypes.Float64, rdr.Schema().Field(0).Type), "expected float64, got %s", rdr.Schema().Field(0).Type)
			suite.True(rdr.Next())
			rec := rdr.RecordBatch()

			value := rec.Column(0).(*array.Float64).Value(0)
			difference := math.Abs(number - value)
			suite.Truef(difference < 1e-13, "expected %f, got %f", number, value)

			suite.False(rdr.Next())
		}
	}
}

func (suite *SnowflakeTests) TestSchemaWithLowPrecision() {
	// This test verifies that the schema type matches the actual data type
	// for NUMBER columns when use_high_precision=false for scale=0 and scale>0
	// This is critical for clients that rely on the schema being correct
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "SCHEMA_TYPE_TEST"))

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `CREATE OR REPLACE TABLE SCHEMA_TYPE_TEST (
		INTEGER_COL NUMBER(10,0),
		DECIMAL_COL NUMBER(10,2)
	)`))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `INSERT INTO SCHEMA_TYPE_TEST VALUES
		(12345, 123.45),
		(67890, 678.90)`))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	// Test with use_high_precision=false
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueDisabled))
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT * FROM SCHEMA_TYPE_TEST"))

	// First test: ExecuteSchema (schema only, no data)
	schemaOnly, err := suite.stmt.(adbc.StatementExecuteSchema).ExecuteSchema(suite.ctx)
	suite.Require().NoError(err)

	// Verify ExecuteSchema returns correct types
	suite.Truef(arrow.TypeEqual(arrow.PrimitiveTypes.Int64, schemaOnly.Field(0).Type),
		"ExecuteSchema INTEGER_COL: expected int64, got %s", schemaOnly.Field(0).Type)
	suite.Truef(arrow.TypeEqual(arrow.PrimitiveTypes.Float64, schemaOnly.Field(1).Type),
		"ExecuteSchema DECIMAL_COL: expected float64, got %s", schemaOnly.Field(1).Type)

	// Second test: ExecuteQuery (schema with data)
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(2, n)

	// Check schema types from ExecuteQuery
	schema := rdr.Schema()
	suite.Truef(arrow.TypeEqual(arrow.PrimitiveTypes.Int64, schema.Field(0).Type),
		"INTEGER_COL: expected int64 in schema, got %s", schema.Field(0).Type)
	suite.Truef(arrow.TypeEqual(arrow.PrimitiveTypes.Float64, schema.Field(1).Type),
		"DECIMAL_COL: expected float64 in schema, got %s", schema.Field(1).Type)

	// Check actual data types in the record
	suite.True(rdr.Next())
	rec := rdr.RecordBatch()

	// Verify INTEGER_COL is actually Int64
	col0 := rec.Column(0)
	suite.Equal(arrow.INT64, col0.DataType().ID(),
		"INTEGER_COL data: expected INT64 type, got %s", col0.DataType())
	suite.Equal(int64(12345), col0.(*array.Int64).Value(0))

	// Verify DECIMAL_COL is actually Float64
	col1 := rec.Column(1)
	suite.Equal(arrow.FLOAT64, col1.DataType().ID(),
		"DECIMAL_COL data: expected FLOAT64 type, got %s", col1.DataType())
	suite.InDelta(123.45, col1.(*array.Float64).Value(0), 0.001)

	// Check second row
	suite.Equal(int64(67890), col0.(*array.Int64).Value(1))
	suite.InDelta(678.90, col1.(*array.Float64).Value(1), 0.001)

	// Verify schema type matches actual data type
	suite.Equal(schema.Field(1).Type.ID(), col1.DataType().ID(),
		"Schema type must match data type for DECIMAL_COL: schema says %s, data is %s",
		schema.Field(1).Type, col1.DataType())
}

func (suite *SnowflakeTests) TestIntDecimalLowPrecision() {
	for sign := range 2 {
		for precision := 3; precision <= 38; precision++ {
			scale := 0
			numberString := strings.Repeat("9", precision-scale)
			if sign == 1 {
				numberString = "-" + numberString
			}
			query := "SELECT CAST('" + numberString + fmt.Sprintf("' AS NUMBER(%d, %d)) AS RESULT", precision, scale)
			decimalNumber, err := decimal128.FromString(numberString, int32(precision), int32(scale))
			suite.NoError(err)
			// The current behavior of the driver for decimal128 values too large to fit into 64 bits is to simply
			// return the low 64 bits of the value.
			number := int64(decimalNumber.LowBits())

			suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueDisabled))
			suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, query))
			rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
			suite.Require().NoError(err)
			defer rdr.Release()

			suite.EqualValues(1, n)
			suite.Truef(arrow.TypeEqual(arrow.PrimitiveTypes.Int64, rdr.Schema().Field(0).Type), "expected int64, got %s", rdr.Schema().Field(0).Type)
			suite.True(rdr.Next())
			rec := rdr.RecordBatch()

			value := rec.Column(0).(*array.Int64).Value(0)
			suite.Equal(number, value)
		}
	}
}

func (suite *SnowflakeTests) TestDescribeOnly() {
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionUseHighPrecision, adbc.OptionValueEnabled))
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT CAST('9999.99' AS NUMBER(6, 2)) AS RESULT"))
	schema, err := suite.stmt.(adbc.StatementExecuteSchema).ExecuteSchema(suite.ctx)
	suite.Require().NoError(err)

	suite.Equal(1, len(schema.Fields()))
	suite.Equal("RESULT", schema.Field(0).Name)
	suite.Truef(arrow.TypeEqual(&arrow.Decimal128Type{Precision: 6, Scale: 2}, schema.Field(0).Type), "expected decimal(6, 2), got %s", schema.Field(0).Type)
}

func (suite *SnowflakeTests) TestAdditionalDriverInfo() {
	rdr, err := suite.cnxn.GetInfo(
		suite.ctx,
		[]adbc.InfoCode{
			adbc.InfoVendorSql,
			adbc.InfoVendorSubstrait,
		},
	)
	suite.Require().NoError(err)
	defer rdr.Release()

	var totalRows int64
	for rdr.Next() {
		rec := rdr.RecordBatch()
		totalRows += rec.NumRows()
		code := rec.Column(0).(*array.Uint32)
		info := rec.Column(1).(*array.DenseUnion)

		for i := range rec.NumRows() {
			if code.Value(int(i)) == uint32(adbc.InfoVendorSql) {
				arr, ok := info.Field(info.ChildID(int(i))).(*array.Boolean)
				suite.Require().True(ok)
				suite.Require().Equal(true, arr.Value(int(i)))
			}
			if code.Value(int(i)) == uint32(adbc.InfoVendorSubstrait) {
				arr, ok := info.Field(info.ChildID(int(i))).(*array.Boolean)
				suite.Require().True(ok)
				suite.Require().Equal(false, arr.Value(int(i)))
			}
		}
	}
	suite.Require().Equal(int64(2), totalRows)
}

func TestJwtAuthenticationUnencryptedValue(t *testing.T) {
	// test doesn't participate in SnowflakeTests because
	// JWT auth has a different behavior
	uri := getSnowflakeURI(t)

	keyValue, ok := os.LookupEnv("SNOWFLAKE_TEST_PKCS8_VALUE")
	if !ok {
		t.Skip("Cannot find the `SNOWFLAKE_TEST_PKCS8_VALUE` value")
	}

	cfg, err := gosnowflake.ParseDSN(uri)
	assert.NoError(t, err)

	ConnectWithJwt(t, cfg, keyValue, "", true)
}

func TestJwtAuthenticationEncryptedValue(t *testing.T) {
	// test doesn't participate in SnowflakeTests because
	// JWT auth has a different behavior
	uri := getSnowflakeURI(t)

	keyValue, ok := os.LookupEnv("SNOWFLAKE_TEST_PKCS8_EN_VALUE")
	if !ok {
		t.Skip("Cannot find the `SNOWFLAKE_TEST_PKCS8_EN_VALUE` value")
	}

	passcode, ok := os.LookupEnv("SNOWFLAKE_TEST_PKCS8_PASS")
	if !ok {
		t.Skip("Cannot find the `SNOWFLAKE_TEST_PKCS8_PASS` value")
	}

	cfg, err := gosnowflake.ParseDSN(uri)
	assert.NoError(t, err)

	ConnectWithJwt(t, cfg, keyValue, passcode, true)
}

func ConnectWithJwt(t *testing.T, cfg *gosnowflake.Config, keyValue, passcode string, isAuthorized bool) {

	// Windows funkiness
	if runtime.GOOS == "windows" {
		keyValue = strings.ReplaceAll(keyValue, "\\r", "\r")
		keyValue = strings.ReplaceAll(keyValue, "\\n", "\n")
	}

	opts := map[string]string{
		driver.OptionAccount:                 cfg.Account,
		adbc.OptionKeyUsername:               cfg.User,
		driver.OptionDatabase:                cfg.Database,
		driver.OptionSchema:                  cfg.Schema,
		driver.OptionAuthType:                driver.OptionValueAuthJwt,
		driver.OptionJwtPrivateKeyPkcs8Value: keyValue,
	}

	if cfg.Warehouse != "" {
		opts[driver.OptionWarehouse] = cfg.Warehouse
	}

	if cfg.Host != "" {
		opts[driver.OptionHost] = cfg.Host
	}

	// if doing encrypted
	if passcode != "" {
		opts[driver.OptionJwtPrivateKeyPkcs8Password] = passcode
	}

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	adbcDriver := driver.NewDriver(mem)
	db, err := adbcDriver.NewDatabaseWithContext(context.Background(), opts)
	assert.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, db, context.Background())

	cnxn, err := db.Open(context.Background())
	if isAuthorized {
		assert.NoError(t, err)
		defer testutil.CheckedCloseWithContext(t, cnxn, context.Background())
	} else {
		adbcErr, ok := err.(adbc.Error)
		assert.True(t, ok)
		assert.Equal(t, adbc.StatusUnauthorized, adbcErr.Code)
	}
}

func (suite *SnowflakeTests) TestJwtPrivateKey() {
	suite.T().Skipf("apache/arrow-adbc#1364")

	// grab the username from the DSN
	cfg, err := gosnowflake.ParseDSN(suite.Quirks.dsn)
	suite.NoError(err)
	username := cfg.User

	// write the generated RSA key out to a file
	writeKey := func(filename string, key []byte) string {
		f, err := os.CreateTemp("", filename)
		suite.NoError(err)
		_, err = f.Write(key)
		suite.NoError(err)
		return f.Name()
	}

	// set the Snowflake user's RSA public key
	setKey := func(privKey *rsa.PrivateKey) {
		suite.NoError(suite.stmt.SetSqlQuery(suite.ctx, "USE ROLE ACCOUNTADMIN"))
		_, err := suite.stmt.ExecuteUpdate(suite.ctx)
		suite.NoError(err)

		if privKey != nil {
			pubKeyBytes, err := x509.MarshalPKIXPublicKey(privKey.Public())
			suite.NoError(err)
			encodedKey := base64.StdEncoding.EncodeToString(pubKeyBytes)
			suite.NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("ALTER USER %s SET RSA_PUBLIC_KEY='%s'", username, encodedKey)))
		} else {
			suite.NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf("ALTER USER %s SET RSA_PUBLIC_KEY=''", username)))
		}
		_, err = suite.stmt.ExecuteUpdate(suite.ctx)
		suite.NoError(err)
	}

	// open a new connection using JWT authentication and verify that a simple query runs
	verifyKey := func(keyFile string) {
		opts := suite.Quirks.DatabaseOptions()
		opts[driver.OptionAuthType] = driver.OptionValueAuthJwt
		opts[driver.OptionJwtPrivateKey] = keyFile
		db, err := suite.driver.NewDatabaseWithContext(suite.ctx, opts)
		suite.NoError(err)
		defer testutil.CheckedCloseWithContext(suite.T(), db, suite.ctx)
		cnxn, err := db.Open(suite.ctx)
		suite.NoError(err)
		defer testutil.CheckedCloseWithContext(suite.T(), cnxn, suite.ctx)
		stmt, err := cnxn.NewStatement(suite.ctx)
		suite.NoError(err)
		defer testutil.CheckedCloseWithContext(suite.T(), stmt, suite.ctx)

		suite.NoError(stmt.SetSqlQuery(suite.ctx, "SELECT 1"))
		rdr, _, err := stmt.ExecuteQuery(suite.ctx)
		defer rdr.Release()
		suite.NoError(err)
	}

	// generate a key and set it the Snowflake user
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	setKey(rsaKey)

	// when the test concludes, reset the user's key
	defer setKey(nil)

	// PKCS1 key
	rsaKeyPem := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(rsaKey),
	})
	pkcs1Key := writeKey("key.pem", rsaKeyPem)
	suite.T().Cleanup(func() { suite.NoError(os.Remove(pkcs1Key)) })
	verifyKey(pkcs1Key)

	// PKCS8 key
	rsaKeyP8Bytes, _ := x509.MarshalPKCS8PrivateKey(rsaKey)
	rsaKeyP8 := pem.EncodeToMemory(&pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: rsaKeyP8Bytes,
	})
	pkcs8Key := writeKey("key.p8", rsaKeyP8)
	suite.T().Cleanup(func() { suite.NoError(os.Remove(pkcs8Key)) })
	verifyKey(pkcs8Key)

	// binary key
	block, _ := pem.Decode([]byte(rsaKeyPem))
	binKey := writeKey("key.bin", block.Bytes)
	suite.T().Cleanup(func() { suite.NoError(os.Remove(binKey)) })
	verifyKey(binKey)
}

func (suite *SnowflakeTests) TestMetadataOnlyQuery() {
	// force more than one chunk for `SHOW FUNCTIONS` which will return
	// JSON data instead of arrow, even though we ask for Arrow
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `ALTER SESSION SET CLIENT_RESULT_CHUNK_SIZE = 50`))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	// since we lowered the CLIENT_RESULT_CHUNK_SIZE this will return at least
	// 1 chunk in addition to the first one. Metadata queries will return JSON
	// no matter what currently.
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SHOW FUNCTIONS`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	recv := int64(0)
	for rdr.Next() {
		recv += rdr.RecordBatch().NumRows()
	}

	// verify that we got the expected number of rows if we sum up
	// all the rows from each record in the stream.
	suite.Equal(n, recv)
}

func (suite *SnowflakeTests) TestEmptyResultSet() {
	// regression test for apache/arrow-adbc#1804
	// this would previously crash
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT 42 WHERE 1=0`))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	recv := int64(0)
	for rdr.Next() {
		recv += rdr.RecordBatch().NumRows()
	}

	// verify that we got the expected number of rows if we sum up
	// all the rows from each record in the stream.
	suite.Equal(n, recv)
	suite.Equal(recv, int64(0))
}

func (suite *SnowflakeTests) TestIngestEmptyChunk() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_empty_chunk"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	emptyRec := bldr.NewRecordBatch()
	defer emptyRec.Release()

	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	// See https://github.com/apache/arrow-adbc/issues/1847
	// Snowflake does not properly handle empty row groups, so need to make sure we don't send any.
	rdr, err := array.NewRecordReader(sc, []arrow.RecordBatch{emptyRec, rec})
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Require().NoError(suite.stmt.BindStream(suite.ctx, rdr))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_empty_chunk"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionStatementIngestWriterConcurrency, "1"))

	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(int64(3), n)
}

// Many small files with concurrent uploads and COPYs often leave files for
// the final COPY to load after the background COPYs finish.
func (suite *SnowflakeTests) TestIngestManySmallFiles() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "bulk_ingest_many_files"))

	sc := arrow.NewSchema([]arrow.Field{
		{
			Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
		{
			Name: "col_string", Type: arrow.BinaryTypes.String,
			Nullable: true,
		},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), sc)
	defer bldr.Release()

	const numBatches, batchSize = 300, 200
	recs := make([]arrow.RecordBatch, numBatches)
	for b := range numBatches {
		for i := range batchSize {
			bldr.Field(0).(*array.Int64Builder).Append(int64(b*batchSize + i))
			bldr.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("row-%d-%d", b, i))
		}
		recs[b] = bldr.NewRecordBatch()
		defer recs[b].Release()
	}

	rdr, err := array.NewRecordReader(sc, recs)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Require().NoError(suite.stmt.BindStream(suite.ctx, rdr))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_many_files"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionStatementIngestTargetFileSize, "1024"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionStatementIngestWriterConcurrency, "8"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionStatementIngestUploadConcurrency, "16"))
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionStatementIngestCopyConcurrency, "8"))

	n, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(numBatches*batchSize, n)
}

func TestIngestCancelContext(t *testing.T) {
	withQuirks(t, func(q *SnowflakeQuirks) {
		ctx := context.Background()

		drv := q.SetupDriver(t)
		defer q.TearDownDriver(t, drv)

		db, err := drv.NewDatabaseWithContext(ctx, q.DatabaseOptions())
		require.NoError(t, err)

		cnxn, err := db.Open(ctx)
		require.NoError(t, err)

		stmt, err := cnxn.NewStatement(ctx)
		require.NoError(t, err)

		require.NoError(t, q.DropTable(cnxn, "bulk_ingest_cancel_context"))

		sc := arrow.NewSchema([]arrow.Field{
			{
				Name: "col_int64", Type: arrow.PrimitiveTypes.Int64,
				Nullable: true,
			},
		}, nil)

		bldr := array.NewRecordBuilder(q.Alloc(), sc)
		defer bldr.Release()

		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

		rec := bldr.NewRecordBatch()
		defer rec.Release()

		rdr, err := array.NewRecordReader(sc, []arrow.RecordBatch{rec})
		require.NoError(t, err)
		defer rdr.Release()

		require.NoError(t, stmt.BindStream(ctx, rdr))
		require.NoError(t, stmt.SetOption(ctx, adbc.OptionKeyIngestTargetTable, "bulk_ingest_cancel_context"))

		var buf bytes.Buffer
		logger := gosnowflake.GetLogger()
		logger.SetOutput(&buf)
		defer logger.SetOutput(os.Stderr)

		ctxCancel, cancel := context.WithCancel(ctx)
		n, err := stmt.ExecuteUpdate(ctxCancel)
		require.NoError(t, err)
		require.EqualValues(t, int64(3), n)
		cancel()

		require.NoError(t, stmt.Close(ctx))
		require.NoError(t, cnxn.Close(ctx))
		require.NoError(t, db.Close(ctx))

		require.Equal(t, "", buf.String())
	})
}

func TestIngestWithQualifiedTableName(t *testing.T) {
	withQuirks(t, func(q *SnowflakeQuirks) {
		ctx := context.Background()

		drv := q.SetupDriver(t)
		defer q.TearDownDriver(t, drv)

		db, err := drv.NewDatabaseWithContext(ctx, q.DatabaseOptions())
		require.NoError(t, err)

		cnxn, err := db.Open(ctx)
		require.NoError(t, err)

		sc := arrow.NewSchema([]arrow.Field{
			{Name: "col_int64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}, nil)

		bldr := array.NewRecordBuilder(q.Alloc(), sc)
		defer bldr.Release()

		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)

		rec := bldr.NewRecordBatch()
		defer rec.Release()

		// Test 2-part name: schema.table
		t.Run("schema_qualified", func(t *testing.T) {
			tblName := "bulk_ingest_schema_qualified"
			require.NoError(t, q.DropTable(cnxn, tblName))

			stmt, err := cnxn.NewStatement(ctx)
			require.NoError(t, err)

			require.NoError(t, stmt.Bind(ctx, rec))
			require.NoError(t, stmt.SetOption(ctx, adbc.OptionKeyIngestTargetTable, tblName))
			require.NoError(t, stmt.SetOption(ctx, adbc.OptionValueIngestTargetDBSchema, q.DBSchema()))

			n, err := stmt.ExecuteUpdate(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 3, n)

			require.NoError(t, stmt.SetSqlQuery(ctx, fmt.Sprintf(`SELECT * FROM "%s"."%s" ORDER BY "col_int64" ASC`, q.DBSchema(), tblName)))
			rdr, _, err := stmt.ExecuteQuery(ctx)
			require.NoError(t, err)
			defer rdr.Release()
			require.True(t, rdr.Next())
			require.EqualValues(t, 3, rdr.RecordBatch().NumRows())

			require.NoError(t, stmt.Close(ctx))
			require.NoError(t, q.DropTable(cnxn, tblName))
		})

		// Test 3-part name: catalog.schema.table
		t.Run("catalog_and_schema_qualified", func(t *testing.T) {
			tblName := "bulk_ingest_fully_qualified"
			require.NoError(t, q.DropTable(cnxn, tblName))

			stmt, err := cnxn.NewStatement(ctx)
			require.NoError(t, err)

			require.NoError(t, stmt.Bind(ctx, rec))
			require.NoError(t, stmt.SetOption(ctx, adbc.OptionKeyIngestTargetTable, tblName))
			require.NoError(t, stmt.SetOption(ctx, adbc.OptionValueIngestTargetCatalog, q.Catalog()))
			require.NoError(t, stmt.SetOption(ctx, adbc.OptionValueIngestTargetDBSchema, q.DBSchema()))

			n, err := stmt.ExecuteUpdate(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 3, n)

			require.NoError(t, stmt.SetSqlQuery(ctx, fmt.Sprintf(`SELECT * FROM "%s"."%s"."%s" ORDER BY "col_int64" ASC`, q.Catalog(), q.DBSchema(), tblName)))
			rdr, _, err := stmt.ExecuteQuery(ctx)
			require.NoError(t, err)
			defer rdr.Release()
			require.True(t, rdr.Next())
			require.EqualValues(t, 3, rdr.RecordBatch().NumRows())

			require.NoError(t, stmt.Close(ctx))
			require.NoError(t, q.DropTable(cnxn, tblName))
		})

		require.NoError(t, cnxn.Close(ctx))
		require.NoError(t, db.Close(ctx))
	})
}

func (suite *SnowflakeTests) TestChangeDatabaseAndGetObjects() {
	newCatalog := os.Getenv("SNOWFLAKE_DATABASE_SECONDARY")
	if newCatalog == "" {
		suite.T().Skip("no SNOWFLAKE_DATABASE_SECONDARY defined")
	}
	newSchema := os.Getenv("SNOWFLAKE_DATABASE_SECONDARY_SCHEMA")
	if newSchema == "" {
		suite.T().Skip("no SNOWFLAKE_DATABASE_SECONDARY_SCHEMA defined")
	}

	tableName := "ADBC_GETOBJECTS_" + strings.ToUpper(strings.ReplaceAll(uuid.New().String(), "-", ""))
	qualifiedTable := quoteIdentifier(newCatalog) + "." + quoteIdentifier(newSchema) + "." + quoteIdentifier(tableName)
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "CREATE TABLE "+qualifiedTable+" (id INTEGER)"))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	defer func() {
		if suite.NoError(suite.stmt.SetSqlQuery(suite.ctx, "DROP TABLE IF EXISTS "+qualifiedTable)) {
			_, err := suite.stmt.ExecuteUpdate(suite.ctx)
			suite.NoError(err)
		}
	}()

	// GetObjects uses a different connection context; it must still find the
	// table after changing the current catalog on this connection.
	cnxnopt, ok := suite.cnxn.(adbc.GetSetOptionsWithContext)
	suite.Require().True(ok)
	suite.Require().NoError(cnxnopt.SetOption(suite.ctx, adbc.OptionKeyCurrentCatalog, newCatalog))

	rdr, err := suite.cnxn.GetObjects(suite.ctx, adbc.ObjectDepthAll, &newCatalog, &newSchema, &tableName, nil, nil)
	suite.Require().NoError(err)
	defer rdr.Release()

	foundTable := false
	for rdr.Next() {
		rec := rdr.RecordBatch()
		catalogNames := rec.Column(0).(*array.String)
		schemaList := rec.Column(1).(*array.List)
		schemas := schemaList.ListValues().(*array.Struct)
		schemaNames := schemas.Field(0).(*array.String)
		tableList := schemas.Field(1).(*array.List)
		tables := tableList.ListValues().(*array.Struct)
		tableNames := tables.Field(0).(*array.String)
		for row := range rec.NumRows() {
			if catalogNames.Value(int(row)) != newCatalog {
				continue
			}
			schemaStart, schemaEnd := schemaList.ValueOffsets(int(row))
			for schemaIdx := schemaStart; schemaIdx < schemaEnd; schemaIdx++ {
				if schemaNames.Value(int(schemaIdx)) != newSchema {
					continue
				}
				tableStart, tableEnd := tableList.ValueOffsets(int(schemaIdx))
				for tableIdx := tableStart; tableIdx < tableEnd; tableIdx++ {
					if tableNames.Value(int(tableIdx)) == tableName {
						foundTable = true
					}
				}
			}
		}
	}
	suite.NoError(rdr.Err())
	suite.True(foundTable, "GetObjects did not return %s", qualifiedTable)
}

func (suite *SnowflakeTests) TestCurrentNamespaceCanceledContext() {
	cnxnopt, ok := suite.cnxn.(adbc.GetSetOptionsWithContext)
	suite.Require().True(ok)

	ctx, cancel := context.WithCancel(suite.ctx)
	cancel()

	_, err := cnxnopt.GetOption(ctx, adbc.OptionKeyCurrentCatalog)
	suite.Error(err)
	_, err = cnxnopt.GetOption(ctx, adbc.OptionKeyCurrentDbSchema)
	suite.Error(err)
}

// Commit and Rollback finish the transaction even if the caller's context is
// canceled.
func (suite *SnowflakeTests) TestCommitRollbackCanceledContext() {
	cnxnopt, ok := suite.cnxn.(adbc.GetSetOptionsWithContext)
	suite.Require().True(ok)
	suite.Require().NoError(cnxnopt.SetOption(suite.ctx, adbc.OptionKeyAutoCommit, adbc.OptionValueDisabled))
	defer func() {
		suite.NoError(cnxnopt.SetOption(suite.ctx, adbc.OptionKeyAutoCommit, adbc.OptionValueEnabled))
	}()

	ctx, cancel := context.WithCancel(suite.ctx)
	cancel()

	suite.NoError(suite.cnxn.Commit(ctx))
	suite.NoError(suite.cnxn.Rollback(ctx))
}

func (suite *SnowflakeTests) TestGetSetClientConfigFile() {
	file := "fileNameJustForTest.json"
	options := map[string]string{
		driver.OptionClientConfigFile: file,
	}
	err := suite.db.SetOptions(suite.ctx, options)
	suite.NoError(err)
	getSetDB, ok := suite.db.(adbc.GetSetOptionsWithContext)
	suite.True(ok)
	result, err := getSetDB.GetOption(suite.ctx, driver.OptionClientConfigFile)
	suite.NoError(err)
	suite.True(file == result)
}

func TestProxyOptions(t *testing.T) {
	ctx := context.Background()
	adbcDriver := driver.NewDriver(memory.DefaultAllocator)
	options := map[string]string{
		driver.OptionProxyHost:     "my.proxy.com",
		driver.OptionProxyPort:     "8080",
		driver.OptionProxyUser:     "myProxyUser",
		driver.OptionProxyPassword: "my_password",
		driver.OptionProxyProtocol: "HTTPS",
	}

	db, err := adbcDriver.NewDatabaseWithContext(ctx, options)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, db, ctx)

	getSetDB, ok := db.(adbc.GetSetOptionsWithContext)
	require.True(t, ok)

	expected := map[string]string{
		driver.OptionProxyHost:     "my.proxy.com",
		driver.OptionProxyPort:     "8080",
		driver.OptionProxyUser:     "myProxyUser",
		driver.OptionProxyPassword: "my_password",
		driver.OptionProxyProtocol: "https",
	}
	for key, value := range expected {
		actual, err := getSetDB.GetOption(ctx, key)
		require.NoError(t, err)
		require.Equal(t, value, actual)
	}
}

func TestProxyHostDefaultsToEmpty(t *testing.T) {
	ctx := context.Background()
	adbcDriver := driver.NewDriver(memory.DefaultAllocator)
	db, err := adbcDriver.NewDatabaseWithContext(ctx, nil)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, db, ctx)

	getSetDB, ok := db.(adbc.GetSetOptionsWithContext)
	require.True(t, ok)
	host, err := getSetDB.GetOption(ctx, driver.OptionProxyHost)
	require.NoError(t, err)
	require.Empty(t, host)
}

func TestInvalidProxyOptions(t *testing.T) {
	ctx := context.Background()
	adbcDriver := driver.NewDriver(memory.DefaultAllocator)
	tests := []struct {
		name  string
		key   string
		value string
	}{
		{name: "port", key: driver.OptionProxyPort, value: "not-a-port"},
		{name: "protocol", key: driver.OptionProxyProtocol, value: "socks5"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := adbcDriver.NewDatabaseWithContext(ctx, map[string]string{tt.key: tt.value})
			require.Error(t, err)
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
		})
	}
}

func TestValidateDefaultParametersDefaultsToEnabled(t *testing.T) {
	ctx := context.Background()
	adbcDriver := driver.NewDriver(memory.DefaultAllocator)
	db, err := adbcDriver.NewDatabaseWithContext(ctx, nil)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, db, ctx)

	getSetDB, ok := db.(adbc.GetSetOptionsWithContext)
	require.True(t, ok)

	// gosnowflake leaves the field unset and treats that as enabled, so the
	// driver must report enabled rather than reading the zero value as false.
	actual, err := getSetDB.GetOption(ctx, driver.OptionValidateDefaultParameters)
	require.NoError(t, err)
	require.Equal(t, adbc.OptionValueEnabled, actual)
}

func TestValidateDefaultParameters(t *testing.T) {
	ctx := context.Background()
	adbcDriver := driver.NewDriver(memory.DefaultAllocator)

	for _, value := range []string{adbc.OptionValueDisabled, adbc.OptionValueEnabled} {
		t.Run(value, func(t *testing.T) {
			db, err := adbcDriver.NewDatabaseWithContext(ctx, map[string]string{
				driver.OptionValidateDefaultParameters: value,
			})
			require.NoError(t, err)
			defer testutil.CheckedCloseWithContext(t, db, ctx)

			getSetDB, ok := db.(adbc.GetSetOptionsWithContext)
			require.True(t, ok)

			actual, err := getSetDB.GetOption(ctx, driver.OptionValidateDefaultParameters)
			require.NoError(t, err)
			require.Equal(t, value, actual)
		})
	}
}

func TestInvalidValidateDefaultParameters(t *testing.T) {
	ctx := context.Background()
	adbcDriver := driver.NewDriver(memory.DefaultAllocator)
	_, err := adbcDriver.NewDatabaseWithContext(ctx, map[string]string{
		driver.OptionValidateDefaultParameters: "maybe",
	})
	require.Error(t, err)
	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
}

// TestValidateDefaultParametersAgainstSnowflake exercises the option end to end:
// it reports how the server resolves CLIENT_VALIDATE_DEFAULT_PARAMETERS and
// confirms that disabling it lets a login succeed that would otherwise fail.
func TestValidateDefaultParametersAgainstSnowflake(t *testing.T) {
	uri := getSnowflakeURI(t)

	ctx := context.Background()

	db, err := sql.Open("snowflake", uri)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	// Informational only: Snowflake does not surface this parameter through SHOW
	// PARAMETERS, so the behavioral subtests below are the real assertions.
	rows, err := db.QueryContext(ctx, "SHOW PARAMETERS LIKE '%VALIDATE%'")
	require.NoError(t, err)
	cols, err := rows.Columns()
	require.NoError(t, err)
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		row := make(map[string]any, len(cols))
		for i, c := range cols {
			row[strings.ToLower(c)] = vals[i]
		}
		t.Logf("SHOW PARAMETERS: key=%v value=%v default=%v level=%v",
			row["key"], row["value"], row["default"], row["level"])
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	// A warehouse that does not exist trips the same login-time validation as an
	// unauthorized one, without needing grants or billable resources.
	const missingWarehouse = "ADBC_VALIDATE_DEFAULT_PARAMETERS_NO_SUCH_WH"

	connect := func(t *testing.T, extra map[string]string) error {
		opts := map[string]string{
			adbc.OptionKeyURI:      uri,
			driver.OptionWarehouse: missingWarehouse,
		}
		maps.Copy(opts, extra)
		adbcDB, err := driver.NewDriver(memory.DefaultAllocator).NewDatabaseWithContext(ctx, opts)
		require.NoError(t, err)
		defer testutil.CheckedCloseWithContext(t, adbcDB, ctx)

		cnxn, err := adbcDB.Open(ctx)
		if err != nil {
			return err
		}
		return cnxn.Close(ctx)
	}

	t.Run("enabled by default rejects the login", func(t *testing.T) {
		err := connect(t, nil)
		require.Error(t, err)
		t.Logf("login error with validation enabled: %v", err)
	})

	t.Run("disabled allows the login", func(t *testing.T) {
		require.NoError(t, connect(t, map[string]string{
			driver.OptionValidateDefaultParameters: adbc.OptionValueDisabled,
		}))
	})

	// An unauthorized role is rejected at authentication regardless of this
	// option, so the option must not be advertised as affecting roles.
	t.Run("does not affect role validation", func(t *testing.T) {
		withRole := func(extra map[string]string) error {
			opts := map[string]string{
				adbc.OptionKeyURI: uri,
				driver.OptionRole: "ADBC_VALIDATE_DEFAULT_PARAMETERS_NO_SUCH_ROLE",
			}
			maps.Copy(opts, extra)
			adbcDB, err := driver.NewDriver(memory.DefaultAllocator).NewDatabaseWithContext(ctx, opts)
			require.NoError(t, err)
			defer testutil.CheckedCloseWithContext(t, adbcDB, ctx)
			cnxn, err := adbcDB.Open(ctx)
			if err != nil {
				return err
			}
			return cnxn.Close(ctx)
		}

		require.Error(t, withRole(nil))
		require.Error(t, withRole(map[string]string{
			driver.OptionValidateDefaultParameters: adbc.OptionValueDisabled,
		}))
	})
}

func (suite *SnowflakeTests) TestGetObjectsWithNilCatalog() {
	// this test demonstrates calling GetObjects with the catalog depth and a nil catalog
	rdr, err := suite.cnxn.GetObjects(suite.ctx, adbc.ObjectDepthCatalogs, nil, nil, nil, nil, nil)
	suite.NoError(err)
	// test suite validates memory allocator so we need to make sure we call
	// release on the result reader
	rdr.Release()
}

func TestJSONUnmarshal(t *testing.T) {
	jsonData := `{
  "catalog_db_schemas": [
    {
      "db_schema_name": "PUBLIC",
      "db_schema_tables": [
        {
          "table_columns": [
            {
              "column_name": "PRODUCT_ID",
              "ordinal_position": 1,
              "xdbc_char_octet_length": 16777216,
              "xdbc_column_size": 16777216,
              "xdbc_is_nullable": "NO",
              "xdbc_nullable": 0,
              "xdbc_type_name": "TEXT"
            },
            {
              "column_name": "PRODUCT_NAME",
              "ordinal_position": 2,
              "xdbc_char_octet_length": 16777216,
              "xdbc_column_size": 16777216,
              "xdbc_is_nullable": "YES",
              "xdbc_nullable": 1,
              "xdbc_type_name": "TEXT"
            },
            {
              "column_name": "ORDER_ID",
              "ordinal_position": 3,
              "xdbc_char_octet_length": 16777216,
              "xdbc_column_size": 16777216,
              "xdbc_is_nullable": "YES",
              "xdbc_nullable": 1,
              "xdbc_type_name": "TEXT"
            }
          ],
          "table_constraints": [
            {
              "constraint_column_names": [
                "PRODUCT_ID"
              ],
              "constraint_column_usage": [],
              "constraint_name": "SYS_CONSTRAINT_386a9022-ad6e-47ed-94b6-f48501938f5f",
              "constraint_type": "PRIMARY KEY"
            },
            {
              "constraint_column_names": [
                "ORDER_ID"
              ],
              "constraint_column_usage": [
                {
                  "fk_catalog": "DEMODB",
                  "fk_column_name": "ORDER_ID",
                  "fk_db_schema": "PUBLIC",
                  "fk_table": "ORDERS2"
                }
              ],
              "constraint_name": "SYS_CONSTRAINT_cfb3b763-4a97-4c0b-8356-a493c03b7e66",
              "constraint_type": "FOREIGN KEY"
            }
          ],
          "table_name": "PRODUCT2",
          "table_type": "BASE TABLE"
        }
      ]
    }
  ],
  "catalog_name": "DEMODB"
}`

	var getObjectsCatalog driverbase.GetObjectsInfo
	require.NoError(t, json.Unmarshal([]byte(jsonData), &getObjectsCatalog))

	for _, sch := range getObjectsCatalog.CatalogDbSchemas {
		for _, tab := range sch.DbSchemaTables {
			for _, con := range tab.TableConstraints {
				assert.NotEmpty(t, con.ConstraintColumnNames)
			}
		}
	}
}

func (suite *SnowflakeTests) TestQueryTag() {
	u, err := uuid.NewV7()
	suite.Require().NoError(err)
	tag := u.String()
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionStatementQueryTag, tag))

	getSetStmt, ok := suite.stmt.(adbc.GetSetOptionsWithContext)
	suite.Require().True(ok)
	val, err := getSetStmt.GetOption(suite.ctx, driver.OptionStatementQueryTag)
	suite.Require().NoError(err)
	suite.Require().Equal(tag, val)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 1"))
	rdr, n, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(1, n)
	suite.True(rdr.Next())
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())

	// Unset tag
	suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionStatementQueryTag, ""))

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, fmt.Sprintf(`
SELECT query_text
FROM table(information_schema.query_history())
WHERE query_tag = '%s'
ORDER BY start_time;
`, tag)))
	rdr, n, err = suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.EqualValues(1, n)
	suite.True(rdr.Next())
	result := rdr.RecordBatch()
	suite.Require().Equal("SELECT 1", result.Column(0).(*array.String).Value(0))
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *SnowflakeTests) TestGetObjectsVector() {
	suite.Require().NoError(suite.Quirks.DropTable(suite.cnxn, "MYVECTORTABLE"))
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `CREATE OR REPLACE TABLE myvectortable (
		a VECTOR(float, 3), b VECTOR(float, 3))`))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `INSERT INTO myvectortable
		SELECT [1.1,2.2,3]::VECTOR(FLOAT,3), [1,1,1]::VECTOR(FLOAT,3)`))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	tableName := "MYVECTORTABLE"
	rdr, err := suite.cnxn.GetObjects(suite.ctx, adbc.ObjectDepthColumns, nil, nil, &tableName, nil, nil)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Require().True(rdr.Next())
	rec := rdr.RecordBatch()

	for i := 0; int64(i) < rec.NumRows(); i++ {
		// list<db_schema_schema>
		dbSchemasList := rec.Column(1).(*array.List)
		// db_schema_schema (struct)
		dbSchemas := dbSchemasList.ListValues().(*array.Struct)
		// list<table_schema>
		dbSchemaTablesList := dbSchemas.Field(1).(*array.List)
		// table_schema (struct)
		dbSchemaTables := dbSchemaTablesList.ListValues().(*array.Struct)
		// list<column_schema>
		tableColumnsList := dbSchemaTables.Field(2).(*array.List)
		// column_schema (struct)
		tableColumns := tableColumnsList.ListValues().(*array.Struct)

		start, end := dbSchemasList.ValueOffsets(i)
		for j := start; j < end; j++ {
			schemaName := dbSchemas.Field(0).(*array.String).Value(int(j))
			if !strings.EqualFold(schemaName, suite.Quirks.DBSchema()) {
				continue
			}
			tblStart, tblEnd := dbSchemaTablesList.ValueOffsets(int(j))
			for k := tblStart; k < tblEnd; k++ {
				tblName := dbSchemaTables.Field(0).(*array.String).Value(int(k))
				if !strings.EqualFold(tblName, tableName) {
					continue
				}

				colStart, colEnd := tableColumnsList.ValueOffsets(int(k))
				suite.EqualValues(2, colEnd-colStart)

				for l := colStart; l < colEnd; l++ {
					colName := tableColumns.Field(0).(*array.String).Value(int(l))
					ordinalPos := tableColumns.Field(1).(*array.Int32).Value(int(l))
					typeName := tableColumns.Field(4).(*array.String).Value(int(l))
					switch ordinalPos {
					case 1:
						suite.Equal("A", colName)
					case 2:
						suite.Equal("B", colName)
					}

					suite.Equal("VECTOR", typeName)
					suite.Equal(int16(16), array.ValueAsAny(tableColumns.Field(3), int(l)))
					suite.Equal(int32(3), array.ValueAsAny(tableColumns.Field(5), int(l)))
					suite.Equal(int16(50), array.ValueAsAny(tableColumns.Field(10), int(l)))
				}
			}
		}
	}
}

func (suite *SnowflakeTests) TestCallStoredProcedureStreamRetry() {
	// Test calling a stored procedure that returns a result set via JSON chunks,
	// exercising both the stream-retry and non-retry batch reading paths.
	// JSON-formatted chunks are detected automatically via the gosnowflake
	// QueryResultFormatProvider interface.

	// Create a temporary stored procedure that generates enough rows to produce
	// multiple downloadable JSON chunks.
	createProc := fmt.Sprintf(`
		CREATE OR REPLACE PROCEDURE %s.%s.test_json_batches_proc()
		RETURNS TABLE(id INT, val STRING)
		LANGUAGE SQL
		AS
		$$
		DECLARE
			res RESULTSET;
		BEGIN
			res := (SELECT SEQ4() AS id, RANDSTR(100, RANDOM()) AS val FROM TABLE(GENERATOR(ROWCOUNT => 10000)));
			RETURN TABLE(res);
		END;
		$$`, suite.Quirks.catalogName, suite.Quirks.schemaName)

	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, createProc))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	callSQL := fmt.Sprintf("CALL %s.%s.test_json_batches_proc()", suite.Quirks.catalogName, suite.Quirks.schemaName)

	for _, enabled := range []string{adbc.OptionValueEnabled, adbc.OptionValueDisabled} {
		suite.Run("stream_retry_"+enabled, func() {
			suite.Require().NoError(suite.stmt.SetOption(suite.ctx, driver.OptionStreamRetryEnabled, enabled))
			suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, callSQL))

			rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
			suite.Require().NoError(err, "ExecuteQuery failed with stream_retry=%s", enabled)
			defer rdr.Release()

			schema := rdr.Schema()
			suite.T().Logf("stream_retry=%s  schema: %s", enabled, schema)

			totalRows := int64(0)
			batchCount := 0
			for rdr.Next() {
				rec := rdr.RecordBatch()
				totalRows += rec.NumRows()
				batchCount++
			}
			suite.Require().NoError(rdr.Err(), "reader error with stream_retry=%s", enabled)

			suite.T().Logf("stream_retry=%s  batches=%d  totalRows=%d", enabled, batchCount, totalRows)
			suite.Greater(totalRows, int64(0), "expected rows from stored procedure")
		})
	}
}

func TestSnowflakeURIScheme(t *testing.T) {
	testCases := []struct {
		name                  string
		snowflakeURI          string
		expectError           bool
		expectedErrCode       int
		expectedUser          string
		expectedPassword      string
		expectedDatabase      string
		expectedAccount       string
		expectedAccountPrefix string
	}{
		{
			name:                  "Standard URI with account identifier and full path",
			snowflakeURI:          "snowflake://testuser:testpass@myorg-account1/testdb/testschema?warehouse=testwh",
			expectError:           false,
			expectedUser:          "testuser",
			expectedPassword:      "testpass",
			expectedDatabase:      "testdb",
			expectedAccountPrefix: "myorg-account1",
		},
		{
			name:                  "Standard URI with account identifier (no schema)",
			snowflakeURI:          "snowflake://testuser:testpass@myorg-account1/testdb?warehouse=testwh",
			expectError:           false,
			expectedUser:          "testuser",
			expectedPassword:      "testpass",
			expectedDatabase:      "testdb",
			expectedAccountPrefix: "myorg-account1",
		},
		{
			name:             "Full hostname with required account parameter",
			snowflakeURI:     "snowflake://testuser:testpass@private.network.com:443/testdb?account=myaccount&warehouse=testwh",
			expectError:      false,
			expectedUser:     "testuser",
			expectedPassword: "testpass",
			expectedDatabase: "testdb",
			expectedAccount:  "myaccount",
		},
		{
			name:            "Full hostname without required account parameter (Expected 260000 Failure)",
			snowflakeURI:    "snowflake://testuser:testpass@private.network.com:443/testdb?warehouse=testwh",
			expectError:     true,
			expectedErrCode: gosnowflake.ErrCodeEmptyAccountCode,
		},
		{
			name:         "Empty DSN after scheme (Expected Failure)",
			snowflakeURI: "snowflake://",
			expectError:  true,
		},
		{
			name:             "Full hostname/port/path with explicit account parameter",
			snowflakeURI:     "snowflake://testuser:testpass@hostname.example.com:443/testdb/testschema?account=user_account&warehouse=testwh",
			expectError:      false,
			expectedUser:     "testuser",
			expectedPassword: "testpass",
			expectedDatabase: "testdb",
			expectedAccount:  "user_account",
		},
		{
			name:             "Hostname only, valid with External Browser Authenticator (Expected Success)",
			snowflakeURI:     "snowflake://private.network.com:443/testdb?account=myaccount&authenticator=externalbrowser",
			expectError:      false,
			expectedUser:     "",
			expectedPassword: "",
			expectedDatabase: "testdb",
			expectedAccount:  "myaccount",
		},
		{
			name:            "Missing user credentials with full path with default authentication (Expected 260001 Failure)",
			snowflakeURI:    "snowflake://hostname.example.com:443/testdb/testschema?account=user_account&warehouse=testwh",
			expectError:     true,
			expectedErrCode: gosnowflake.ErrCodeEmptyUsernameCode,
		},
		{
			name:            "Missing Password (user:@host) (Expected 260002 Failure)",
			snowflakeURI:    "snowflake://testuser:@host.com/db?account=testaccount",
			expectError:     true,
			expectedErrCode: gosnowflake.ErrCodeEmptyPasswordCode,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := driver.ParseSnowflakeURI(tc.snowflakeURI)

			if tc.expectError {
				require.Error(t, err, "Expected ParseSnowflakeURI to fail for URI %q", tc.snowflakeURI)

				if tc.expectedErrCode != 0 {
					var sfError *gosnowflake.SnowflakeError
					require.ErrorAs(t, err, &sfError, "Expected a SnowflakeError type for code %d", tc.expectedErrCode)
					assert.Equal(t, tc.expectedErrCode, sfError.Number, "Expected specific error code")
				}
			} else {
				assert.NoError(t, err, "ParseSnowflakeURI should succeed for URI: %q", tc.snowflakeURI)
				require.NotNil(t, cfg, "Config should not be nil")

				if tc.expectedUser != "" {
					assert.Equal(t, tc.expectedUser, cfg.User, "User should be parsed correctly")
					assert.Equal(t, tc.expectedPassword, cfg.Password, "Password should be parsed correctly")
				}
				if tc.expectedDatabase != "" {
					assert.Equal(t, tc.expectedDatabase, cfg.Database, "Database should be parsed correctly")
				}

				if tc.expectedAccount != "" {
					assert.Equal(t, tc.expectedAccount, cfg.Account, "Explicit account from query param should be parsed correctly")
				} else if tc.expectedAccountPrefix != "" {
					assert.True(t, strings.HasPrefix(cfg.Account, tc.expectedAccountPrefix), "Account identifier should be parsed from host segment")
				}
			}
		})
	}
}

func TestInvalidSnowflakeAuthentication(t *testing.T) {
	uri := getSnowflakeURI(t)

	cfg, err := gosnowflake.ParseDSN(uri)
	assert.NoError(t, err)
	opts := map[string]string{
		driver.OptionAccount:   cfg.Account,
		adbc.OptionKeyUsername: cfg.User,
		adbc.OptionKeyPassword: "invalid_password",
		driver.OptionDatabase:  cfg.Database,
		driver.OptionSchema:    cfg.Schema,
		driver.OptionAuthType:  driver.OptionValueAuthSnowflake,
	}

	if cfg.Warehouse != "" {
		opts[driver.OptionWarehouse] = cfg.Warehouse
	}

	if cfg.Host != "" {
		opts[driver.OptionHost] = cfg.Host
	}

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	adbcDriver := driver.NewDriver(mem)
	db, err := adbcDriver.NewDatabaseWithContext(context.Background(), opts)
	assert.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, db, context.Background())

	cnxn, err := db.Open(context.Background())
	assert.Error(t, err)
	assert.Nil(t, cnxn)
	adbcErr, ok := err.(adbc.Error)
	assert.True(t, ok)
	assert.Equal(t, adbc.StatusUnauthorized, adbcErr.Code)
}

func TestJwtAuthenticationUnencryptedValueUnauthorized(t *testing.T) {
	// test doesn't participate in SnowflakeTests because
	// JWT auth has a different behavior
	uri := getSnowflakeURI(t)

	keyValue, ok := os.LookupEnv("SNOWFLAKE_TEST_PKCS8_VALUE")
	if !ok {
		t.Skip("Cannot find the `SNOWFLAKE_TEST_PKCS8_VALUE` value")
	}

	cfg, err := gosnowflake.ParseDSN(uri)
	assert.NoError(t, err)
	cfg.User = "non_existent_user"

	ConnectWithJwt(t, cfg, keyValue, "", false)
}

// TestOAuthAuthorizationCodeLive logs in against a real Snowflake account with
// the browser-based OAuth authorization code flow, using Snowflake's built-in
// "OAuth for local applications" client.
//
// gosnowflake validates that the client id and secret are non-empty for this
// flow (error 260017) even though it falls back to LOCAL_APPLICATION internally
// later on, so they are passed explicitly here. Drop them once gosnowflake
// accepts empty values.
// https://github.com/snowflakedb/gosnowflake/issues/1867
//
// It is interactive (it opens a browser and waits for you to log in), so it is
// never run in CI (CI env variable is set by GitHub actions):
//
//	SNOWFLAKE_TEST_OAUTH_AUTH_CODE_ACCOUNT=ORG-ACCOUNT \
//	SNOWFLAKE_TEST_OAUTH_AUTH_CODE_USER=you@example.com \
//	SNOWFLAKE_TEST_OAUTH_AUTH_CODE_ROLE=YOUR_ROLE \
//	go test -tags assert -run TestOAuthAuthorizationCodeLive -v .
//
// Optional: SNOWFLAKE_TEST_OAUTH_AUTH_CODE_WAREHOUSE and _HOST.
func TestOAuthAuthorizationCodeLive(t *testing.T) {
	if os.Getenv("CI") == "true" {
		t.Skip("interactive OAuth authorization code test needs a browser, skip in CI")
	}
	account := os.Getenv("SNOWFLAKE_TEST_OAUTH_AUTH_CODE_ACCOUNT")
	if account == "" {
		t.Skip("no SNOWFLAKE_TEST_OAUTH_AUTH_CODE_ACCOUNT defined, skip interactive OAuth authorization code test")
	}
	user := os.Getenv("SNOWFLAKE_TEST_OAUTH_AUTH_CODE_USER")
	if user == "" {
		t.Skip("no SNOWFLAKE_TEST_OAUTH_AUTH_CODE_USER defined, skip interactive OAuth authorization code test")
	}

	// gosnowflake requests the scope "session:role:<role>"; with an empty role
	// Snowflake rejects the authorization request ("The requested scope is invalid").
	role := os.Getenv("SNOWFLAKE_TEST_OAUTH_AUTH_CODE_ROLE")
	if role == "" {
		t.Skip("no SNOWFLAKE_TEST_OAUTH_AUTH_CODE_ROLE defined, skip interactive OAuth authorization code test")
	}

	opts := map[string]string{
		driver.OptionAccount:   account,
		adbc.OptionKeyUsername: user,
		driver.OptionRole:      role,
		driver.OptionAuthType:  driver.OptionValueAuthOAuthAuthorizationCode,
		// see the comment above: required by gosnowflake's config validation
		driver.OptionOAuthClientID:     "LOCAL_APPLICATION",
		driver.OptionOAuthClientSecret: "LOCAL_APPLICATION",
	}
	if wh := os.Getenv("SNOWFLAKE_TEST_OAUTH_AUTH_CODE_WAREHOUSE"); wh != "" {
		opts[driver.OptionWarehouse] = wh
	}
	if host := os.Getenv("SNOWFLAKE_TEST_OAUTH_AUTH_CODE_HOST"); host != "" {
		opts[driver.OptionHost] = host
	}

	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	db, err := driver.NewDriver(mem).NewDatabaseWithContext(ctx, opts)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, db, ctx)

	cnxn, err := db.Open(ctx)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, cnxn, ctx)

	stmt, err := cnxn.NewStatement(ctx)
	require.NoError(t, err)
	defer testutil.CheckedCloseWithContext(t, stmt, ctx)

	require.NoError(t, stmt.SetSqlQuery(ctx, "SELECT CURRENT_USER()"))
	rdr, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	defer rdr.Release()

	require.True(t, rdr.Next())
	got := rdr.RecordBatch().Column(0).(*array.String).Value(0)
	require.True(t, strings.EqualFold(user, got), "logged in as %q, expected %q", got, user)
}

func (suite *SnowflakeTests) TestGetStatisticNames() {
	statsCnxn, ok := suite.cnxn.(adbc.ConnectionGetStatistics)
	suite.Require().True(ok, "Snowflake must implement ConnectionGetStatistics")

	rdr, err := statsCnxn.GetStatisticNames(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	// Verify schema matches ADBC spec
	suite.True(adbc.GetStatisticNamesSchema.Equal(rdr.Schema()),
		"expected: %s\ngot: %s", adbc.GetStatisticNamesSchema, rdr.Schema())

	// Verify exactly 6 Snowflake-specific rows
	suite.True(rdr.Next())
	rec := rdr.RecordBatch()
	suite.Equal(int64(6), rec.NumRows())
}

func (suite *SnowflakeTests) TestGetStatisticsBasic() {
	// Create a persistent test table (if not exists) to ensure consistent results
	// across test runs despite INFORMATION_SCHEMA caching
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `
		CREATE TABLE IF NOT EXISTS statistics_test (
			id INTEGER,
			category VARCHAR(50),
			name VARCHAR(100),
			value FLOAT
		) CLUSTER BY (category)
	`))
	_, err := suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	// Check if table is empty, if so populate it with 400 rows
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `SELECT COUNT(*) FROM statistics_test`))
	countRdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	suite.Require().True(countRdr.Next())
	count := countRdr.RecordBatch().Column(0).(*array.Int64).Value(0)
	countRdr.Release()

	if count == 0 {
		suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, `
			INSERT INTO statistics_test
			SELECT
				seq4() as id,
				CASE MOD(seq4(), 3) WHEN 0 THEN 'A' WHEN 1 THEN 'B' ELSE 'C' END as category,
				'test_' || seq4() as name,
				UNIFORM(1, 400, RANDOM()) as value
			FROM TABLE(GENERATOR(ROWCOUNT => 400))
		`))
		_, err = suite.stmt.ExecuteUpdate(suite.ctx)
		suite.Require().NoError(err)
	}

	// Get the current database and schema
	var currentDb, currentSchema string
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()"))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Require().True(rdr.Next())
	rec := rdr.RecordBatch()
	currentDb = rec.Column(0).(*array.String).Value(0)
	currentSchema = rec.Column(1).(*array.String).Value(0)

	gs, ok := suite.cnxn.(adbc.ConnectionGetStatistics)
	if !ok {
		suite.T().Skip("GetStatistics not supported")
	}

	// Test Get statistics with specific table filter
	tableName := "STATISTICS_TEST"
	statsRdr, err := gs.GetStatistics(suite.ctx, &currentDb, &currentSchema, &tableName, false)
	suite.Require().NoError(err)
	defer statsRdr.Release()

	// Verify schema matches ADBC spec
	suite.True(adbc.GetStatisticsSchema.Equal(statsRdr.Schema()),
		"Schema should match ADBC spec\nexpected: %s\ngot: %s",
		adbc.GetStatisticsSchema, statsRdr.Schema())

	// Read and extract statistics for our table
	var allStats []testutil.Statistic
	for statsRdr.Next() {
		rec := statsRdr.RecordBatch()
		suite.Greater(rec.NumRows(), int64(0), "Should have at least one catalog")
		stats := testutil.ExtractStatisticsForTable(rec, currentDb, currentSchema, tableName)
		allStats = append(allStats, stats...)
	}
	suite.NoError(statsRdr.Err())

	suite.Greater(len(allStats), 0, "Should find statistics for STATISTICS_TEST table")

	// Convert to lookup map for easier assertions
	statsMap := testutil.StatisticsToLookupMap(allStats)

	// Row count: We inserted 400 rows (4 batches × 100)
	rowCount, ok := statsMap[int16(6)].StatisticValue.(float64)
	suite.True(ok, "row_count statistic should be present as float64")
	suite.GreaterOrEqual(rowCount, float64(400), "Row count should be non-negative")
	suite.True(statsMap[int16(6)].IsApproximate, "row_count should be approximate (cached)")
	suite.T().Logf("Row count: %.0f (note: may be stale due to INFORMATION_SCHEMA caching)", rowCount)

	// Bytes: Should be > 0, reasonable size for 400 rows with data
	bytes, ok := statsMap[int16(1024)].StatisticValue.(int64)
	suite.True(ok, "bytes statistic should be present")
	suite.Greater(bytes, int64(1000), "Bytes should be > 1000 for 400 rows with data")
	suite.True(statsMap[int16(1024)].IsApproximate, "bytes should be approximate (cached)")
	suite.T().Logf("Bytes: %d", bytes)

	// Retention time: Default is usually 1 day for new tables
	retentionTime, ok := statsMap[int16(1025)].StatisticValue.(int64)
	suite.True(ok, "retention_time statistic should be present")
	suite.GreaterOrEqual(retentionTime, int64(1), "Retention time should be at least 1 day")
	suite.True(statsMap[int16(1025)].IsApproximate, "retention_time should be approximate (cached)")
	suite.T().Logf("Retention time: %d days", retentionTime)

	// Check if clustering depth is present
	if clusteringDepth, ok := statsMap[int16(1029)].StatisticValue.(float64); ok {
		suite.T().Logf("Clustering depth found: %.2f", clusteringDepth)
		// In exact mode, clustering depth should NOT be approximate
		suite.False(statsMap[int16(1029)].IsApproximate, "clustering_depth should be exact (not approximate) in exact mode")
		suite.GreaterOrEqual(clusteringDepth, 0.0, "Clustering depth should be non-negative")
	} else {
		suite.T().Log("Clustering depth not returned (may require table to be physically clustered)")
	}

	// Check for storage breakdown statistics (may not be present without ACCOUNTADMIN)
	hasStorageMetrics := false
	if activeBytes, ok := statsMap[int16(1026)].StatisticValue.(int64); ok {
		suite.T().Logf("Active bytes found: %d", activeBytes)
		suite.GreaterOrEqual(activeBytes, int64(0), "Active bytes should be non-negative")
		// In exact mode, storage metrics should NOT be approximate
		suite.False(statsMap[int16(1026)].IsApproximate, "active_bytes should be exact (not approximate) in exact mode")
		hasStorageMetrics = true
	}
	if timeTravelBytes, ok := statsMap[int16(1027)].StatisticValue.(int64); ok {
		suite.T().Logf("Time Travel bytes found: %d", timeTravelBytes)
		suite.GreaterOrEqual(timeTravelBytes, int64(0), "Time Travel bytes should be non-negative")
		suite.False(statsMap[int16(1027)].IsApproximate, "time_travel_bytes should be exact (not approximate) in exact mode")
	}
	if failsafeBytes, ok := statsMap[int16(1028)].StatisticValue.(int64); ok {
		suite.T().Logf("Failsafe bytes found: %d", failsafeBytes)
		suite.GreaterOrEqual(failsafeBytes, int64(0), "Failsafe bytes should be non-negative")
		suite.False(statsMap[int16(1028)].IsApproximate, "failsafe_bytes should be exact (not approximate) in exact mode")
	}

	if !hasStorageMetrics {
		suite.T().Log("Storage breakdown statistics not returned (requires ACCOUNTADMIN privileges)")
	}

	// Note: We intentionally don't drop the table to keep it for subsequent test runs,
	// ensuring consistent results despite INFORMATION_SCHEMA caching
}

func (suite *SnowflakeTests) TestQueryID() {
	opts := suite.stmt.(adbc.GetSetOptionsWithContext)
	getID := func() string {
		id, err := opts.GetOption(suite.ctx, driver.OptionLastQueryID)
		suite.Require().NoError(err)
		return id
	}
	suite.Empty(getID())
	var previous string
	for _, query := range []string{"SELECT 1", "SELECT 1 WHERE FALSE", "SHOW PARAMETERS LIKE 'TIMEZONE' IN SESSION"} {
		suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, query))
		rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
		suite.Require().NoError(err)
		id := getID()
		suite.NotEmpty(id)
		suite.NotEqual(previous, id)
		actual, ok := rdr.Schema().Metadata().GetValue(driver.MetadataKeyQueryID)
		suite.True(ok)
		suite.Equal(id, actual)
		for rdr.Next() {
			suite.Equal(rdr.Schema().Metadata(), rdr.RecordBatch().Schema().Metadata())
		}
		suite.NoError(rdr.Err())
		rdr.Release()
		previous = id
	}
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT 1"))
	schema, err := suite.stmt.(adbc.StatementExecuteSchemaWithContext).ExecuteSchema(suite.ctx)
	suite.Require().NoError(err)
	_, present := schema.Metadata().GetValue(driver.MetadataKeyQueryID)
	suite.False(present)
	suite.Equal(previous, getID())
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "CREATE TEMPORARY TABLE query_id_test (v INTEGER)"))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.NotEmpty(getID())
	suite.NotEqual(previous, getID())
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "INSERT INTO query_id_test VALUES (1)"))
	_, err = suite.stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.NotEmpty(getID())
}

func (suite *SnowflakeTests) TestQueryIDBound() {
	opts := suite.stmt.(adbc.GetSetOptionsWithContext)
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), schema)
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	rec := bldr.NewRecordBatch()
	bldr.Release()
	defer rec.Release()
	suite.Require().NoError(suite.stmt.SetSqlQuery(suite.ctx, "SELECT ?"))
	suite.Require().NoError(suite.stmt.Bind(suite.ctx, rec))
	rdr, _, err := suite.stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()
	first, err := opts.GetOption(suite.ctx, driver.OptionLastQueryID)
	suite.Require().NoError(err)
	suite.NotEmpty(first)
	frozen := rdr.Schema()
	count := 0
	for rdr.Next() {
		count++
		id, ok := rdr.RecordBatch().Schema().Metadata().GetValue(driver.MetadataKeyQueryID)
		suite.True(ok)
		suite.Equal(first, id)
	}
	suite.NoError(rdr.Err())
	suite.Equal(2, count)
	last, err := opts.GetOption(suite.ctx, driver.OptionLastQueryID)
	suite.Require().NoError(err)
	suite.NotEmpty(last)
	suite.NotEqual(first, last)
	id, ok := frozen.Metadata().GetValue(driver.MetadataKeyQueryID)
	suite.True(ok)
	suite.Equal(first, id)
}
