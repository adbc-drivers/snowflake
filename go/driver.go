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
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/snowflakedb/gosnowflake/v2"
)

const (
	OptionDatabase  = "adbc.snowflake.sql.db"
	OptionSchema    = "adbc.snowflake.sql.schema"
	OptionWarehouse = "adbc.snowflake.sql.warehouse"
	OptionRole      = "adbc.snowflake.sql.role"
	OptionRegion    = "adbc.snowflake.sql.region"
	OptionAccount   = "adbc.snowflake.sql.account"
	OptionProtocol  = "adbc.snowflake.sql.uri.protocol"
	OptionPort      = "adbc.snowflake.sql.uri.port"
	OptionHost      = "adbc.snowflake.sql.uri.host"
	// Specify auth type to use for snowflake connection based on
	// what is supported by the snowflake driver. Default is
	// "auth_snowflake" (use OptionValueAuth* consts to specify desired
	// authentication type).
	OptionAuthType = "adbc.snowflake.sql.auth_type"
	// Login retry timeout EXCLUDING network roundtrip and reading http response
	// use format like http://pkg.go.dev/time#ParseDuration such as
	// "300ms", "1.5s" or "1m30s". ParseDuration accepts negative values
	// but the absolute value will be used.
	OptionLoginTimeout = "adbc.snowflake.sql.client_option.login_timeout"
	// request retry timeout EXCLUDING network roundtrip and reading http response
	// use format like http://pkg.go.dev/time#ParseDuration such as
	// "300ms", "1.5s" or "1m30s". ParseDuration accepts negative values
	// but the absolute value will be used.
	OptionRequestTimeout = "adbc.snowflake.sql.client_option.request_timeout"
	// Maximum number of times a single HTTP request is retried (for example
	// after an HTTP 503) before giving up. The count applies to each request
	// separately and is not shared across a session. Must be a non-negative
	// integer; 0 (or unset) keeps the gosnowflake default of 7.
	//
	// Retrying also stops once OptionRequestTimeout (or OptionLoginTimeout for
	// login requests) expires, whichever limit is reached first. To keep
	// retrying for a time budget instead of a fixed count, set a high value
	// here together with OptionRequestTimeout.
	OptionMaxRetryCount = "adbc.snowflake.sql.client_option.max_retry_count"
	// JWT expiration after timeout
	// use format like http://pkg.go.dev/time#ParseDuration such as
	// "300ms", "1.5s" or "1m30s". ParseDuration accepts negative values
	// but the absolute value will be used.
	OptionJwtExpireTimeout = "adbc.snowflake.sql.client_option.jwt_expire_timeout"
	// Timeout for network round trip + reading http response
	// use format like http://pkg.go.dev/time#ParseDuration such as
	// "300ms", "1.5s" or "1m30s". ParseDuration accepts negative values
	// but the absolute value will be used.
	OptionClientTimeout = "adbc.snowflake.sql.client_option.client_timeout"
	// Match GetObjects filters literally and case-sensitively.
	OptionMatchExactly = "adbc.connection.get_objects.match_exactly"
	// OptionUseHighPrecision controls the data type used for NUMBER columns
	// using a FIXED size data type. By default, this is enabled and NUMBER
	// columns will be returned as Decimal128 types using the indicated
	// precision and scale of the type. If disabled, then fixed-point data
	// with a scale of 0 will be returned as Int64 columns, and a non-zero
	// scale will return a Float64 column.
	OptionUseHighPrecision = "adbc.snowflake.sql.client_option.use_high_precision"
	// OptionMaxTimestampPrecision controls the behavior of Timestamp values with
	// Nanosecond precision. Native Go behavior is these values will overflow to an
	// unpredictable value when the year is before year 1677 or after 2262. This option
	// can control the behavior of the `timestamp_ltz`, `timestamp_ntz`, and `timestamp_tz` types.
	//
	// Valid values are
	// `nanoseconds`: Use default behavior for nanoseconds.
	// `nanoseconds_error_on_overflow`: Throws an error when the value will overflow to enforce integrity of the data.
	// `microseconds`: Limits the max Timestamp precision to microseconds, which is safe for all values.
	OptionMaxTimestampPrecision = "adbc.snowflake.sql.client_option.max_timestamp_precision"

	// OptionStreamRetryEnabled controls whether batch reads from Snowflake
	// use a retry-based approach that buffers entire batches and retries on
	// failure, or the original streaming approach that reads directly from
	// the network. When enabled, transient network errors during reads of
	// batches[1:] will be retried up to a fixed number of attempts; batch[0]
	// is always read via the original streaming path because its IPC reader
	// is shared to discover the schema. When disabled, all batches use the
	// original inline streaming path. Default is disabled.
	OptionStreamRetryEnabled = "adbc.snowflake.sql.client_option.stream_retry_enabled"

	// OptionGeographyOutputFormat controls the output format for GEOGRAPHY
	// columns. Valid values are "EWKB" and "GeoJSON" (default, case-insensitive).
	// When set to EWKB, GEOGRAPHY columns are returned as geoarrow.wkb binary
	// with CRS metadata. When set to GeoJSON, they are returned as UTF-8 text.
	OptionGeographyOutputFormat = "adbc.snowflake.sql.client_option.geography_output_format"

	// OptionGeometryOutputFormat controls the output format for GEOMETRY
	// columns. Valid values are "EWKB" and "GeoJSON" (default, case-insensitive).
	// When set to EWKB, GEOMETRY columns are returned as geoarrow.wkb binary
	// with CRS metadata. When set to GeoJSON, they are returned as UTF-8 text.
	OptionGeometryOutputFormat = "adbc.snowflake.sql.client_option.geometry_output_format"

	OptionApplicationName  = "adbc.snowflake.sql.client_option.app_name"
	OptionSSLSkipVerify    = "adbc.snowflake.sql.client_option.tls_skip_verify"
	OptionOCSPFailOpenMode = "adbc.snowflake.sql.client_option.ocsp_fail_open_mode"
	// specify the token to use for OAuth or other forms of authentication
	OptionAuthToken = "adbc.snowflake.sql.client_option.auth_token"
	// specify the OAuth client id and secret, used by
	// OptionValueAuthOAuthAuthorizationCode.
	//
	// NOTE: gosnowflake rejects an empty client id or secret for the
	// authorization code flow when validating the config (error 260017), even
	// though it has a built-in fallback to Snowflake's LOCAL_APPLICATION client
	// that is only applied later, when the flow runs. To use Snowflake's
	// built-in "OAuth for local applications" client, callers must therefore
	// set both options to "LOCAL_APPLICATION" themselves. This can be dropped
	// once gosnowflake allows the empty values.
	// https://github.com/snowflakedb/gosnowflake/issues/1867
	OptionOAuthClientID     = "adbc.snowflake.sql.client_option.oauth_client_id"
	OptionOAuthClientSecret = "adbc.snowflake.sql.client_option.oauth_client_secret"
	// specify the OKTAUrl to use for OKTA Authentication
	OptionAuthOktaUrl = "adbc.snowflake.sql.client_option.okta_url"
	// enable the session to persist even after the connection is closed
	OptionKeepSessionAlive = "adbc.snowflake.sql.client_option.keep_session_alive"
	// specify the RSA private key to use to sign the JWT
	// this should point to a file containing a PKCS1 private key to be
	// loaded. Commonly encoded in PEM blocks of type "RSA PRIVATE KEY"
	OptionJwtPrivateKey = "adbc.snowflake.sql.client_option.jwt_private_key"
	// parses a private key in PKCS #8, ASN.1 DER form. Specify the private key
	// value without having to load it from the file system.
	OptionJwtPrivateKeyPkcs8Value = "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value"
	// a passcode to use with encrypted private keys for JWT authentication
	OptionJwtPrivateKeyPkcs8Password = "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_password"
	OptionDisableTelemetry           = "adbc.snowflake.sql.client_option.disable_telemetry"
	// snowflake driver logging level
	OptionLogTracing = "adbc.snowflake.sql.client_option.tracing"
	// snowflake driver client logging config file
	OptionClientConfigFile = "adbc.snowflake.sql.client_option.config_file"
	// snowflake driver proxy configuration
	OptionProxyHost     = "adbc.snowflake.sql.client_option.proxy_host"
	OptionProxyPort     = "adbc.snowflake.sql.client_option.proxy_port"
	OptionProxyUser     = "adbc.snowflake.sql.client_option.proxy_user"
	OptionProxyPassword = "adbc.snowflake.sql.client_option.proxy_password"
	OptionProxyProtocol = "adbc.snowflake.sql.client_option.proxy_protocol"
	// When true, the MFA token is cached in the credential manager. True by default
	// on Windows/OSX, false for Linux
	OptionClientRequestMFAToken = "adbc.snowflake.sql.client_option.cache_mfa_token"
	// When true, the ID token is cached in the credential manager. True by default
	// on Windows/OSX, false for Linux
	OptionClientStoreTempCred = "adbc.snowflake.sql.client_option.store_temp_creds"
	// Specify the identity provider to utilize for generating a workload identity
	// federation attestation. Must be set when using OptionValueAuthWIF.
	OptionIdentityProvider = "adbc.snowflake.sql.client_option.identity_provider"
	// OptionValidateDefaultParameters controls whether Snowflake verifies, at
	// login, that the database, schema and warehouse supplied on the connection
	// exist and are authorized for the session. This maps to the
	// CLIENT_VALIDATE_DEFAULT_PARAMETERS session parameter.
	//
	// Enabled by default, matching gosnowflake. When enabled, connecting with a
	// warehouse the session cannot access fails fast at login with error 390201.
	// Disable it to let the connection succeed and defer that failure to query
	// time. An unauthorized role is rejected at authentication (390189)
	// regardless of this option.
	OptionValidateDefaultParameters = "adbc.snowflake.sql.client_option.validate_default_parameters"

	// auth types are implemented by the Snowflake driver in gosnowflake
	// general username password authentication
	OptionValueAuthSnowflake = "auth_snowflake"
	// use OAuth authentication for snowflake connection
	OptionValueAuthOAuth = "auth_oauth"
	// use the browser-based OAuth authorization code flow. Requires
	// OptionOAuthClientID and OptionOAuthClientSecret; set both to
	// "LOCAL_APPLICATION" to use Snowflake's built-in client.
	OptionValueAuthOAuthAuthorizationCode = "auth_oauth_authorization_code"
	// use an external browser to access a FED and perform SSO auth
	OptionValueAuthExternalBrowser = "auth_ext_browser"
	// use a native OKTA URL to perform SSO authentication on Okta
	OptionValueAuthOkta = "auth_okta"
	// use a JWT to perform authentication
	OptionValueAuthJwt = "auth_jwt"
	// use a username and password with mfa
	OptionValueAuthUserPassMFA = "auth_mfa"
	// use a programmatic access token
	OptionValueAuthPat = "auth_pat"
	// use Workload Identity Federation for auth, must also use option to specify the provider
	OptionValueAuthWIF = "auth_wif"

	// Use default behavior for nanoseconds.
	OptionValueNanoseconds = "nanoseconds"
	// throws an error when the value will overflow to enforce integrity of the data.
	OptionValueNanosecondsNoOverflow = "nanoseconds_error_on_overflow"
	// use a max of microseconds precision for timestamps
	OptionValueMicroseconds = "microseconds"
)

// SQLSTATE codes
// https://learn.microsoft.com/en-us/sql/odbc/reference/appendixes/appendix-a-odbc-error-codes
const (
	// Base table or view not found
	SQLStateTableOrViewNotFound = "42S02"
	// Object already exists
	SQLStateObjectAlreadyExists = "42710"
)

func init() {
	// Disable some stray logs
	// https://github.com/snowflakedb/gosnowflake/pull/1332
	_ = gosnowflake.GetLogger().SetLogLevel("warn")
}

func errToAdbcErr(code adbc.Status, err error) error {
	if err == nil {
		return nil
	}

	if e, ok := errors.AsType[adbc.Error](err); ok {
		e.Code = code
		return e
	}

	if sferr, ok := errors.AsType[*gosnowflake.SnowflakeError](err); ok {
		var sqlstate [5]byte
		copy(sqlstate[:], []byte(sferr.SQLState))

		switch sferr.SQLState {
		case SQLStateTableOrViewNotFound:
			code = adbc.StatusNotFound
		case SQLStateObjectAlreadyExists:
			code = adbc.StatusAlreadyExists
		case gosnowflake.SQLStateConnectionRejected:
			code = adbc.StatusUnauthorized
		}
		switch sferr.Number {
		case 1003:
			// syntax error
			code = adbc.StatusInvalidArgument
		case errObjectNotFound:
			code = adbc.StatusNotFound
		case 100383:
			// geometry self-intersection
			code = adbc.StatusInvalidArgument
		}

		var msg string
		if sferr.QueryID != "" {
			msg = fmt.Sprintf("[snowflake] %s (query ID: %s)", sferr.Error(), sferr.QueryID)
		} else {
			msg = fmt.Sprintf("[snowflake] %s", sferr.Error())
		}

		return adbc.Error{
			Code:       code,
			Msg:        msg,
			VendorCode: int32(sferr.Number),
			SqlState:   sqlstate,
		}
	}

	return adbc.Error{
		Msg:  err.Error(),
		Code: code,
	}
}

// quoteIdentifier quotes a Snowflake identifier to handle special characters and preserve case.
// This is used for table names, schema names, catalog names, and column names.
func quoteIdentifier(identifier string) string {
	escaped := strings.ReplaceAll(identifier, `"`, `""`)
	return fmt.Sprintf(`"%s"`, escaped)
}

type config struct {
	*gosnowflake.Config
}

// Option is a function type to set custom driver configurations.
//
// It is intended for configurations that cannot be provided from the standard options map,
// e.g. the underlying HTTP transporter.
type Option func(*config) error

// WithTransporter sets the custom transporter to use for the Snowflake connection.
// This allows to intercept HTTP requests and responses.
func WithTransporter(transporter http.RoundTripper) Option {
	return func(cfg *config) error {
		cfg.Transporter = transporter
		return nil
	}
}

// Driver is the Snowflake driver interface.
//
// It extends the base adbc.Driver to provide additional options
// when creating the Snowflake database.
type Driver interface {
	adbc.Driver
	driverbase.DriverWithContext

	// NewDatabaseWithOptions creates a new Snowflake database with the provided options.
	NewDatabaseWithOptions(map[string]string, ...Option) (adbc.DatabaseWithContext, error)
	NewDatabaseWithOptionsContext(context.Context, map[string]string, ...Option) (adbc.DatabaseWithContext, error)
}

var _ Driver = (*driverImpl)(nil)

type driverImpl struct {
	driverbase.DriverImplBase
}

// NewDriver creates a new Snowflake driver using the given Arrow allocator.
func NewDriver(alloc memory.Allocator) Driver {
	info := driverbase.DefaultDriverInfo("Snowflake")
	info.MustRegister(map[adbc.InfoCode]any{
		adbc.InfoDriverName:                         "ADBC Driver Foundry Driver for Snowflake",
		adbc.InfoCode(flightsql.SqlInfoCatalogTerm): "database",
		adbc.InfoCode(flightsql.SqlInfoSchemaTerm):  "schema",
	})
	return &driverImpl{DriverImplBase: driverbase.NewDriverImplBase(info, alloc)}
}

func (d *driverImpl) NewDatabase(opts map[string]string) (adbc.Database, error) {
	return nil, adbc.Error{Code: adbc.StatusNotImplemented, Msg: "use NewDatabaseWithContext"}
}

func (d *driverImpl) NewDatabaseWithContext(ctx context.Context, opts map[string]string) (adbc.DatabaseWithContext, error) {
	return d.NewDatabaseWithOptionsContext(ctx, opts)
}

func (d *driverImpl) NewDatabaseWithOptions(
	opts map[string]string,
	optFuncs ...Option,
) (adbc.DatabaseWithContext, error) {
	return d.NewDatabaseWithOptionsContext(context.Background(), opts, optFuncs...)
}

func (d *driverImpl) NewDatabaseWithOptionsContext(
	ctx context.Context,
	opts map[string]string,
	optFuncs ...Option,
) (adbc.DatabaseWithContext, error) {
	opts = maps.Clone(opts)

	dbBase, err := driverbase.NewDatabaseImplBase(ctx, &d.DriverImplBase, driverbase.TracingOptions{})
	if err != nil {
		return nil, err
	}
	dv, _ := dbBase.DriverInfo.GetInfoForInfoCode(adbc.InfoDriverVersion)
	driverVersion := dv.(string)
	defaultAppName := "[ADBC][Go-" + driverVersion + "]"

	db := &databaseImpl{
		DatabaseImplBase:      dbBase,
		useHighPrecision:      true,
		streamRetryEnabled:    false,
		geographyOutputFormat: "GEOJSON",
		geometryOutputFormat:  "GEOJSON",
		defaultAppName:        defaultAppName,
		maxTimestampPrecision: Nanoseconds,
	}
	if err := db.SetOptions(ctx, opts); err != nil {
		return nil, err
	}

	cfg := &config{Config: db.cfg}
	for _, opt := range optFuncs {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}

	return driverbase.NewDatabase(db), nil
}

func quoteTblName(name string) string {
	return "\"" + strings.ReplaceAll(name, "\"", "\"\"") + "\""
}
