package godatabend

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"mime/multipart"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/avast/retry-go"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

type AuthMethod string

const (
	AuthMethodUserPassword AuthMethod = "userPassword"
	AuthMethodAccessToken  AuthMethod = "accessToken"
	AuthMethodKeyPair      AuthMethod = "keyPair"
)

type RequestType int

// request type
const (
	Query RequestType = iota
	Page
	Final
	Kill
)

type ContextKey string

const (
	ContextKeyQueryID  ContextKey = "X-DATABEND-QUERY-ID"
	ContextUserAgentID ContextKey = "USER-AGENT"

	EMPTY_FIELD_AS string = "empty_field_as"
	PURGE          string = "purge"
)

type PresignedResponse struct {
	Method  string
	Headers map[string]string
	URL     string
}

type StageLocation struct {
	Name string
	Path string
}

func (sl *StageLocation) String() string {
	return fmt.Sprintf("@%s/%s", sl.Name, sl.Path)
}

func (c *APIClient) NewDefaultCSVFormatOptions() map[string]string {
	return map[string]string{
		"type":             "CSV",
		"field_delimiter":  ",",
		"record_delimiter": "\n",
		"skip_header":      "0",
		EMPTY_FIELD_AS:     c.EmptyFieldAs,
	}
}

func (c *APIClient) NewDefaultCopyOptions() map[string]string {
	return map[string]string{
		PURGE: "true",
	}
}

type APIClient struct {
	SessionID string
	QuerySeq  int64

	cli  *http.Client
	rows *nextRows

	apiEndpoint string
	host        string
	tenant      string
	warehouse   string
	database    string
	user        string
	password    string

	sessionStateRaw *json.RawMessage
	sessionState    *SessionState

	// routHint is used to save the route hint from the last responded X-Databend-Route-Hint, this is
	// used for guiding the preferred route for the next following http requests, this is useful for
	// some cases like query pagination & multi-statements transaction.
	routeHint string
	nodeID    string
	// sessionInvalidated is set once the server reported that the session state
	// this client echoes back (sticky node, temp tables, active transaction) no
	// longer exists on the server. The owning connection must not be reused.
	// It carries the cause and ids so later refusals stay diagnosable.
	sessionInvalidated *SessionInvalidatedError
	// checkoutStmts counts statements since the owning database/sql connection
	// was last taken from the pool; see SessionInvalidatedError.Stmts.
	checkoutStmts int

	statsTracker      QueryStatsTracker
	accessTokenLoader AccessTokenLoader
	keyPairAuth       *keyPairAuth
	headers           map[string]string

	WaitTimeSeconds      int64
	MaxRowsInBuffer      int64
	MaxRowsPerPage       int64
	PresignedURLDisabled bool
	EmptyFieldAs         string
	queryResultFormat    string
	stateRestored        bool
	loginEnabled         bool

	httpArrowCapabilityMu      sync.Mutex
	httpArrowCapabilityChecked bool
	httpArrowEnabled           bool
	sessionLoggedIn            bool

	connectionInitMu          sync.Mutex
	connectionInfoInitialized bool

	userAgent string

	// only used for testing mocks
	doRequestFunc func(method, path string, req interface{}, resp interface{}) error
}

func (c *APIClient) NextQuery() {
	if c.rows != nil {
		_ = c.rows.Close()
	}
	c.QuerySeq += 1
}

func (c *APIClient) GetQueryID() string {
	return fmt.Sprintf("%s.%d", c.SessionID, c.QuerySeq)
}

func (c *APIClient) NeedSticky() bool {
	if c.sessionState != nil {
		return c.sessionState.NeedSticky
	}
	return false
}

func (c *APIClient) NeedKeepAlive() bool {
	if c.sessionState != nil {
		return c.sessionState.NeedKeepAlive
	}
	return false
}

// SessionInvalidated reports whether the server told this client that the
// session state it was echoing back (sticky node, temp tables, transaction) is
// gone. Once set, new queries and pages are refused with
// ErrSessionInvalidated and the database/sql connection wrapping the client
// reports itself invalid so the pool discards it. Only cleanup calls
// (CloseQuery, KillQuery, Logout) still go to the server.
//
// Refusing locally is not the only protection: an Active transaction is kept
// as txn_state=Fail, so the server rejects further DML with
// CurrentTransactionIsAborted (4002) until ROLLBACK (COMMIT in Fail state
// currently returns success without committing, and DDL implicitly commits
// first; both are server-side gaps). Refusing here gives the caller one
// clear error for everything, including COMMIT, and saves the round trip.
func (c *APIClient) SessionInvalidated() bool {
	return c.sessionInvalidated != nil
}

func (c *APIClient) checkSessionValid() error {
	if c.sessionInvalidated != nil {
		return c.sessionInvalidated
	}
	return nil
}

// sessionIDForDiagnostics returns the session id the server knows this client
// by. After login both the session_id cookie and c.SessionID hold the id the
// server generated; without login (old servers) only the cookie does, so
// prefer it and fall back to the client-generated c.SessionID.
func (c *APIClient) sessionIDForDiagnostics() string {
	if c.cli != nil && c.cli.Jar != nil {
		for _, cookie := range c.cli.Jar.Cookies(nil) {
			if cookie.Name == "session_id" && cookie.Value != "" {
				return cookie.Value
			}
		}
	}
	return c.SessionID
}

// handleRequestError inspects a failed request. When the server reports the
// session state as gone it drops the stale node id and the session fields that
// referenced the lost state, so later requests on this client are not rejected
// again with the same error.
func (c *APIClient) handleRequestError(err error) {
	if !IsSessionInvalidated(err) {
		return
	}
	if c.sessionInvalidated == nil {
		c.sessionInvalidated = &SessionInvalidatedError{
			Cause:      compactSessionError(err),
			SessionID:  c.sessionIDForDiagnostics(),
			LostNodeID: c.nodeID,
			Stmts:      c.checkoutStmts,
		}
		// database/sql reports later calls as the opaque driver.ErrBadConn,
		// so this line is what ties a user report back to the server incident.
		// The sticky rejection's ", request=method=... headers={...}" dump is not
		// logged: current servers mask credentials in it, but the driver
		// should not rely on that, and the ids below already identify the
		// incident. Preformatted so it reads the same through any DBLogger.
		logger.Error(fmt.Sprintf(
			"databend: session state lost on server, connection will be discarded; session_id=%s lost_node_id=%s stmts=%d err=%v",
			c.sessionInvalidated.SessionID, c.nodeID, c.checkoutStmts, c.sessionInvalidated.Cause))
	}
	c.nodeID = ""
	c.clearStickySessionState()
}

// clearStickySessionState drops need_sticky / need_keep_alive and the
// server-internal fields (has_temp_table, last_node_id) from both the typed and
// raw session state. The raw state is what gets echoed back to the server, so
// it must be rewritten too; unrelated fields (settings, role, ...) are kept.
//
// txn_state is kept, and an Active transaction is marked Fail, mirroring what
// fail_to_start_sql returns: the server then rejects DML sent with this
// session with CurrentTransactionIsAborted (4002) until ROLLBACK. This is the
// protection that survives GetState()/WithState(), where the local
// sessionInvalidated flag does not travel along. Dropping txn_state instead
// would let the remaining statements run one by one in autocommit mode.
func (c *APIClient) clearStickySessionState() {
	if c.sessionState != nil {
		c.sessionState.NeedSticky = false
		c.sessionState.NeedKeepAlive = false
		if strings.EqualFold(string(c.sessionState.TxnState), string(TxnStateActive)) {
			c.sessionState.TxnState = TxnStateFail
		}
	}
	if c.sessionStateRaw == nil || len(*c.sessionStateRaw) == 0 {
		return
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(*c.sessionStateRaw, &raw); err != nil {
		return
	}
	delete(raw, "need_sticky")
	delete(raw, "need_keep_alive")
	if txn, ok := raw["txn_state"]; ok {
		var st string
		if json.Unmarshal(txn, &st) == nil && strings.EqualFold(st, string(TxnStateActive)) {
			raw["txn_state"] = json.RawMessage(`"` + string(TxnStateFail) + `"`)
		}
	}
	if internalRaw, ok := raw["internal"]; ok {
		var internal map[string]json.RawMessage
		if err := json.Unmarshal(internalRaw, &internal); err == nil {
			delete(internal, "has_temp_table")
			delete(internal, "last_node_id")
			if len(internal) == 0 {
				delete(raw, "internal")
			} else if b, err := json.Marshal(internal); err == nil {
				raw["internal"] = b
			}
		}
	}
	if b, err := json.Marshal(raw); err == nil {
		rawMsg := json.RawMessage(b)
		c.sessionStateRaw = &rawMsg
	}
}

func NewAPIHttpClientFromConfig(cfg *Config) *http.Client {
	jar := NewIgnoreDomainCookieJar()
	jar.SetCookies(nil, []*http.Cookie{{Name: "cookie_enabled", Value: "true"}})
	cli := &http.Client{
		Timeout: cfg.Timeout,
		Jar:     jar,
	}
	if cfg.EnableOpenTelemetry {
		cli.Transport = otelhttp.NewTransport(http.DefaultTransport)
	}
	return cli
}

func NewAPIClientFromConfig(cfg *Config) *APIClient {
	var apiScheme string
	switch cfg.SSLMode {
	case SSL_MODE_DISABLE:
		apiScheme = "http"
	default:
		apiScheme = "https"
	}

	// if role is set in config, we'd prefer to limit it as the only effective role,
	// so you could limit the privileges by setting a role with limited privileges.
	// however, this can be overridden by executing `SET SECONDARY ROLES ALL` in the
	// query.
	// secondaryRoles now have two viable values:
	// - nil: means enabling ALL the granted roles of the user
	// - []string{}: means enabling NONE of the granted roles
	var secondaryRoles *[]string
	if len(cfg.Role) > 0 {
		secondaryRoles = &[]string{}
	}

	var sessionState = SessionState{
		Database:       cfg.Database,
		Role:           cfg.Role,
		SecondaryRoles: secondaryRoles,
		Settings:       maps.Clone(cfg.Params), // Config may shared
	}
	sessionStateRawJson, _ := json.Marshal(sessionState)
	sessionStateRaw := json.RawMessage(sessionStateRawJson)

	return &APIClient{
		SessionID:       uuid.NewString(),
		cli:             NewAPIHttpClientFromConfig(cfg),
		apiEndpoint:     fmt.Sprintf("%s://%s", apiScheme, cfg.Host),
		host:            cfg.Host,
		tenant:          cfg.Tenant,
		warehouse:       cfg.Warehouse,
		user:            cfg.User,
		password:        cfg.Password,
		sessionState:    &sessionState,
		sessionStateRaw: &sessionStateRaw,
		routeHint:       randRouteHint(),

		accessTokenLoader: initAccessTokenLoader(cfg),
		keyPairAuth:       initKeyPairAuth(cfg),
		statsTracker:      cfg.StatsTracker,
		headers:           maps.Clone(cfg.Headers),

		WaitTimeSeconds:      cfg.WaitTimeSecs,
		MaxRowsInBuffer:      cfg.MaxRowsInBuffer,
		MaxRowsPerPage:       cfg.MaxRowsPerPage,
		PresignedURLDisabled: cfg.PresignedURLDisabled,
		EmptyFieldAs:         cfg.EmptyFieldAs,
		queryResultFormat:    cfg.QueryResultFormat,
		loginEnabled:         cfg.effectiveLoginEnabled(),
		userAgent:            cfg.UserAgent,
	}
}

func initAccessTokenLoader(cfg *Config) AccessTokenLoader {
	if cfg.AccessTokenLoader != nil {
		return cfg.AccessTokenLoader
	} else if cfg.AccessTokenFile != "" {
		return NewFileAccessTokenLoader(cfg.AccessTokenFile)
	} else if cfg.AccessToken != "" {
		return NewStaticAccessTokenLoader(cfg.AccessToken)
	}
	return nil
}

func initKeyPairAuth(cfg *Config) *keyPairAuth {
	if cfg.PrivateKeyFile == "" {
		return nil
	}
	return newKeyPairAuth(cfg.User, cfg.PrivateKeyFile)
}

func (c *APIClient) doRequest(ctx context.Context, method, path string, req interface{}, needSticky bool, resp interface{}, respHeaders *http.Header) error {
	if c.doRequestFunc != nil {
		return c.doRequestFunc(method, path, req, resp)
	}

	var err error
	reqBody := []byte{}
	if req != nil {
		reqBody, err = json.Marshal(req)
		if err != nil {
			return errors.Wrap(err, "failed to marshal request body")
		}
	}

	url := c.makeURL(path)

	headers, err := c.makeHeaders(ctx)
	if err != nil {
		return errors.Wrap(err, "failed to make request headers")
	}
	if needSticky && len(c.nodeID) != 0 {
		headers.Set(DatabendQueryStickyNode, c.nodeID)
	}
	if method == "GET" && len(c.nodeID) != 0 {
		headers.Set(DatabendQueryIDNode, c.nodeID)
	}
	headers.Set(contentType, jsonContentType)
	headers.Set(accept, jsonContentType)

	authRetryLimit := 2
	for i := 1; i <= authRetryLimit; i++ {
		select {
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "context done")
		default:
		}

		httpReq, err := http.NewRequest(method, url, bytes.NewBuffer(reqBody))
		if err != nil {
			return errors.Wrap(err, "failed to create http request")
		}
		httpReq = httpReq.WithContext(ctx)
		httpReq.Header = headers.Clone()
		if len(c.host) > 0 {
			httpReq.Host = c.host
		}

		httpResp, err := c.cli.Do(httpReq)
		if err != nil {
			return errors.Wrap(ErrDoRequest, err.Error())
		}
		defer func() {
			_ = httpResp.Body.Close()
		}()

		httpRespBody, err := io.ReadAll(httpResp.Body)
		if err != nil {
			return errors.Wrap(ErrReadResponse, err.Error())
		}

		// unmarshal response body to retrieve the possible error code & message before handing
		// http status err.
		var unmarshalErr error
		if resp != nil {
			contentType := httpResp.Header.Get("Content-Type")
			if strings.HasPrefix(contentType, "application/json") {
				if unmarshalErr = json.Unmarshal(httpRespBody, &resp); unmarshalErr != nil {
					unmarshalErr = errors.Wrap(unmarshalErr, "failed to unmarshal response body")
				}
			}
		}
		if respHeaders != nil {
			*respHeaders = httpResp.Header
		}

		if httpResp.StatusCode == http.StatusUnauthorized {
			if c.authMethod() == AuthMethodAccessToken && i < authRetryLimit {
				// retry with a rotated access token
				_, _ = c.accessTokenLoader.LoadAccessToken(context.Background(), true)
				continue
			}
			return NewAPIError("authorization failed", httpResp.StatusCode, httpRespBody)
		} else if httpResp.StatusCode > 500 {
			return NewAPIError("please retry again later", httpResp.StatusCode, httpRespBody)
		} else if httpResp.StatusCode == 500 {
			return NewAPIError("internal server error", httpResp.StatusCode, httpRespBody)
		} else if httpResp.StatusCode >= 400 {
			apiErr := NewAPIError("please check your arguments", httpResp.StatusCode, httpRespBody)
			c.handleRequestError(apiErr)
			return apiErr
		} else if httpResp.StatusCode != 200 {
			return NewAPIError("unexpected HTTP StatusCode", httpResp.StatusCode, httpRespBody)
		}

		return unmarshalErr
	}
	return errors.Errorf("failed to do request after %d retries", authRetryLimit)
}

func (c *APIClient) trackStats(resp *QueryResponse) {
	if c.statsTracker == nil || resp == nil || resp.Stats == nil {
		return
	}
	c.statsTracker(resp.ID, resp.Stats)
}

func (c *APIClient) makeURL(path string, args ...interface{}) string {
	format := c.apiEndpoint + path
	return fmt.Sprintf(format, args...)
}

func (c *APIClient) authMethod() AuthMethod {
	if c.keyPairAuth != nil {
		return AuthMethodKeyPair
	}
	if c.user != "" {
		return AuthMethodUserPassword
	}
	if c.accessTokenLoader != nil {
		return AuthMethodAccessToken
	}
	return ""
}

func (c *APIClient) makeHeaders(ctx context.Context) (http.Header, error) {
	headers := http.Header{}
	for k, v := range c.headers {
		headers.Set(k, v)
	}
	headers.Set(WarehouseRoute, "warehouse")
	pkgVersion := strings.TrimSpace(version)
	userAgent := c.userAgent
	if ua, ok := ctx.Value(ContextUserAgentID).(string); ok {
		userAgent = ua
	}
	if userAgent != "" {
		headers.Set(UserAgent, fmt.Sprintf("databend-go/%s (%s)", pkgVersion, userAgent))
	} else {
		headers.Set(UserAgent, fmt.Sprintf("databend-go/%s", pkgVersion))
	}
	if c.tenant != "" {
		headers.Set(DatabendTenantHeader, c.tenant)
	}
	if c.warehouse != "" {
		headers.Set(DatabendWarehouseHeader, c.warehouse)
	}
	if c.routeHint != "" {
		headers.Set(DatabendRouteHintHeader, c.routeHint)
	}

	if queryID, ok := ctx.Value(ContextKeyQueryID).(string); ok {
		headers.Set(DatabendQueryIDHeader, queryID)
	} else {
		headers.Set(DatabendQueryIDHeader, c.GetQueryID())
	}

	switch c.authMethod() {
	case AuthMethodUserPassword:
		headers.Set(Authorization, fmt.Sprintf("Basic %s", encode(c.user, c.password)))
	case AuthMethodAccessToken:
		accessToken, err := c.accessTokenLoader.LoadAccessToken(context.TODO(), false)
		if err != nil {
			return nil, errors.Wrap(err, "failed to load access token")
		}
		headers.Set(Authorization, fmt.Sprintf("Bearer %s", accessToken))
	case AuthMethodKeyPair:
		token, err := c.keyPairAuth.token(time.Now())
		if err != nil {
			return nil, errors.Wrap(err, "failed to create key-pair token")
		}
		headers.Set(Authorization, fmt.Sprintf("Bearer %s", token))
		headers.Set(DatabendAuthMethodHeader, authMethodKeyPairValue)
	default:
		return nil, errors.New("no user password or access token")
	}

	return headers, nil
}

func encode(name string, key string) string {
	return base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("%s:%s", name, key)))
}

func (c *APIClient) getPaginationConfig() *PaginationConfig {
	if c.MaxRowsPerPage == 0 && c.MaxRowsInBuffer == 0 && c.WaitTimeSeconds == 0 {
		return nil
	}
	return &PaginationConfig{
		MaxRowsPerPage:  c.MaxRowsPerPage,
		MaxRowsInBuffer: c.MaxRowsInBuffer,
		WaitTime:        c.WaitTimeSeconds,
	}
}

func (c *APIClient) getSessionStateRaw() *json.RawMessage {
	return c.sessionStateRaw
}

func (c *APIClient) getSessionState() *SessionState {
	return c.sessionState
}

func (c *APIClient) initializeConnectionInfo(ctx context.Context) error {
	if c.doRequestFunc != nil {
		c.connectionInitMu.Lock()
		c.connectionInfoInitialized = true
		c.connectionInitMu.Unlock()
		return nil
	}
	if c.stateRestored {
		return nil
	}

	c.connectionInitMu.Lock()
	defer c.connectionInitMu.Unlock()

	if c.connectionInfoInitialized {
		return nil
	}

	initCtx := contextWithoutQueryID{Context: ctx}
	if c.loginEnabled {
		resp, err := c.login(initCtx)
		if err != nil {
			if !IsNotFound(err) {
				return err
			}
			c.setHTTPArrowCapability(nil)
		} else {
			c.setHTTPArrowCapability(resp.ServerMaxArrowResultVersion)
		}
	} else {
		c.setHTTPArrowCapability(nil)
	}

	c.connectionInfoInitialized = true
	return nil
}

func (c *APIClient) login(ctx context.Context) (*LoginResponse, error) {
	var (
		resp        LoginResponse
		respHeaders http.Header
	)
	err := c.doRequest(ctx, "POST", "/v1/session/login", loginRequestFromSession(c.sessionState), false, &resp, &respHeaders)
	if err != nil {
		return nil, err
	}
	if sessionID := respHeaders.Get(DatabendSessionIDHeader); sessionID != "" {
		c.SessionID = sessionID
	}
	c.sessionLoggedIn = true
	return &resp, nil
}

func (c *APIClient) setHTTPArrowCapability(maxArrowVersion *int64) {
	c.httpArrowCapabilityMu.Lock()
	defer c.httpArrowCapabilityMu.Unlock()

	c.httpArrowEnabled = maxArrowVersion != nil && *maxArrowVersion >= httpArrowResultVersionMax
	c.httpArrowCapabilityChecked = true
}

func (c *APIClient) httpArrowCapability() bool {
	c.httpArrowCapabilityMu.Lock()
	defer c.httpArrowCapabilityMu.Unlock()
	return c.httpArrowEnabled
}

func (c *APIClient) inActiveTransaction() bool {
	return c.sessionState != nil && strings.EqualFold(string(c.sessionState.TxnState), string(TxnStateActive))
}

func (c *APIClient) applySessionState(response *QueryResponse) {
	if response == nil || response.Session == nil {
		return
	}
	c.sessionStateRaw = response.Session
	_ = json.Unmarshal(*response.Session, c.sessionState)
}

func (c *APIClient) PollUntilQueryEnd(ctx context.Context, resp *QueryResponse) (*QueryResponse, error) {
	return c.pollUntilQueryEndWithTransport(ctx, resp, queryTransportAuto)
}

func (c *APIClient) pollUntilQueryEndWithTransport(ctx context.Context, resp *QueryResponse, transport queryTransport) (*QueryResponse, error) {
	for !resp.ReadFinished() {
		nextResponse, err := c.pollQueryWithTransport(ctx, resp.NextURI, transport)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				// context might be canceled due to timeout or canceled. if it's canceled, we need call
				// the kill url to tell the backend it's killed.
				fmt.Printf("query canceled, kill query: %s", resp.ID)
				_ = c.KillQuery(context.Background(), resp)
			}
			return nil, err
		}
		data := resp.Data
		typedRows := resp.typedRows
		resp = nextResponse
		if resp.Error != nil {
			return nil, errors.Wrap(resp.Error, "query page has error")
		}
		resp.Data = append(data, resp.Data...)
		resp.typedRows = append(typedRows, resp.typedRows...)
	}
	return resp, nil
}

func (c *APIClient) QuerySync(ctx context.Context, query string) (*QueryResponse, error) {
	if err := c.initializeConnectionInfo(ctx); err != nil {
		return nil, err
	}
	return c.querySyncWithTransport(ctx, query, queryTransportAuto)
}

func (c *APIClient) querySyncWithTransport(ctx context.Context, query string, transport queryTransport) (*QueryResponse, error) {
	if transport == queryTransportAuto && c.stateRestored && c.queryResultFormat == QueryResultFormatArrow {
		transport = queryTransportJSON
	}

	resp, err := c.startQuery(ctx, query, transport)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = c.CloseQuery(ctx, resp)
	}()
	if resp.Error != nil {
		return nil, fmt.Errorf("query error: %+v", resp.Error)
	}
	return c.pollUntilQueryEndWithTransport(ctx, resp, transport)
}

func (c *APIClient) doRetry(f retry.RetryableFunc, t RequestType) error {
	var delay time.Duration = 1
	var attempts uint = 3
	if t == Query {
		delay = 2
		attempts = 5
	}
	return retry.Do(
		func() error {
			return f()
		},
		retry.RetryIf(func(err error) bool {
			if err == nil {
				return false
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return false
			}
			if errors.Is(err, ErrDoRequest) || errors.Is(err, ErrReadResponse) || IsProxyErr(err) {
				return true
			}
			if t == Query && strings.Contains(err.Error(), ProvisionWarehouseTimeout) {
				return true
			}
			return false
		}),
		retry.Delay(delay*time.Second),
		retry.Attempts(attempts),
		retry.DelayType(retry.FixedDelay),
		retry.LastErrorOnly(true),
	)
}

func (c *APIClient) startQueryRequest(ctx context.Context, request *QueryRequest) (*QueryResponse, error) {
	return c.startQueryRequestWithTransport(ctx, request, queryTransportAuto)
}

func (c *APIClient) finalizeQueryResponse(resp *QueryResponse, respHeaders http.Header, err error) (*QueryResponse, error) {
	if err == nil {
		if materializeErr := materializeJSONQueryRows(resp); materializeErr != nil {
			return nil, errors.Wrap(materializeErr, "failed to materialize query rows")
		}
	}
	if resp != nil && len(resp.NodeID) != 0 {
		c.nodeID = resp.NodeID
	}
	c.trackStats(resp)
	// try update session as long as resp is not nil, even if query failed (resp.Error != nil)
	// e.g. transaction state need to be updated if commit fail
	c.applySessionState(resp)
	// save route hint for the next following http requests
	if len(respHeaders) > 0 && len(respHeaders.Get(DatabendRouteHintHeader)) > 0 {
		c.routeHint = respHeaders.Get(DatabendRouteHintHeader)
	}
	if resp != nil && resp.Error != nil {
		// fail_to_start_sql returns HTTP 200 with the error in the body, and
		// echoes the session the client sent; apply it first (above), then
		// strip the fields the server just said are invalid. Only the start
		// response is inspected: these codes mean "lost session" here only.
		c.handleRequestError(resp.Error)
		return nil, errors.Wrap(resp.Error, "query error")
	} else if err != nil {
		return nil, errors.Wrap(err, "failed to do query request")
	}
	return resp, nil
}

func (c *APIClient) startQueryRequestWithTransport(ctx context.Context, request *QueryRequest, transport queryTransport) (*QueryResponse, error) {
	if err := c.checkSessionValid(); err != nil {
		return nil, err
	}
	c.NextQuery()
	// fmt.Printf("start query %v %v\n", c.GetQueryID(), request.SQL)
	if !c.inActiveTransaction() {
		c.routeHint = randRouteHint()
	}

	var (
		resp        *QueryResponse
		respHeaders http.Header
		err         error
	)
	useArrow := false
	switch transport {
	case queryTransportArrow:
		useArrow = true
	case queryTransportJSON:
	default:
		useArrow = c.usesHTTPArrowTransport()
	}

	path := "/v1/query"
	if useArrow {
		requestCopy := *request
		requestCopy.ArrowResultVersionMax = ptrInt64(httpArrowResultVersionMax)
		err = c.doRetry(func() error {
			rawResp, reqErr := c.doRequestRaw(ctx, "POST", path, &requestCopy, c.NeedSticky(), arrowStreamContentType)
			if reqErr != nil {
				return reqErr
			}
			respHeaders = rawResp.headers
			resp, reqErr = decodeQueryResponse(rawResp)
			return reqErr
		}, Query)
	} else {
		var jsonResp QueryResponse
		err = c.doRetry(func() error {
			return c.doRequest(ctx, "POST", path, request, c.NeedSticky(), &jsonResp, &respHeaders)
		}, Query)
		resp = &jsonResp
	}

	return c.finalizeQueryResponse(resp, respHeaders, err)
}

func ptrInt64(v int64) *int64 {
	return &v
}

func (c *APIClient) StartQuery(ctx context.Context, query string) (*QueryResponse, error) {
	if err := c.initializeConnectionInfo(ctx); err != nil {
		return nil, err
	}
	return c.startQuery(ctx, query, queryTransportAuto)
}

func (c *APIClient) startQuery(ctx context.Context, query string, transport queryTransport) (*QueryResponse, error) {
	logger.Debugf("start query: ", query)
	request := QueryRequest{
		SQL:        query,
		Pagination: c.getPaginationConfig(),
		Session:    c.getSessionStateRaw(),
	}
	return c.startQueryRequestWithTransport(ctx, &request, transport)
}

func (c *APIClient) PollQuery(ctx context.Context, nextURI string) (*QueryResponse, error) {
	if err := c.initializeConnectionInfo(ctx); err != nil {
		return nil, err
	}
	return c.pollQueryWithTransport(ctx, nextURI, queryTransportAuto)
}

func (c *APIClient) pollQueryWithTransport(ctx context.Context, nextURI string, transport queryTransport) (*QueryResponse, error) {
	if err := c.checkSessionValid(); err != nil {
		return nil, err
	}
	var (
		result *QueryResponse
		err    error
	)
	if transport == queryTransportAuto && c.stateRestored && c.queryResultFormat == QueryResultFormatArrow {
		transport = queryTransportArrow
	}
	useArrow := false
	switch transport {
	case queryTransportArrow:
		useArrow = true
	case queryTransportJSON:
	default:
		useArrow = c.usesHTTPArrowTransport()
	}

	if useArrow {
		err = c.doRetry(func() error {
			rawResp, reqErr := c.doRequestRaw(ctx, "GET", nextURI, nil, true, arrowStreamContentType)
			if reqErr != nil {
				return reqErr
			}
			result, reqErr = decodeQueryResponse(rawResp)
			return reqErr
		}, Page)
	} else {
		var jsonResp QueryResponse
		err = c.doRetry(
			func() error {
				return c.doRequest(ctx, "GET", nextURI, nil, true, &jsonResp, nil)
			},
			Page,
		)
		result = &jsonResp
	}
	if err == nil {
		if materializeErr := materializeJSONQueryRows(result); materializeErr != nil {
			return nil, errors.Wrap(materializeErr, "failed to materialize query rows")
		}
	}
	// try update session as long as resp is not nil, even if query failed (resp.Error != nil)
	// e.g. transaction state need to be updated if commit fail
	c.applySessionState(result)
	c.trackStats(result)
	if result != nil && result.Error != nil {
		// Not handleRequestError: a page error belongs to a running query,
		// never to lost session state (5110-5112 are only raised at start).
		// Sticky node loss on a page request is a 400, caught in doRequest.
		return nil, errors.Wrap(result.Error, "query error")
	} else if err != nil {
		return nil, errors.Wrap(err, "failed to query page")
	}
	return result, nil
}

func (c *APIClient) KillQuery(ctx context.Context, response *QueryResponse) error {
	if response != nil && response.KillURI != "" {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		_ = c.doRetry(func() error {
			return c.doRequest(ctx, "GET", response.KillURI, nil, true, nil, nil)
		}, Kill,
		)
	}
	return nil
}

func (c *APIClient) CloseQuery(ctx context.Context, response *QueryResponse) error {
	if response != nil && response.FinalURI != "" {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		_ = c.doRetry(func() error {
			return c.doRequest(ctx, "GET", response.FinalURI, nil, true, nil, nil)
		}, Final,
		)
	}
	return nil
}

func (c *APIClient) InsertWithStage(ctx context.Context, sql string, stage *StageLocation, fileFormatOptions, copyOptions map[string]string) (*QueryResponse, error) {
	if stage == nil {
		return nil, errors.New("stage location required for insert with stage")
	}
	if fileFormatOptions == nil {
		fileFormatOptions = c.NewDefaultCSVFormatOptions()
	}
	if copyOptions == nil {
		copyOptions = c.NewDefaultCopyOptions()
	}
	request := QueryRequest{
		SQL:        sql,
		Pagination: c.getPaginationConfig(),
		Session:    c.getSessionStateRaw(),
		StageAttachment: &StageAttachmentConfig{
			Location:          stage.String(),
			FileFormatOptions: fileFormatOptions,
			CopyOptions:       copyOptions,
		},
	}
	resp, err := c.startQueryRequest(ctx, &request)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = c.CloseQuery(ctx, resp)
	}()
	if resp.Error != nil {
		return nil, errors.Wrap(resp.Error, "query error:")
	}
	return c.PollUntilQueryEnd(ctx, resp)
}

func (c *APIClient) UploadToStage(ctx context.Context, stage *StageLocation, input *bufio.Reader, size int64) error {
	if c.PresignedURLDisabled {
		return c.uploadToStageByAPI(ctx, stage, input, size)
	} else {
		return c.UploadToStageByPresignURL(ctx, stage, input, size)
	}
}

func (c *APIClient) GetPresignedURL(ctx context.Context, stage *StageLocation) (*PresignedResponse, error) {
	presignUploadSQL := fmt.Sprintf("PRESIGN UPLOAD %s", stage)
	resp, err := c.QuerySync(ctx, presignUploadSQL)
	if err != nil {
		return nil, errors.Wrap(err, "failed to query presign url")
	}
	method, ok := resp.cellString(0, 0)
	if !ok {
		return nil, errors.Errorf("generate presign url invalid response")
	}
	headersText, ok := resp.cellString(0, 1)
	if !ok {
		return nil, errors.Errorf("generate presign url invalid response")
	}
	url, ok := resp.cellString(0, 2)
	if !ok {
		return nil, errors.Errorf("generate presign url invalid response")
	}
	headers := map[string]string{}
	err = json.Unmarshal([]byte(headersText), &headers)
	if err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal headers")
	}
	result := &PresignedResponse{
		Method:  method,
		Headers: headers,
		URL:     url,
	}
	return result, nil
}

func (c *APIClient) UploadToStageByPresignURL(ctx context.Context, stage *StageLocation, input *bufio.Reader, size int64) error {
	presigned, err := c.GetPresignedURL(ctx, stage)
	if err != nil {
		return errors.Wrap(err, "failed to get presigned url")
	}
	return c.uploadToPresignedURL(ctx, presigned, input, size)
}

func (c *APIClient) uploadToPresignedURL(ctx context.Context, presigned *PresignedResponse, input io.Reader, size int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, presigned.URL, input)
	if err != nil {
		return err
	}
	for k, v := range presigned.Headers {
		req.Header.Set(k, v)
	}
	req.ContentLength = size
	// The body is streamed and cannot be replayed, and a presigned URL is only
	// valid for its own host: a redirect cannot be followed. Go would return a
	// 307/308 (or a 301 without Location, as S3 sends for a wrong region) as
	// is, and turn a 301/302/303 into a body-less GET. Stop at the redirect and
	// fail on it instead.
	httpClient := &http.Client{
		Timeout:       c.cli.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return errors.Wrap(err, "failed to upload to stage by presigned url")
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errors.Errorf("failed to upload to stage by presigned url, status code: %d, body: %s", resp.StatusCode, string(respBody))
	}
	return nil
}

// UploadToStageByAPI uploads input to stage through the query server. The
// body is streamed: memory use does not grow with the size of input.
func (c *APIClient) UploadToStageByAPI(ctx context.Context, stage *StageLocation, input *bufio.Reader) error {
	return c.uploadToStageByAPI(ctx, stage, input, -1)
}

// switchWriter lets the multipart writer's output go to one buffer for the
// part header and another for the closing boundary.
type switchWriter struct{ dst io.Writer }

func (w *switchWriter) Write(p []byte) (int, error) { return w.dst.Write(p) }

// exactSizeReader yields exactly remaining bytes of r and fails otherwise.
// Content-Length alone does not catch a mismatch: over HTTP/2 a short input
// followed by the multipart trailer is a well-formed body the server accepts.
// Failing the read aborts the request before the trailer is sent.
type exactSizeReader struct {
	r         io.Reader
	remaining int64
}

func (e *exactSizeReader) Read(p []byte) (int, error) {
	if e.remaining == 0 {
		var probe [1]byte
		if n, err := io.ReadFull(e.r, probe[:]); n > 0 {
			return 0, errors.New("input is longer than the declared size")
		} else if err != io.EOF {
			return 0, err
		}
		return 0, io.EOF
	}
	if int64(len(p)) > e.remaining {
		p = p[:e.remaining]
	}
	n, err := e.r.Read(p)
	e.remaining -= int64(n)
	if err == io.EOF && e.remaining > 0 {
		return n, errors.Errorf("input is %d bytes shorter than the declared size", e.remaining)
	}
	if err == io.EOF {
		err = nil
	}
	return n, err
}

// uploadToStageByAPI streams a single-part multipart body: the part header,
// then input, then the closing boundary. Only the header and the boundary are
// buffered. With size >= 0 the request carries an exact Content-Length;
// otherwise it is sent chunked.
func (c *APIClient) uploadToStageByAPI(ctx context.Context, stage *StageLocation, input io.Reader, size int64) error {
	var head, tail bytes.Buffer
	out := &switchWriter{dst: &head}
	writer := multipart.NewWriter(out)
	if _, err := writer.CreateFormFile("upload", stage.Path); err != nil {
		return errors.Wrap(err, "failed to create multipart writer form file")
	}
	out.dst = &tail
	if err := writer.Close(); err != nil {
		return errors.Wrap(err, "failed to close multipart writer")
	}
	if size >= 0 {
		input = &exactSizeReader{r: input, remaining: size}
	}
	body := io.MultiReader(bytes.NewReader(head.Bytes()), input, bytes.NewReader(tail.Bytes()))

	path := "/v1/upload_to_stage"
	url := c.makeURL(path)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, body)
	if err != nil {
		return errors.Wrap(err, "failed to create http request")
	}
	req.ContentLength = -1
	if size >= 0 {
		req.ContentLength = int64(head.Len()) + size + int64(tail.Len())
	}

	req.Header, err = c.makeHeaders(ctx)
	if err != nil {
		return errors.Wrap(err, "failed to make headers")
	}
	if len(c.host) > 0 {
		req.Host = c.host
	}
	req.Header.Set("stage_name", stage.Name)
	req.Header.Set("Content-Type", writer.FormDataContentType())

	// The streamed body cannot be replayed, so a redirect cannot be followed
	// with it: Go would return a 307/308 as is, and turn a 301/302/303 into a
	// body-less GET. Stop at the redirect and fail on it instead.
	cli := *c.cli
	cli.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := cli.Do(req)
	if err != nil {
		return errors.Wrap(err, "failed http do request")
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return errors.Wrap(err, "failed to read http response body")
	}

	if resp.StatusCode == http.StatusUnauthorized {
		return NewAPIError("please check your user/password.", resp.StatusCode, respBody)
	} else if resp.StatusCode >= 500 {
		return NewAPIError("please retry again later.", resp.StatusCode, respBody)
	} else if resp.StatusCode >= 400 {
		return NewAPIError("please check your arguments.", resp.StatusCode, respBody)
	} else if resp.StatusCode >= 300 {
		return NewAPIError(fmt.Sprintf("upload redirected to %q, which is not supported.", resp.Header.Get("Location")), resp.StatusCode, respBody)
	} else if resp.StatusCode < 200 {
		return NewAPIError("unexpected response status.", resp.StatusCode, respBody)
	}

	return nil
}

func (c *APIClient) Verify(ctx context.Context) error {
	if err := c.initializeConnectionInfo(ctx); err != nil {
		return errors.Wrap(err, "initialize connection failed")
	}

	var response VerifyResponse
	var err error

	maxRetries := 2
	for attempt := 0; attempt <= maxRetries; attempt++ {
		err = c.doRequest(ctx, "POST", "/v1/verify", nil, false, &response, nil)
		if err == nil {
			break
		}
		if attempt < maxRetries && isBadGateway(err) {
			time.Sleep(time.Millisecond * 200)
			continue
		}
		break
	}

	if err != nil {
		return errors.Wrap(err, "verify failed")
	}

	if c.tenant != "" && response.Tenant != c.tenant {
		return errors.Errorf("verify tenant mismatch, expected: %s, got: %s", c.tenant, response.Tenant)
	}
	if c.user != "" && response.User != c.user {
		return errors.Errorf("verify user mismatch, expected: %s, got: %s", c.user, response.User)
	}
	return nil
}

func (c *APIClient) Logout(ctx context.Context) error {
	if c.sessionLoggedIn || c.NeedKeepAlive() {
		return c.doRequest(ctx, "POST", "/v1/session/logout", nil, c.NeedSticky(), nil, nil)
	}
	return nil
}

func randRouteHint() string {
	charset := "abcdef0123456789"
	b := make([]byte, 16)
	for i := range b {
		b[i] = charset[rand.Intn(len(charset))]
	}
	return string(b)
}
