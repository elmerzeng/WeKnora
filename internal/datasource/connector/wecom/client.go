package wecom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Tencent/WeKnora/internal/datasource"
	"github.com/Tencent/WeKnora/internal/utils"
)

const (
	userAgent       = "WeKnora-WeCom-Connector/1.0"
	apiTimeout      = 30 * time.Second
	downloadTimeout = 120 * time.Second

	// maxAttempts is the initial request plus two retries.
	maxAttempts = 3
	// maxRetryAfter bounds an honoured Retry-After; anything longer aborts the run.
	maxRetryAfter = 60 * time.Second

	listingJSONLimit = int64(32 << 20)
	smallJSONLimit   = int64(64 << 10)
	// maxPages bounds a single directory listing; 1000 entries per page is the
	// API cap, so this allows a million files in one folder before failing.
	maxPages = 1000
	pageSize = 1000

	// token endpoint path and the WeDrive / WeDoc base paths.
	tokenPath   = "/cgi-bin/gettoken"
	wedrivePath = "/cgi-bin/wedrive/"
	wedocPath   = "/cgi-bin/wedoc/"
	apiPrefix   = "/cgi-bin/"
	wedriveAPI  = "wedrive/"
	wedocAPI    = "wedoc/"
)

var (
	errRetryAfterTooLong = errors.New("wecom asked to retry after more than 60 seconds")
	errInvalidResponse   = errors.New("wecom returned an unexpected response")
	errSSRFBlocked       = errors.New("wecom download URL was blocked by the SSRF policy")
	errTooLarge          = errors.New("wecom file exceeds the size limit")
	errEmptyFile         = errors.New("wecom file is empty")
	errSourceChanged     = errors.New("wecom file changed while it was being fetched")

	// sleep performs every backoff wait; tests replace it to avoid real waits.
	sleep = sleepCtx
)

// client talks to the WeCom API for one corp application. It caches the access
// token; the download client never carries the token.
type client struct {
	baseURL    string
	corpID     string
	corpSecret string
	api        *http.Client
	files      *http.Client

	mu          sync.Mutex
	token       string
	tokenExpiry time.Time
}

func newClient(cfg config) *client {
	return &client{
		baseURL:    cfg.apiBaseURL,
		corpID:     cfg.corpID,
		corpSecret: cfg.corpSecret,
		api:        datasource.NewConnectorHTTPClient(apiTimeout),
		files:      datasource.NewConnectorHTTPClient(downloadTimeout),
	}
}

// httpError reports a failed HTTP exchange. Op is a fixed label, never a URL,
// path or response body, so the message is safe to surface.
type httpError struct {
	Op         string
	Status     int
	retryAfter string
}

func (e *httpError) Error() string { return fmt.Sprintf("wecom %s: HTTP %d", e.Op, e.Status) }
func (e *httpError) Unwrap() error { return datasource.ErrFetchFailed }

// apiError is a WeCom business failure: HTTP 200 with a non-zero errcode.
type apiError struct {
	Op      string
	ErrCode int
	ErrMsg  string
}

func (e *apiError) Error() string {
	if e.ErrMsg != "" {
		return fmt.Sprintf("wecom %s: errcode=%d errmsg=%s", e.Op, e.ErrCode, e.ErrMsg)
	}
	return fmt.Sprintf("wecom %s: errcode=%d", e.Op, e.ErrCode)
}

func (e *apiError) Unwrap() error { return datasource.ErrFetchFailed }

// statusOf returns the HTTP status carried by err, or 0.
func statusOf(err error) int {
	var statusErr *httpError
	if errors.As(err, &statusErr) {
		return statusErr.Status
	}
	return 0
}

// errorCodeOf returns the WeCom errcode carried by err, or 0.
func errorCodeOf(err error) int {
	var apiErr *apiError
	if errors.As(err, &apiErr) {
		return apiErr.ErrCode
	}
	return 0
}

// transportError hides the request URL while remembering whether a retry is
// worthwhile.
type transportError struct {
	Op        string
	transient bool
}

func (e *transportError) Error() string { return "wecom " + e.Op + ": request failed" }
func (e *transportError) Unwrap() error { return datasource.ErrFetchFailed }

func invalidResponse(op string) error {
	return fmt.Errorf("%w: wecom %s: %w", datasource.ErrFetchFailed, op, errInvalidResponse)
}

// credentialError maps account-level failures to ErrInvalidCredentials: HTTP
// 401/403 and the WeCom token / permission errcodes. A directory-level
// failure stays a per-file failure.
func credentialError(err error) error {
	if errors.Is(err, datasource.ErrInvalidCredentials) {
		return err
	}
	if status := statusOf(err); status == http.StatusUnauthorized || status == http.StatusForbidden {
		return fmt.Errorf("%w: %w", datasource.ErrInvalidCredentials, err)
	}
	if tokenErrcode(errorCodeOf(err)) {
		return fmt.Errorf("%w: %w", datasource.ErrInvalidCredentials, err)
	}
	return err
}

// tokenErrcode reports whether a WeCom errcode means the token or application
// permission is the problem, not the specific resource:
//
//	40001 invalid secret / credential
//	40013 invalid corpid
//	40014 / 41001 / 42001 invalid, missing or expired access_token
//	48001 api unauthorized (the app is not in 微盘「可调用接口的应用」)
//	50002 user unauthorized
func tokenErrcode(code int) bool {
	switch code {
	case 40001, 40013, 40014, 41001, 42001, 48001, 50002:
		return true
	}
	return false
}

// isTokenExpiredCode reports errcodes a token refresh can fix.
func isTokenExpiredCode(code int) bool { return code == 40014 || code == 42001 || code == 41001 }

func isTransientNetworkError(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func retryableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusBadGateway ||
		status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
}

func backoff(attempt int) time.Duration {
	return time.Second << attempt
}

// retryAfter parses a Retry-After header (delta seconds or HTTP date). Values
// above maxRetryAfter, including unparsable huge numbers, are run-fatal.
func retryAfter(value string, now time.Time) (time.Duration, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}
	if strings.Trim(value, "0123456789") == "" {
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || seconds > int64(maxRetryAfter/time.Second) {
			return 0, errRetryAfterTooLong
		}
		return time.Duration(seconds) * time.Second, nil
	}
	date, err := http.ParseTime(value)
	if err != nil {
		return 0, nil
	}
	if wait := date.Sub(now); wait > maxRetryAfter {
		return 0, errRetryAfterTooLong
	} else if wait > 0 {
		return wait, nil
	}
	return 0, nil
}

// accessToken returns a cached token, minting one when absent or expired.
func (c *client) accessToken(ctx context.Context) (string, error) {
	c.mu.Lock()
	token, expiry := c.token, c.tokenExpiry
	c.mu.Unlock()
	if token != "" && time.Now().Before(expiry) {
		return token, nil
	}
	token, expiry, err := c.fetchToken(ctx)
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	c.token, c.tokenExpiry = token, expiry
	c.mu.Unlock()
	return token, nil
}

// invalidateToken drops the cached token after the API reports it stale.
func (c *client) invalidateToken(stale string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token == stale {
		c.token, c.tokenExpiry = "", time.Time{}
	}
}

type tokenResponse struct {
	ErrCode     int    `json:"errcode"`
	ErrMsg      string `json:"errmsg"`
	AccessToken string `json:"access_token"`
	ExpiresIn   int64  `json:"expires_in"`
}

func (c *client) fetchToken(ctx context.Context) (string, time.Time, error) {
	query := url.Values{}
	query.Set("corpid", c.corpID)
	query.Set("corpsecret", c.corpSecret)
	// The credentials travel in the query string of the token endpoint only;
	// the URL is never logged or persisted (errors carry a fixed op label).
	target := c.baseURL + tokenPath + "?" + query.Encode()
	body, _, err := c.get(ctx, target, "gettoken", smallJSONLimit)
	if err != nil {
		return "", time.Time{}, credentialError(err)
	}
	var response tokenResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return "", time.Time{}, invalidResponse("gettoken")
	}
	if response.ErrCode != 0 {
		return "", time.Time{}, credentialError(&apiError{Op: "gettoken", ErrCode: response.ErrCode, ErrMsg: response.ErrMsg})
	}
	token := strings.TrimSpace(response.AccessToken)
	if token == "" {
		return "", time.Time{}, invalidResponse("gettoken")
	}
	ttl := time.Duration(response.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}
	if ttl > 10*time.Minute {
		ttl -= 10 * time.Minute
	}
	return token, time.Now().Add(ttl), nil
}

// get performs a GET with retries on throttling, upstream 5xx and transient
// network errors.
func (c *client) get(ctx context.Context, target, op string, limit int64) ([]byte, http.Header, error) {
	for attempt := 0; ; attempt++ {
		body, headers, err := c.once(ctx, target, op, limit, nil)
		if err == nil {
			return body, headers, nil
		}
		delay, retry, err := classify(err, attempt)
		if !retry || attempt == maxAttempts-1 {
			return nil, nil, err
		}
		if err := sleep(ctx, delay); err != nil {
			return nil, nil, err
		}
	}
}

// getDownload fetches a pre-signed download URL carrying the cookie WeCom
// requires. The response body is bounded by limit.
func (c *client) getDownload(ctx context.Context, target, op string, limit int64, cookie string) ([]byte, error) {
	for attempt := 0; ; attempt++ {
		body, _, err := c.once(ctx, target, op, limit, func(req *http.Request) {
			if cookie != "" {
				req.Header.Set("Cookie", cookie)
			}
		})
		if err == nil {
			return body, nil
		}
		delay, retry, err := classify(err, attempt)
		if !retry || attempt == maxAttempts-1 {
			return nil, err
		}
		if err := sleep(ctx, delay); err != nil {
			return nil, err
		}
	}
}

// classify decides whether err is worth retrying and how long to wait.
func classify(err error, attempt int) (time.Duration, bool, error) {
	var statusErr *httpError
	var netErr *transportError
	switch {
	case errors.As(err, &statusErr):
		if !retryableStatus(statusErr.Status) {
			return 0, false, err
		}
		wait, raErr := retryAfter(statusErr.retryAfter, time.Now())
		if raErr != nil {
			return 0, false, fmt.Errorf("%w: %w", statusErr, raErr)
		}
		return max(backoff(attempt), wait), true, err
	case errors.As(err, &netErr):
		return backoff(attempt), netErr.transient, err
	default:
		return 0, false, err
	}
}

func (c *client) once(
	ctx context.Context, target, op string, limit int64, decorate func(*http.Request),
) ([]byte, http.Header, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, nil, invalidResponse(op)
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", "application/json")
	if decorate != nil {
		decorate(req)
	}

	resp, err := c.files.Do(req)
	if err != nil {
		return nil, nil, c.transport(ctx, op, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, nil, &httpError{Op: op, Status: resp.StatusCode, retryAfter: resp.Header.Get("Retry-After")}
	}
	if resp.ContentLength > limit {
		return nil, nil, errTooLarge
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, nil, c.transport(ctx, op, err)
	}
	if int64(len(body)) > limit {
		return nil, nil, errTooLarge
	}
	return body, resp.Header, nil
}

func (c *client) transport(ctx context.Context, op string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, utils.ErrSSRFRedirectBlocked) {
		return fmt.Errorf("%w: %w", datasource.ErrFetchFailed, errSSRFBlocked)
	}
	return &transportError{Op: op, transient: isTransientNetworkError(err)}
}

// postJSON calls one WeCom endpoint with the access token. endpoint is passed
// relative to /cgi-bin/ (for example "wedrive/file_list"). WeCom returns HTTP
// 200 with errcode != 0 for business errors, so both layers are checked. On an
// expired-token errcode the token is refreshed once and the call retried.
func (c *client) postJSON(ctx context.Context, endpoint, op string, payload any, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode wecom request: %w", err)
	}

	loginRetried := false
	for attempt := 0; ; attempt++ {
		raw, statusErr := c.postOnce(ctx, endpoint, op, body)
		if statusErr != nil {
			delay, retry, err := classify(statusErr, attempt)
			if !retry || attempt == maxAttempts-1 {
				return err
			}
			if err := sleep(ctx, delay); err != nil {
				return err
			}
			continue
		}

		var envelope struct {
			ErrCode int    `json:"errcode"`
			ErrMsg  string `json:"errmsg"`
		}
		if err := json.Unmarshal(raw, &envelope); err != nil {
			return invalidResponse(op)
		}
		if envelope.ErrCode == 0 {
			if out != nil {
				if err := json.Unmarshal(raw, out); err != nil {
					return invalidResponse(op)
				}
			}
			return nil
		}
		apiErr := &apiError{Op: op, ErrCode: envelope.ErrCode, ErrMsg: envelope.ErrMsg}
		if isTokenExpiredCode(envelope.ErrCode) && !loginRetried {
			loginRetried = true
			c.mu.Lock()
			c.token, c.tokenExpiry = "", time.Time{}
			c.mu.Unlock()
			attempt--
			continue
		}
		return apiErr
	}
}

// postOnce performs one HTTP POST to a WeCom endpoint with a fresh token.
func (c *client) postOnce(ctx context.Context, endpoint, op string, body []byte) ([]byte, error) {
	token, err := c.accessToken(ctx)
	if err != nil {
		return nil, credentialError(err)
	}
	target := c.baseURL + apiPrefix + endpoint + "?access_token=" + url.QueryEscape(token)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return nil, invalidResponse(op)
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.api.Do(req)
	if err != nil {
		return nil, c.transport(ctx, op, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, &httpError{Op: op, Status: resp.StatusCode, retryAfter: resp.Header.Get("Retry-After")}
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, listingJSONLimit+1))
	if err != nil {
		return nil, c.transport(ctx, op, err)
	}
	if int64(len(raw)) > listingJSONLimit {
		return nil, invalidResponse(op)
	}
	return raw, nil
}

// spaceInfo is the subset of space_info this connector reads.
type spaceInfo struct {
	SpaceID   string `json:"spaceid"`
	SpaceName string `json:"space_name"`
}

// space returns a space's metadata; it doubles as the credential probe.
func (c *client) space(ctx context.Context, spaceID string) (spaceInfo, error) {
	var response struct {
		SpaceInfo *spaceInfo `json:"space_info"`
	}
	if err := c.postJSON(ctx, wedriveAPI+"space_info", "space_info", map[string]string{"spaceid": spaceID}, &response); err != nil {
		return spaceInfo{}, err
	}
	if response.SpaceInfo == nil {
		return spaceInfo{}, invalidResponse("space_info")
	}
	return *response.SpaceInfo, nil
}

// listFiles returns every direct child of fatherID in one space, following the
// start / next_start pagination. fatherID == spaceID at the root.
func (c *client) listFiles(ctx context.Context, spaceID, fatherID string) ([]wecomEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var all []wecomEntry
	start := 0
	for page := 0; page < maxPages; page++ {
		var response struct {
			HasMore   bool `json:"has_more"`
			NextStart int  `json:"next_start"`
			FileList  *struct {
				Item []wecomEntry `json:"item"`
			} `json:"file_list"`
		}
		payload := map[string]any{
			"spaceid":   spaceID,
			"fatherid":  fatherID,
			"sort_type": 1,
			"start":     start,
			"limit":     pageSize,
		}
		if err := c.postJSON(ctx, wedriveAPI+"file_list", "file_list", payload, &response); err != nil {
			return nil, err
		}
		// WeCom omits file_list entirely on the final empty page (has_more=false).
		// Treat that as an empty item list rather than a malformed response.
		if response.FileList == nil && !response.HasMore {
			return all, nil
		}
		if response.FileList == nil {
			return nil, invalidResponse("file_list")
		}
		all = append(all, response.FileList.Item...)
		if !response.HasMore {
			return all, nil
		}
		if response.NextStart <= start {
			// A repeated or backwards cursor would loop forever.
			return nil, invalidResponse("file_list")
		}
		start = response.NextStart
	}
	return nil, fmt.Errorf("%w: wecom file_list: pagination exceeded %d pages", datasource.ErrFetchFailed, maxPages)
}

// downloadLink asks for a short-lived download URL and the cookie that must
// accompany it. The link is valid for two hours.
func (c *client) downloadLink(ctx context.Context, fileID string) (link, cookie string, err error) {
	var response struct {
		DownloadURL string `json:"download_url"`
		CookieName  string `json:"cookie_name"`
		CookieValue string `json:"cookie_value"`
	}
	if err := c.postJSON(ctx, wedriveAPI+"file_download", "file_download", map[string]string{"fileid": fileID}, &response); err != nil {
		return "", "", err
	}
	link = strings.TrimSpace(response.DownloadURL)
	if !validDownloadURL(link) {
		return "", "", invalidResponse("file_download")
	}
	cookie = response.CookieName + "=" + response.CookieValue
	if response.CookieName == "" || response.CookieValue == "" {
		cookie = ""
	}
	return link, cookie, nil
}

// validDownloadURL accepts absolute http(s) URLs without userinfo, which Go
// would otherwise turn into a Basic Authorization header.
func validDownloadURL(link string) bool {
	u, err := url.Parse(link)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" && u.User == nil
}

// download fetches a WeDrive file body. expectedSize is the listing's declared
// size (0 when unknown); a mismatch means the file changed mid-fetch.
func (c *client) download(ctx context.Context, link, cookie string, expectedSize, limit int64) ([]byte, error) {
	if !validDownloadURL(link) {
		return nil, invalidResponse("download")
	}
	if err := utils.ValidateURLForSSRF(link); err != nil {
		return nil, fmt.Errorf("%w: %w", datasource.ErrFetchFailed, errSSRFBlocked)
	}
	body, err := c.getDownload(ctx, link, "download", limit, cookie)
	if err != nil {
		return nil, err
	}
	if len(body) == 0 {
		return nil, errEmptyFile
	}
	if expectedSize > 0 && int64(len(body)) != expectedSize {
		return nil, errSourceChanged
	}
	return body, nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
