// Package wecom implements the WeKnora data source connector for WeCom
// (企业微信) 微盘 / WeDrive. A data source binds one user-supplied space (spaceid):
// WeDrive has no "list spaces" API, so the root is selected explicitly, the way
// the Feishu Drive connector takes a folder_token. Under that root the
// connector walks the folder tree one level at a time, downloads ordinary files
// through the two-step file_download + cookie flow, and reconciles deletions
// against a per-path fingerprint cursor.
//
// WeDrive file_type: 1 folder, 2 file, 3/4/5/6 native WeDocs (文档 / 表格 /
// 收集表 / 幻灯片). Type 2 is downloaded through file_download; types 3-5 can
// be read through the WeDoc content APIs (document/get, spreadsheet/get_*, and
// the form APIs) only when the data source carries a docid binding for the
// fileid in settings.doc_ids, because WeCom only returns a docid at document
// creation time. Slides (type 6) have no content API and are skipped.
package wecom

import (
	"fmt"
	"net/url"
	"strings"
	"unicode"

	"github.com/Tencent/WeKnora/internal/datasource"
	"github.com/Tencent/WeKnora/internal/types"
)

const (
	// defaultAPIBaseURL is the public WeCom API host. Tests and private
	// deployments may override it through the optional api_base_url credential.
	defaultAPIBaseURL = "https://qyapi.weixin.qq.com"
	// defaultRootSpaceIDKey is the credential key a caller may use instead of
	// resource_ids; the UI writes the spaceid into resource_ids[0].
	spaceIDCredentialKey = "space_id"
)

// config is the parsed credential set for one WeCom application.
type config struct {
	corpID     string
	corpSecret string
	apiBaseURL string
}

func parseConfig(ds *types.DataSourceConfig) (config, error) {
	if ds == nil {
		return config{}, fmt.Errorf("%w: wecom config is nil", datasource.ErrInvalidConfig)
	}
	corpID := strings.TrimSpace(stringValue(ds.Credentials["corp_id"]))
	corpSecret := strings.TrimSpace(stringValue(ds.Credentials["corp_secret"]))
	if corpID == "" || containsSpaceOrControl(corpID) {
		return config{}, fmt.Errorf("%w: corp_id is required and must not contain whitespace", datasource.ErrInvalidConfig)
	}
	if corpSecret == "" || containsSpaceOrControl(corpSecret) {
		return config{}, fmt.Errorf("%w: corp_secret is required and must not contain whitespace", datasource.ErrInvalidConfig)
	}
	base, err := normalizeBaseURL(stringValue(ds.Credentials["api_base_url"]))
	if err != nil {
		return config{}, err
	}
	return config{corpID: corpID, corpSecret: corpSecret, apiBaseURL: base}, nil
}

func stringValue(v interface{}) string {
	s, _ := v.(string)
	return s
}

func containsSpaceOrControl(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

// normalizeBaseURL trims the URL, defaults the scheme to https, drops the
// trailing slash and keeps any deployment path prefix. An empty value means the
// public API host.
func normalizeBaseURL(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultAPIBaseURL, nil
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Path != "" {
		return "", fmt.Errorf("%w: api_base_url must be an http(s) origin without a path, credentials, query or fragment",
			datasource.ErrInvalidConfig)
	}
	base := strings.TrimRight(u.Scheme+"://"+u.Host, "/")
	if err := datasource.ValidateConnectorBaseURL(base); err != nil {
		return "", fmt.Errorf("%w: %v", datasource.ErrInvalidConfig, err)
	}
	return base, nil
}

// rootSpaceID returns the single space a data source syncs. The picker stores
// "<spaceid>" or "<spaceid>:<folderid>..." as resource_ids[0]; only the space
// prefix matters here. Without a selection the space_id credential is used.
func rootSpaceID(ds *types.DataSourceConfig) (string, error) {
	if ds == nil {
		return "", fmt.Errorf("%w: wecom config is nil", datasource.ErrInvalidConfig)
	}
	for _, id := range ds.ResourceIDs {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			spaceID, _, err := parseResourceID(trimmed)
			if err != nil {
				return "", err
			}
			return spaceID, nil
		}
	}
	spaceID := strings.TrimSpace(stringValue(ds.Credentials[spaceIDCredentialKey]))
	if spaceID == "" {
		return "", fmt.Errorf("%w: select a WeCom WeDrive space to sync", datasource.ErrInvalidConfig)
	}
	if containsSpaceOrControl(spaceID) || strings.ContainsAny(spaceID, "/\\?:") {
		return "", fmt.Errorf("%w: space id must be a single token", datasource.ErrInvalidConfig)
	}
	return spaceID, nil
}

// wecomEntry is one file_list row or one file_info payload. Only fields the
// sync reads are decoded; unknown keys are ignored, so a newer API that adds
// fields keeps working.
type wecomEntry struct {
	FileID     string `json:"fileid"`
	FileName   string `json:"file_name"`
	SpaceID    string `json:"spaceid"`
	FatherID   string `json:"fatherid"`
	FileSize   *int64 `json:"file_size"`
	Ctime      int64  `json:"ctime"`
	Mtime      int64  `json:"mtime"`
	FileType   int    `json:"file_type"`
	FileStatus int    `json:"file_status"`
	Sha        string `json:"sha"`
	Md5        string `json:"md5"`
	URL        string `json:"url"`
}

// WeDrive file_type values.
const (
	fileTypeFolder    = 1
	fileTypeFile      = 2
	fileTypeWeDoc     = 3
	fileTypeWeSheet   = 4
	fileTypeWeForm    = 5
	fileTypeWeSlides  = 6
	fileStatusDeleted = 2
)

func (e wecomEntry) isFolder() bool { return e.FileType == fileTypeFolder }

// isFile reports whether the entry is an ordinary file with a download path.
func (e wecomEntry) isFile() bool { return e.FileType == fileTypeFile }

// isWeDoc reports whether the entry is a native online document (doc, sheet,
// form or slide).
func (e wecomEntry) isWeDoc() bool {
	return e.FileType == fileTypeWeDoc || e.FileType == fileTypeWeSheet ||
		e.FileType == fileTypeWeForm || e.FileType == fileTypeWeSlides
}

// isReadableWeDoc reports whether a WeDoc has a content API the connector can
// call (documents, spreadsheets and collection forms; slides have none).
func (e wecomEntry) isReadableWeDoc() bool {
	return e.FileType == fileTypeWeDoc || e.FileType == fileTypeWeSheet || e.FileType == fileTypeWeForm
}

func (e wecomEntry) isDeleted() bool { return e.FileStatus == fileStatusDeleted }

// size returns the declared size, or 0 when the listing omitted it.
func (e wecomEntry) size() int64 {
	if e.FileSize == nil || *e.FileSize < 0 {
		return 0
	}
	return *e.FileSize
}

// Error reason codes surfaced on error items; the frontend localises them via
// datasource.syncError.<code>.
const (
	reasonPermissionDenied = "wecom_permission_denied"
	reasonNotFound         = "wecom_not_found"
	reasonFileTooLarge     = "wecom_file_too_large"
	reasonEmptyFile        = "wecom_empty_file"
	reasonSourceChanged    = "wecom_source_changed"
	reasonInvalidResponse  = "wecom_invalid_response"
	reasonSSRFBlocked      = "wecom_ssrf_blocked"
	reasonFetchFailed      = "wecom_fetch_failed"
	// reasonTokenRejected is account-level: the corp secret is wrong, the app
	// is not in the 微盘 「可调用接口的应用」 list, or the app has no 微盘
	// permission. It ends the run instead of isolating one file.
	reasonTokenRejected = "wecom_token_rejected"
	// reasonWeDocUnsupported marks a native WeDoc that the connector has no
	// read path for (slides, or a WeDoc without a docid binding).
	reasonWeDocUnsupported = "wecom_wedoc_unsupported"
	// reasonWeDocPermission marks a docid the app cannot read: WeCom only lets
	// an app read documents it created, and only with the docid returned at
	// creation time.
	reasonWeDocPermission = "wecom_wedoc_permission"
)

var reasonText = map[string]string{
	reasonPermissionDenied: "Permission to access the WeCom WeDrive resource was denied",
	reasonNotFound:         "The WeCom WeDrive resource was not found",
	reasonFileTooLarge:     "The WeCom WeDrive file exceeds the configured size limit",
	reasonEmptyFile:        "The WeCom WeDrive file is empty",
	reasonSourceChanged:    "The WeCom WeDrive file changed while it was being fetched",
	reasonInvalidResponse:  "WeCom returned an unexpected response",
	reasonSSRFBlocked:      "The WeCom WeDrive download URL was blocked by the SSRF policy",
	reasonFetchFailed:      "Failed to fetch the file from WeCom WeDrive",
	reasonTokenRejected:    "WeCom rejected the application credentials or the app lacks 微盘 permission",
	reasonWeDocUnsupported: "Native WeCom WeDocs have no download path in this connector",
	reasonWeDocPermission:  "The WeCom app cannot read this WeDoc; only documents created by the app with a valid docid are readable",
}

// errorReason returns the English fallback text for a reason code.
func errorReason(code string) string {
	if text, ok := reasonText[code]; ok {
		return text
	}
	return reasonText[reasonFetchFailed]
}
