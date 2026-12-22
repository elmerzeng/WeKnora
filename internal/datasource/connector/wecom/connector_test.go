package wecom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/datasource"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/utils"
)

const (
	testCorpID     = "ww-test-corp"
	testCorpSecret = "corp-secret-for-tests"
	testSpaceID    = "space-1"
)

type fakeEntry struct {
	fileType int
	name     string
	fatherID string
	body     string
	mtime    int64
	deleted  int
}

type fakeSheet struct {
	SheetID string
	Title   string
	Rows    [][]string
}

type fakeForm struct {
	FormID     string
	Title      string
	Desc       string
	Questions  []formQuestion
	RepeatedID []string
	Answers    []formAnswer
}

// fakeWeCom serves the gettoken + wedrive + wedoc endpoints against an
// in-memory tree.
type fakeWeCom struct {
	server    *httptest.Server
	mu        sync.Mutex
	space     string
	entries   map[string]fakeEntry // fileid -> entry
	order     []string             // insertion order for stable listings
	token     string
	deny      bool   // return 40001 on gettoken
	apiFail   string // endpoint that should answer 48001
	pageLen   int    // page size enforced by the server
	omitEmpty bool   // omit file_list on the final empty page (real WeCom behavior)
	downloads int
	redact    string

	docNodes    map[string]wedocNode
	sheets      map[string][]fakeSheet
	forms       map[string]fakeForm
	rangeCalls  []string
	answerCalls int
}

func newFakeWeCom(t *testing.T) *fakeWeCom {
	t.Helper()
	t.Setenv("SSRF_WHITELIST", "127.0.0.1")
	t.Setenv("SSRF_WHITELIST_EXTRA", "")
	utils.ResetSSRFWhitelistForTest()
	t.Cleanup(utils.ResetSSRFWhitelistForTest)

	f := &fakeWeCom{
		space:    "测试空间",
		entries:  map[string]fakeEntry{},
		token:    "access-token-1",
		pageLen:  1000,
		docNodes: map[string]wedocNode{},
		sheets:   map[string][]fakeSheet{},
		forms:    map[string]fakeForm{},
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(f.server.Close)
	// Download links point back at the same fake server.
	f.entries[""] = fakeEntry{}
	return f
}

// configWithDocs builds a config whose settings bind WeDrive fileids to
// WeDoc docids.
func (f *fakeWeCom) configWithDocs(bindings map[string]string, roots ...string) *types.DataSourceConfig {
	cfg := f.config(roots...)
	cfg.Settings = map[string]any{"doc_ids": bindings}
	return cfg
}

func (f *fakeWeCom) config(roots ...string) *types.DataSourceConfig {
	return &types.DataSourceConfig{
		Type: types.ConnectorTypeWeCom,
		Credentials: map[string]any{
			"corp_id": testCorpID, "corp_secret": testCorpSecret,
			"api_base_url": f.server.URL,
		},
		ResourceIDs: roots,
	}
}

func (f *fakeWeCom) add(id string, e fakeEntry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e.mtime == 0 {
		e.mtime = 1700000000
	}
	if _, exists := f.entries[id]; !exists {
		f.order = append(f.order, id)
	}
	f.entries[id] = e
}

func (f *fakeWeCom) remove(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.entries, id)
}

func (f *fakeWeCom) serveHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.URL.Path == tokenPath:
		if r.URL.Query().Get("corpid") != testCorpID || r.URL.Query().Get("corpsecret") != testCorpSecret || f.deny {
			writeJSON(w, map[string]any{"errcode": 40001, "errmsg": "invalid credential"})
			return
		}
		writeJSON(w, map[string]any{"errcode": 0, "errmsg": "ok", "access_token": f.token, "expires_in": 7200})
	case strings.HasPrefix(r.URL.Path, "/download/"):
		f.downloads++
		if r.Header.Get("Cookie") != "wedrive_session=abc" {
			http.Error(w, "no cookie", http.StatusForbidden)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/download/")
		e, ok := f.entries[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(e.body))
	case strings.HasPrefix(r.URL.Path, wedrivePath):
		if r.URL.Query().Get("access_token") != f.token {
			writeJSON(w, map[string]any{"errcode": 40014, "errmsg": "invalid access_token"})
			return
		}
		endpoint := strings.TrimPrefix(r.URL.Path, wedrivePath)
		if f.apiFail == endpoint {
			writeJSON(w, map[string]any{"errcode": 48001, "errmsg": "api unauthorized"})
			return
		}
		var payload map[string]any
		_ = json.NewDecoder(r.Body).Decode(&payload)
		f.endpoint(w, endpoint, payload)
	case strings.HasPrefix(r.URL.Path, wedocPath):
		if r.URL.Query().Get("access_token") != f.token {
			writeJSON(w, map[string]any{"errcode": 40014, "errmsg": "invalid access_token"})
			return
		}
		endpoint := strings.TrimPrefix(r.URL.Path, wedocPath)
		if f.apiFail == endpoint {
			writeJSON(w, map[string]any{"errcode": 48001, "errmsg": "api unauthorized"})
			return
		}
		var payload map[string]any
		_ = json.NewDecoder(r.Body).Decode(&payload)
		f.wedocEndpoint(w, endpoint, payload)
	default:
		http.NotFound(w, r)
	}
}

func (f *fakeWeCom) wedocEndpoint(w http.ResponseWriter, endpoint string, payload map[string]any) {
	switch endpoint {
	case "document/get":
		docID, _ := payload["docid"].(string)
		node, ok := f.docNodes[docID]
		if !ok {
			writeJSON(w, map[string]any{"errcode": 301085, "errmsg": "invalid docid"})
			return
		}
		writeJSON(w, map[string]any{"errcode": 0, "errmsg": "ok", "version": 1, "document": node})
	case "spreadsheet/get_sheet_properties":
		docID, _ := payload["docid"].(string)
		sheets, ok := f.sheets[docID]
		if !ok {
			writeJSON(w, map[string]any{"errcode": 301085, "errmsg": "invalid docid"})
			return
		}
		props := make([]map[string]any, 0, len(sheets))
		for _, sheet := range sheets {
			cols := 0
			for _, row := range sheet.Rows {
				if len(row) > cols {
					cols = len(row)
				}
			}
			props = append(props, map[string]any{
				"sheet_id": sheet.SheetID, "title": sheet.Title,
				"row_count": len(sheet.Rows), "column_count": cols,
			})
		}
		writeJSON(w, map[string]any{"errcode": 0, "errmsg": "ok", "properties": props})
	case "spreadsheet/get_sheet_range_data":
		docID, _ := payload["docid"].(string)
		sheetID, _ := payload["sheet_id"].(string)
		rng, _ := payload["range"].(string)
		f.rangeCalls = append(f.rangeCalls, rng)
		startCol, startRow, endCol, endRow, ok := parseTestA1(rng)
		if !ok {
			writeJSON(w, map[string]any{"errcode": 640027, "errmsg": "invalid range"})
			return
		}
		if (endCol-startCol+1)*(endRow-startRow+1) > wedocMaxCellsPerRange ||
			endRow-startRow+1 > wedocRowsPerRange || endCol-startCol+1 > wedocMaxColsPerRange {
			writeJSON(w, map[string]any{"errcode": 640027, "errmsg": "range too large"})
			return
		}
		var sheet *fakeSheet
		for i := range f.sheets[docID] {
			if f.sheets[docID][i].SheetID == sheetID {
				sheet = &f.sheets[docID][i]
				break
			}
		}
		if sheet == nil {
			writeJSON(w, map[string]any{"errcode": 301085, "errmsg": "invalid docid"})
			return
		}
		rows := make([]map[string]any, 0, endRow-startRow+1)
		for r := startRow; r <= endRow && r < len(sheet.Rows); r++ {
			values := make([]map[string]any, 0, endCol-startCol+1)
			for c := startCol; c <= endCol; c++ {
				text := ""
				if c < len(sheet.Rows[r]) {
					text = sheet.Rows[r][c]
				}
				values = append(values, map[string]any{"cell_value": map[string]any{"text": text}})
			}
			rows = append(rows, map[string]any{"values": values})
		}
		writeJSON(w, map[string]any{"errcode": 0, "errmsg": "ok", "data": map[string]any{
			"result": map[string]any{"start_row": startRow, "start_column": startCol, "rows": rows},
		}})
	case "get_form_info":
		formID, _ := payload["formid"].(string)
		form, ok := f.forms[formID]
		if !ok {
			writeJSON(w, map[string]any{"errcode": 301085, "errmsg": "invalid formid"})
			return
		}
		writeJSON(w, map[string]any{"errcode": 0, "errmsg": "ok", "form_info": map[string]any{
			"formid": form.FormID, "form_title": form.Title, "form_desc": form.Desc,
			"form_question": map[string]any{"items": form.Questions},
		}, "repeated_id": form.RepeatedID})
	case "get_form_statistic":
		repeatedID, _ := payload["repeated_id"].(string)
		var users []map[string]any
		for _, form := range f.forms {
			for _, id := range form.RepeatedID {
				if id != repeatedID {
					continue
				}
				for _, answer := range form.Answers {
					users = append(users, map[string]any{
						"userid": "u", "user_name": answer.UserName,
						"submit_time": answer.Ctime, "answer_id": answer.AnswerID,
					})
				}
			}
		}
		writeJSON(w, map[string]any{"errcode": 0, "errmsg": "ok", "submit_users": users, "has_more": false})
	case "get_form_answer":
		f.answerCalls++
		repeatedID, _ := payload["repeated_id"].(string)
		wanted := map[uint64]bool{}
		if raw, ok := payload["answer_ids"].([]any); ok {
			for _, v := range raw {
				if n, ok := v.(float64); ok {
					wanted[uint64(n)] = true
				}
			}
		}
		var answers []formAnswer
		for _, form := range f.forms {
			for _, id := range form.RepeatedID {
				if id != repeatedID {
					continue
				}
				for _, answer := range form.Answers {
					if wanted[answer.AnswerID] {
						answers = append(answers, answer)
					}
				}
			}
		}
		writeJSON(w, map[string]any{"errcode": 0, "errmsg": "ok", "answer": map[string]any{
			"answer_list": answers,
		}})
	default:
		writeJSON(w, map[string]any{"errcode": 404, "errmsg": "unknown endpoint"})
	}
}

// parseTestA1 parses an A1-notation range into zero-based bounds.
func parseTestA1(rng string) (startCol, startRow, endCol, endRow int, ok bool) {
	parts := strings.Split(rng, ":")
	if len(parts) != 2 {
		return 0, 0, 0, 0, false
	}
	parse := func(cell string) (col, row int, ok bool) {
		i := 0
		for i < len(cell) && cell[i] >= 'A' && cell[i] <= 'Z' {
			col = col*26 + int(cell[i]-'A'+1)
			i++
		}
		if i == 0 || i >= len(cell) {
			return 0, 0, false
		}
		n, err := strconv.Atoi(cell[i:])
		if err != nil || n < 1 {
			return 0, 0, false
		}
		return col - 1, n - 1, true
	}
	sc, sr, ok1 := parse(parts[0])
	ec, er, ok2 := parse(parts[1])
	if !ok1 || !ok2 || ec < sc || er < sr {
		return 0, 0, 0, 0, false
	}
	return sc, sr, ec, er, true
}

func (f *fakeWeCom) endpoint(w http.ResponseWriter, endpoint string, payload map[string]any) {
	switch endpoint {
	case "space_info":
		if payload["spaceid"] != testSpaceID {
			writeJSON(w, map[string]any{"errcode": 60001, "errmsg": "space not found"})
			return
		}
		writeJSON(w, map[string]any{"errcode": 0, "errmsg": "ok", "space_info": map[string]any{
			"spaceid": testSpaceID, "space_name": f.space,
		}})
	case "file_list":
		father, _ := payload["fatherid"].(string)
		start, _ := payload["start"].(float64)
		limit, _ := payload["limit"].(float64)
		if limit <= 0 || int(limit) > f.pageLen {
			limit = float64(f.pageLen)
		}
		var children []string
		for _, id := range f.order {
			if f.entries[id].fatherID == father {
				children = append(children, id)
			}
		}
		sort.Strings(children)
		from := int(start)
		to := from + int(limit)
		hasMore := to < len(children)
		if to > len(children) {
			to = len(children)
		}
		var items []map[string]any
		for _, id := range children[from:to] {
			e := f.entries[id]
			size := int64(len(e.body))
			items = append(items, map[string]any{
				"fileid": id, "file_name": e.name, "spaceid": testSpaceID, "fatherid": e.fatherID,
				"file_size": size, "ctime": e.mtime - 10, "mtime": e.mtime,
				"file_type": e.fileType, "file_status": e.deleted,
				"sha": "sha-" + strconv.Itoa(int(e.mtime)), "url": "",
			})
		}
		body := map[string]any{
			"errcode": 0, "errmsg": "ok", "has_more": hasMore, "next_start": to,
			"file_list": map[string]any{"item": items},
		}
		if f.omitEmpty && !hasMore && len(items) == 0 {
			delete(body, "file_list")
		}
		writeJSON(w, body)
	case "file_download":
		id, _ := payload["fileid"].(string)
		e, ok := f.entries[id]
		if !ok || e.fileType != fileTypeFile {
			writeJSON(w, map[string]any{"errcode": 60002, "errmsg": "file not found"})
			return
		}
		writeJSON(w, map[string]any{
			"errcode": 0, "errmsg": "ok",
			"download_url": f.server.URL + "/download/" + id,
			"cookie_name":  "wedrive_session", "cookie_value": "abc",
		})
	default:
		writeJSON(w, map[string]any{"errcode": 404, "errmsg": "unknown endpoint"})
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// memHandler collects emitted items and cursors.
type memHandler struct {
	items     []types.FetchedItem
	cursors   []*types.SyncCursor
	unchanged int
	failIDs   map[string]bool
}

func (h *memHandler) Emit(_ context.Context, item types.FetchedItem) error {
	if h.failIDs[item.ExternalID] {
		return fmt.Errorf("%w: ingest", datasource.ErrItemIngestFailed)
	}
	h.items = append(h.items, item)
	return nil
}

func (h *memHandler) Checkpoint(_ context.Context, cursor *types.SyncCursor) error {
	h.cursors = append(h.cursors, cursor)
	return nil
}

func (h *memHandler) RecordUnchanged() { h.unchanged++ }

func itemsByExternalID(items []types.FetchedItem) map[string]types.FetchedItem {
	out := make(map[string]types.FetchedItem, len(items))
	for _, item := range items {
		out[item.ExternalID] = item
	}
	return out
}

func TestSyncFullThenIncrementalAndDeletion(t *testing.T) {
	f := newFakeWeCom(t)
	f.add("folder-1", fakeEntry{fileType: fileTypeFolder, name: "资料", fatherID: testSpaceID})
	f.add("file-1", fakeEntry{fileType: fileTypeFile, name: "readme.md", fatherID: testSpaceID, body: "# hello"})
	f.add("file-2", fakeEntry{fileType: fileTypeFile, name: "notes.md", fatherID: "folder-1", body: "notes"})
	f.add("file-3", fakeEntry{fileType: fileTypeFile, name: "archive.exe", fatherID: "folder-1", body: "MZ"})
	f.add("doc-1", fakeEntry{fileType: fileTypeWeDoc, name: "微文档", fatherID: "folder-1"})
	f.add("gone", fakeEntry{fileType: fileTypeFile, name: "gone.md", fatherID: testSpaceID, body: "bye", deleted: fileStatusDeleted})

	c := NewConnector()
	cfg := f.config(testSpaceID)

	h := &memHandler{}
	cursor, err := c.FetchStream(t.Context(), cfg, nil, h)
	if err != nil {
		t.Fatalf("first sync: %v", err)
	}
	got := itemsByExternalID(h.items)
	if len(got) != 2 {
		t.Fatalf("want 2 supported files, got %d: %v", len(got), keys(got))
	}
	item, ok := got["wecom:space-1:file-2"]
	if !ok || string(item.Content) != "notes" {
		t.Fatalf("nested file missing: %+v", got)
	}
	if item.FileName != "测试空间/资料/notes.md" {
		t.Fatalf("file name = %q", item.FileName)
	}
	if item.Metadata["channel"] != types.ChannelWecomDrive || item.Metadata["wecom_file_id"] != "file-2" {
		t.Fatalf("metadata = %+v", item.Metadata)
	}
	if _, ok := got["wecom:space-1:file-3"]; ok {
		t.Fatalf("unsupported extension must be skipped: %v", keys(got))
	}
	if len(h.cursors) == 0 {
		t.Fatal("expected at least one checkpoint")
	}

	// Second run: nothing changed, nothing re-downloaded.
	before := f.downloads
	h2 := &memHandler{}
	cursor2, err := c.FetchStream(t.Context(), cfg, cursor, h2)
	if err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if len(h2.items) != 0 || h2.unchanged != 2 {
		t.Fatalf("incremental run: items=%d unchanged=%d", len(h2.items), h2.unchanged)
	}
	if f.downloads != before {
		t.Fatalf("unchanged files must not be re-downloaded: %d", f.downloads-before)
	}

	// Delete one file and change the other: one deletion, one update.
	f.remove("file-2")
	f.add("file-1", fakeEntry{fileType: fileTypeFile, name: "readme.md", fatherID: testSpaceID, body: "# hello v2", mtime: 1800000000})
	h3 := &memHandler{}
	_, err = c.FetchStream(t.Context(), cfg, cursor2, h3)
	if err != nil {
		t.Fatalf("third sync: %v", err)
	}
	got = itemsByExternalID(h3.items)
	if del, ok := got["wecom:space-1:file-2"]; !ok || !del.IsDeleted {
		t.Fatalf("expected deletion of file-2: %v", got)
	}
	if upd, ok := got["wecom:space-1:file-1"]; !ok || string(upd.Content) != "# hello v2" {
		t.Fatalf("expected update of file-1: %v", got)
	}
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func TestListResourcesLazyTree(t *testing.T) {
	f := newFakeWeCom(t)
	f.add("folder-1", fakeEntry{fileType: fileTypeFolder, name: "资料", fatherID: testSpaceID})
	f.add("folder-2", fakeEntry{fileType: fileTypeFolder, name: "空", fatherID: "folder-1"})
	f.add("file-1", fakeEntry{fileType: fileTypeFile, name: "a.pdf", fatherID: "folder-1", body: "pdf"})
	f.add("file-2", fakeEntry{fileType: fileTypeFile, name: "b.exe", fatherID: "folder-1", body: "exe"})
	f.add("doc-1", fakeEntry{fileType: fileTypeWeSheet, name: "表", fatherID: "folder-1"})
	cfg := f.config(testSpaceID)
	c := NewConnector()

	roots, err := c.ListResources(t.Context(), cfg, "")
	if err != nil || len(roots) != 1 || roots[0].ExternalID != testSpaceID || !roots[0].HasChildren {
		t.Fatalf("roots = %+v, %v", roots, err)
	}
	children, err := c.ListResources(t.Context(), cfg, testSpaceID)
	if err != nil || len(children) != 1 || children[0].Name != "资料" || !children[0].HasChildren {
		t.Fatalf("children = %+v, %v", children, err)
	}
	sub, err := c.ListResources(t.Context(), cfg, resourceID(testSpaceID, []string{"folder-1"}))
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(sub))
	for _, r := range sub {
		names = append(names, r.Name)
	}
	if strings.Join(names, ",") != "a.pdf,空" {
		t.Fatalf("sub = %v", names)
	}

	ancestors, err := c.ResolveResourceAncestors(t.Context(), cfg,
		[]string{resourceID(testSpaceID, []string{"folder-1", "folder-2"})})
	if err != nil || strings.Join(ancestors, "|") != testSpaceID+"|"+resourceID(testSpaceID, []string{"folder-1"}) {
		t.Fatalf("ancestors = %v, %v", ancestors, err)
	}
}

func TestValidateAndCredentialErrors(t *testing.T) {
	f := newFakeWeCom(t)
	c := NewConnector()
	cfg := f.config(testSpaceID)
	cfg.ResourceIDs = nil
	if err := c.ValidateCredentials(t.Context(), cfg); err != nil {
		t.Fatalf("validate credentials: %v", err)
	}
	cfg.ResourceIDs = []string{testSpaceID}
	if err := c.Validate(t.Context(), cfg); err != nil {
		t.Fatalf("validate: %v", err)
	}

	f.deny = true
	if err := c.Validate(t.Context(), cfg); !errors.Is(err, datasource.ErrInvalidCredentials) {
		t.Fatalf("deny: %v", err)
	}
	f.deny = false
	f.apiFail = "space_info"
	if err := c.Validate(t.Context(), cfg); !errors.Is(err, datasource.ErrInvalidCredentials) {
		t.Fatalf("api unauthorized: %v", err)
	}

	bad := f.config("")
	bad.Credentials = map[string]any{"corp_id": "", "corp_secret": "x"}
	if err := c.Validate(t.Context(), bad); !errors.Is(err, datasource.ErrInvalidConfig) {
		t.Fatalf("missing corp id: %v", err)
	}
	if _, err := c.FetchStream(t.Context(), f.config(), nil, &memHandler{}); !errors.Is(err, datasource.ErrInvalidConfig) {
		t.Fatalf("missing space: %v", err)
	}
}

func TestItemFailureIsIsolated(t *testing.T) {
	f := newFakeWeCom(t)
	f.add("file-1", fakeEntry{fileType: fileTypeFile, name: "a.md", fatherID: testSpaceID, body: "a"})
	f.add("file-2", fakeEntry{fileType: fileTypeFile, name: "b.md", fatherID: testSpaceID, body: "b"})
	c := NewConnector()
	cfg := f.config(testSpaceID)
	h := &memHandler{failIDs: map[string]bool{"wecom:space-1:file-1": true}}
	cursor, err := c.FetchStream(t.Context(), cfg, nil, h)
	if err != nil {
		t.Fatalf("isolated failure should not abort: %v", err)
	}
	got := itemsByExternalID(h.items)
	if _, ok := got["wecom:space-1:file-2"]; !ok {
		t.Fatalf("healthy file must still sync: %v", keys(got))
	}
	// The failed file is retried next run.
	h2 := &memHandler{}
	if _, err := c.FetchStream(t.Context(), cfg, cursor, h2); err != nil {
		t.Fatal(err)
	}
	if _, ok := itemsByExternalID(h2.items)["wecom:space-1:file-1"]; !ok {
		t.Fatal("failed file must be retried")
	}
}

func TestPaginationAndFolderSelection(t *testing.T) {
	f := newFakeWeCom(t)
	f.pageLen = 2
	f.add("folder-1", fakeEntry{fileType: fileTypeFolder, name: "d", fatherID: testSpaceID})
	for i := 0; i < 5; i++ {
		f.add(fmt.Sprintf("file-%d", i), fakeEntry{
			fileType: fileTypeFile, name: fmt.Sprintf("f%d.md", i), fatherID: "folder-1",
			body: strings.Repeat("x", i+1),
		})
	}
	c := NewConnector()
	// Selecting the folder alone must sync it and all descendants.
	h := &memHandler{}
	if _, err := c.FetchStream(t.Context(), f.config(resourceID(testSpaceID, []string{"folder-1"})), nil, h); err != nil {
		t.Fatal(err)
	}
	if len(h.items) != 5 {
		t.Fatalf("paginated folder selection synced %d of 5", len(h.items))
	}
	for _, item := range h.items {
		if !strings.HasPrefix(item.FileName, "测试空间/d/") {
			t.Fatalf("unexpected file name %q", item.FileName)
		}
	}
}

func TestFileListOmitsEmptyFinalPage(t *testing.T) {
	f := newFakeWeCom(t)
	f.omitEmpty = true
	f.add("folder-1", fakeEntry{fileType: fileTypeFolder, name: "d", fatherID: testSpaceID})
	f.add("file-1", fakeEntry{
		fileType: fileTypeFile, name: "f.md", fatherID: "folder-1",
		body: "hello",
	})
	c := NewConnector()
	// Selecting the space root walks the root and the folder; both final pages
	// come back without a file_list object.
	if _, err := c.FetchStream(t.Context(), f.config(testSpaceID), nil, &memHandler{}); err != nil {
		t.Fatalf("empty final page must be accepted: %v", err)
	}
	if _, err := c.ListResources(t.Context(), f.config(testSpaceID), ""); err != nil {
		t.Fatalf("root resource listing must accept empty final page: %v", err)
	}
}

func TestWeDocDocumentSyncWithDocIDBinding(t *testing.T) {
	f := newFakeWeCom(t)
	f.add("folder-1", fakeEntry{fileType: fileTypeFolder, name: "2026", fatherID: testSpaceID})
	f.add("doc-1", fakeEntry{fileType: fileTypeWeDoc, name: "方案", fatherID: "folder-1"})
	f.add("doc-unbound", fakeEntry{fileType: fileTypeWeDoc, name: "无绑定", fatherID: "folder-1"})
	f.add("slides-1", fakeEntry{fileType: fileTypeWeSlides, name: "幻灯片", fatherID: "folder-1"})
	f.add("doc-bad", fakeEntry{fileType: fileTypeWeDoc, name: "无权文档", fatherID: "folder-1"})

	bold := true
	f.docNodes["docid-doc-1"] = wedocNode{Type: "Document", Children: []wedocNode{{
		Type: "MainStory", Children: []wedocNode{{
			Type: "Section", Children: []wedocNode{
				{Type: "Paragraph", Children: []wedocNode{
					{Type: "Text", Text: "标题"},
					{Type: "Text", Text: " 加粗", Property: wedocProp{Run: &wedocRunProp{Bold: bold}}},
				}},
				{Type: "Paragraph", Children: []wedocNode{{Type: "Text", Text: "第二段"}}},
				{Type: "Table", Children: []wedocNode{
					{Type: "TableRow", Property: wedocProp{TableRow: &wedocTableRowProp{IsHeader: true}},
						Children: []wedocNode{
							{Type: "TableCell", Children: []wedocNode{{Type: "Paragraph", Children: []wedocNode{{Type: "Text", Text: "列A"}}}}},
							{Type: "TableCell", Children: []wedocNode{{Type: "Paragraph", Children: []wedocNode{{Type: "Text", Text: "列B"}}}}},
						}},
					{Type: "TableRow", Children: []wedocNode{
						{Type: "TableCell", Children: []wedocNode{{Type: "Paragraph", Children: []wedocNode{{Type: "Text", Text: "1"}}}}},
						{Type: "TableCell", Children: []wedocNode{{Type: "Paragraph", Children: []wedocNode{{Type: "Text", Text: "2"}}}}},
					}},
				}},
			},
		}},
	}}}
	bindings := map[string]string{
		"doc-1":   "docid-doc-1",
		"doc-bad": "docid-bad", // not registered in the fake -> 301085
	}
	cfg := f.configWithDocs(bindings, testSpaceID)

	// Without a docid binding only the bound doc, including the selector.
	c := NewConnector()
	sub, err := c.ListResources(t.Context(), cfg, resourceID(testSpaceID, []string{"folder-1"}))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, r := range sub {
		names = append(names, r.Name+":"+r.Type)
	}
	if strings.Join(names, ",") != "方案:wedoc,无权文档:wedoc" {
		// doc-bad is bound so it is selectable; doc-unbound and slides are not.
		t.Fatalf("unexpected resources: %v", names)
	}

	h := &memHandler{}
	cursor, err := c.FetchStream(t.Context(), cfg, nil, h)
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	got := itemsByExternalID(h.items)
	item, ok := got["wecom:space-1:doc-1"]
	if !ok {
		t.Fatalf("doc-1 not synced: %v", keys(got))
	}
	if item.FileName != "测试空间/2026/方案.md" {
		t.Fatalf("file name = %q", item.FileName)
	}
	if item.Metadata["source_type"] != "wecom_wedoc" || item.Metadata["wecom_docid"] != "docid-doc-1" {
		t.Fatalf("metadata = %+v", item.Metadata)
	}
	content := string(item.Content)
	for _, want := range []string{"**加粗**", "第二段", "| 列A | 列B |", "| --- | --- |", "| 1 | 2 |"} {
		if !strings.Contains(content, want) {
			t.Fatalf("content missing %q:\n%s", want, content)
		}
	}
	if _, ok := got["wecom:space-1:doc-unbound"]; ok {
		t.Fatal("doc without docid binding must be skipped")
	}
	if _, ok := got["wecom:space-1:slides-1"]; ok {
		t.Fatal("slides must be skipped")
	}
	errItem, ok := got["wecom:space-1:doc-bad"]
	if !ok {
		t.Fatalf("invalid docid should be reported as an error item: %v", keys(got))
	}
	if errItem.Metadata["error_reason_code"] != reasonWeDocPermission {
		t.Fatalf("error code = %q", errItem.Metadata["error_reason_code"])
	}

	// Unchanged WeDoc is not refetched on the next incremental run.
	h2 := &memHandler{}
	if _, err := c.FetchStream(t.Context(), cfg, cursor, h2); err != nil {
		t.Fatal(err)
	}
	if len(h2.items) != 1 || h2.items[0].ExternalID != "wecom:space-1:doc-bad" {
		t.Fatalf("incremental run should only retry the failed doc: %+v", h2.items)
	}
	if h2.unchanged != 1 {
		t.Fatalf("unchanged = %d, want 1", h2.unchanged)
	}

	// Deleting the bound WeDoc emits a deletion on the next run.
	f.remove("doc-1")
	f.entries["doc-bad"] = fakeEntry{fileType: fileTypeWeDoc, name: "无权文档", fatherID: "folder-1", deleted: fileStatusDeleted}
	h3 := &memHandler{}
	if _, err := c.FetchStream(t.Context(), cfg, cursor, h3); err != nil {
		t.Fatal(err)
	}
	got3 := itemsByExternalID(h3.items)
	if del, ok := got3["wecom:space-1:doc-1"]; !ok || !del.IsDeleted {
		t.Fatalf("expected deletion of doc-1: %v", keys(got3))
	}
}

func TestWeDocSpreadsheetTiledAndFormAnswers(t *testing.T) {
	f := newFakeWeCom(t)
	f.add("sheet-1", fakeEntry{fileType: fileTypeWeSheet, name: "台账", fatherID: testSpaceID})
	f.add("form-1", fakeEntry{fileType: fileTypeWeForm, name: "报名表", fatherID: testSpaceID})

	// Build a sheet above the 1000-row tile limit to exercise range tiling.
	rows := make([][]string, 0, 1005)
	for i := 0; i < 1005; i++ {
		rows = append(rows, []string{strconv.Itoa(i), "值-" + strconv.Itoa(i)})
	}
	f.sheets["docid-sheet-1"] = []fakeSheet{{SheetID: "S1", Title: "第一页", Rows: rows}}
	f.forms["docid-form-1"] = fakeForm{
		FormID: "docid-form-1", Title: "报名表", Desc: "请填写",
		Questions: []formQuestion{
			{QuestionID: 1, Title: "姓名", Pos: 1, ReplyType: 1, MustReply: true},
			{QuestionID: 2, Title: "城市", Pos: 2, ReplyType: 2, OptionItem: []formOption{{Key: 1, Value: "北京"}, {Key: 2, Value: "上海"}}},
		},
		RepeatedID: []string{"rep-1"},
		Answers: []formAnswer{{
			AnswerID: 10, UserName: "张三", Ctime: 1700000000, AnswerStatus: 1,
			Reply: struct {
				Items []formAnswerItem `json:"items"`
			}{Items: []formAnswerItem{
				{QuestionID: 1, TextReply: "张三"},
				{QuestionID: 2, OptionReply: []int{2}},
			}},
		}},
	}
	cfg := f.configWithDocs(map[string]string{"sheet-1": "docid-sheet-1", "form-1": "docid-form-1"}, testSpaceID)
	h := &memHandler{}
	if _, err := NewConnector().FetchStream(t.Context(), cfg, nil, h); err != nil {
		t.Fatalf("sync: %v", err)
	}
	got := itemsByExternalID(h.items)
	sheet, ok := got["wecom:space-1:sheet-1"]
	if !ok {
		t.Fatalf("sheet not synced: %v", keys(got))
	}
	content := string(sheet.Content)
	if !strings.Contains(content, "## 第一页") || !strings.Contains(content, "| 1004 | 值-1004 |") {
		t.Fatalf("sheet content incomplete: %.200s", content)
	}
	if len(f.rangeCalls) < 2 {
		t.Fatalf("expected tiled range calls, got %d: %v", len(f.rangeCalls), f.rangeCalls)
	}
	if sheet.FileName != "测试空间/台账.md" {
		t.Fatalf("sheet file name = %q", sheet.FileName)
	}
	form, ok := got["wecom:space-1:form-1"]
	if !ok {
		t.Fatalf("form not synced: %v", keys(got))
	}
	formContent := string(form.Content)
	for _, want := range []string{"报名表", "姓名", "上海", "张三", time.Unix(1700000000, 0).Format("2006-01-02 15:04:05")} {
		if !strings.Contains(formContent, want) {
			t.Fatalf("form content missing %q:\n%s", want, formContent)
		}
	}
	if f.answerCalls != 1 {
		t.Fatalf("answer calls = %d, want 1", f.answerCalls)
	}
}

func TestWeDocBindingsValidation(t *testing.T) {
	cases := []struct {
		name    string
		value   any
		wantErr bool
		want    map[string]string
	}{
		{name: "map", value: map[string]any{"f1": "d1", "f2": "d2"}, want: map[string]string{"f1": "d1", "f2": "d2"}},
		{name: "list", value: []any{"f1:d1", "f2=d2"}, want: map[string]string{"f1": "d1", "f2": "d2"}},
		{name: "text", value: "f1:d1\nf2:d2", want: map[string]string{"f1": "d1", "f2": "d2"}},
		{name: "missing pair", value: "bare-docid", wantErr: true},
		{name: "conflict", value: "f1:d1\nf1:d2", wantErr: true},
	}
	for _, tc := range cases {
		ds := &types.DataSourceConfig{Settings: map[string]any{"doc_ids": tc.value}}
		got, err := docIDBindings(ds)
		if tc.wantErr {
			if !errors.Is(err, datasource.ErrInvalidConfig) {
				t.Fatalf("%s: err = %v, want ErrInvalidConfig", tc.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		for k, v := range tc.want {
			if got[k] != v {
				t.Fatalf("%s: %v = %q, want %q", tc.name, got, got[k], v)
			}
		}
	}
}
