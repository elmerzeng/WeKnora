package wecom

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/datasource"
	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/utils"
)

// checkpointEvery bounds how many cursor mutations may be lost on a crash.
const checkpointEvery = 50

// maxTraversalFolders bounds one run's folder walk so a cyclic listing cannot
// loop forever.
const maxTraversalFolders = 200000

// syncRun holds the state of one FetchStream / FetchFullStream execution.
type syncRun struct {
	ctx    context.Context
	client *client
	h      datasource.StreamHandler
	// spaceID is the parsed root selection; the cursor may learn it later, so
	// listings read it from here rather than from the cursor.
	spaceID string
	cur     cursor
	// spaceName is frozen in the cursor on the first run so folder names stay
	// stable when the space is renamed.
	spaceName string
	limit     int64
	// docIDs maps a WeDrive fileid to the WeDoc docid supplied in
	// settings.doc_ids; WeCom returns a docid only when a document is created.
	docIDs map[string]string
	// seen records every supported file listed this run; anything known to
	// the cursor but not seen is a deletion candidate.
	seen    map[string]bool
	visited map[string]bool
	unsaved int
}

// selection is one parsed resource id: the root space plus an optional chain of
// folder ids below it.
type selection struct {
	spaceID   string
	folderIDs []string
}

func (c *Connector) runSync(
	ctx context.Context, ds *types.DataSourceConfig, old *types.SyncCursor,
	h datasource.StreamHandler, forceFull bool,
) (*types.SyncCursor, error) {
	cfg, err := parseConfig(ds)
	if err != nil {
		return nil, err
	}
	spaceID, err := rootSpaceID(ds)
	if err != nil {
		return nil, err
	}
	sels, err := collapseSelections(ds.ResourceIDs, spaceID)
	if err != nil {
		return nil, err
	}
	cur, changed, err := prepareCursor(old, spaceID, forceFull)
	if err != nil {
		return nil, err
	}
	docIDs, err := docIDBindings(ds)
	if err != nil {
		return nil, err
	}
	r := &syncRun{
		ctx: ctx, client: newClient(cfg), h: h, spaceID: spaceID, cur: cur,
		docIDs: docIDs, seen: make(map[string]bool), visited: make(map[string]bool),
	}
	if changed {
		r.unsaved++
	}

	// Nothing has been fetched yet, so failures here return without saving: a
	// cursor must not bind to a space that was never confirmed to exist.
	space, err := r.client.space(ctx, spaceID)
	if err != nil {
		return nil, r.canceledOr(credentialError(err))
	}
	if r.cur.SpaceName == "" {
		name := strings.TrimSpace(space.SpaceName)
		if name == "" {
			name = spaceID
		}
		r.cur.SpaceName = name
		r.unsaved++
	}
	r.spaceName = r.cur.SpaceName
	r.limit = utils.GetMaxFileSize()

	for _, sel := range sels {
		if err := r.scanSelection(sel); err != nil {
			return nil, err
		}
	}
	if err := r.reconcile(); err != nil {
		return nil, err
	}
	logger.Infof(ctx, "[WeCom] sync finished: %d files in scope, %d tracked", len(r.seen), len(r.cur.Files))
	return r.cur.toSyncCursor(), nil
}

// collapseSelections parses the selected resource ids, requires one space and
// drops every selection covered by another (a folder selection covers any
// descendant selection). The empty selection defaults to the space root. A
// resource id without a space prefix is treated as a folder chain in the data
// source's own space.
func collapseSelections(ids []string, spaceID string) ([]selection, error) {
	selected := make([]selection, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		parsedSpace, folders, err := parseResourceID(id)
		if err != nil {
			return nil, err
		}
		if parsedSpace != spaceID {
			return nil, fmt.Errorf("%w: wecom selections must belong to space %s",
				datasource.ErrInvalidConfig, spaceID)
		}
		selected = append(selected, selection{spaceID: spaceID, folderIDs: folders})
	}
	if len(selected) == 0 {
		selected = append(selected, selection{spaceID: spaceID})
	}
	// Sort by depth so a shallower selection is always seen first, then drop
	// any selection that a shallower prefix already covers.
	sort.SliceStable(selected, func(i, j int) bool {
		if len(selected[i].folderIDs) != len(selected[j].folderIDs) {
			return len(selected[i].folderIDs) < len(selected[j].folderIDs)
		}
		return strings.Join(selected[i].folderIDs, ":") < strings.Join(selected[j].folderIDs, ":")
	})
	out := make([]selection, 0, len(selected))
	for _, sel := range selected {
		covered := false
		for _, kept := range out {
			if hasFolderPrefix(sel.folderIDs, kept.folderIDs) {
				covered = true
				break
			}
		}
		if !covered {
			out = append(out, sel)
		}
	}
	return out, nil
}

// hasFolderPrefix reports whether prefix is the same as, or an ancestor of,
// chain.
func hasFolderPrefix(chain, prefix []string) bool {
	if len(prefix) > len(chain) {
		return false
	}
	for i := range prefix {
		if chain[i] != prefix[i] {
			return false
		}
	}
	return true
}

// canceledOr reports cancellation as ErrSyncCanceled and passes other errors
// through unchanged.
func (r *syncRun) canceledOr(err error) error {
	if cause := r.ctx.Err(); cause != nil {
		return errors.Join(datasource.ErrSyncCanceled, cause)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errors.Join(datasource.ErrSyncCanceled, err)
	}
	return err
}

func (r *syncRun) canceled() error {
	if cause := r.ctx.Err(); cause != nil {
		return errors.Join(datasource.ErrSyncCanceled, cause)
	}
	return nil
}

// abort saves unsaved progress while the context is still valid, then
// returns the source error.
func (r *syncRun) abort(err error) error {
	if canceled := r.canceledOr(err); canceled != err {
		return canceled
	}
	if errors.Is(err, errRetryAfterTooLong) {
		return err
	}
	if r.unsaved > 0 {
		if checkpointErr := r.checkpoint(); checkpointErr != nil {
			return errors.Join(err, checkpointErr)
		}
	}
	return err
}

func (r *syncRun) checkpoint() error {
	if err := r.canceled(); err != nil {
		return err
	}
	if err := r.h.Checkpoint(r.ctx, r.cur.toSyncCursor()); err != nil {
		return err
	}
	r.unsaved = 0
	return nil
}

func (r *syncRun) mutated() error {
	r.unsaved++
	if r.unsaved >= checkpointEvery {
		return r.checkpoint()
	}
	return nil
}

func (r *syncRun) emit(item types.FetchedItem) error {
	if err := r.canceled(); err != nil {
		return err
	}
	if err := r.h.Emit(r.ctx, item); err != nil {
		return r.canceledOr(err)
	}
	return nil
}

func (r *syncRun) listFiles(fatherID string) ([]wecomEntry, error) {
	if err := r.canceled(); err != nil {
		return nil, err
	}
	entries, err := r.client.listFiles(r.ctx, r.spaceID, fatherID)
	if err != nil {
		return nil, r.canceledOr(err)
	}
	return entries, nil
}

// scanSelection resolves one selection against the live tree: a folder is
// traversed, a single file is synced alone. The chain of folders between the
// space root and the selection is walked so every emitted file carries its full
// source path.
func (r *syncRun) scanSelection(sel selection) error {
	parentID := sel.spaceID
	folders := []string{}
	var target *wecomEntry
	for _, folderID := range sel.folderIDs {
		entries, err := r.listFiles(parentID)
		if err != nil {
			return r.abort(mapListError(err, parentID))
		}
		if err := validateListing(entries); err != nil {
			return r.abort(err)
		}
		var found *wecomEntry
		for i := range entries {
			if entries[i].FileID == folderID && !entries[i].isDeleted() {
				found = &entries[i]
				break
			}
		}
		if found == nil {
			return r.abort(fmt.Errorf("%w: WeCom resource %s", datasource.ErrResourceNotFound, folderID))
		}
		if len(folders) == len(sel.folderIDs)-1 {
			// The selected node itself is last: a folder starts its own path
			// segment, a file does not.
			target = found
			if found.isFolder() {
				folders = appendFolder(folders, found.FileName)
			}
			break
		}
		if !found.isFolder() {
			return r.abort(fmt.Errorf("%w: WeCom resource %s is inside a file",
				datasource.ErrResourceNotFound, folderID))
		}
		folders = appendFolder(folders, found.FileName)
		parentID = folderID
	}
	if target == nil {
		// The empty selection is the space root.
		return r.walkFolder(sel.spaceID, folders)
	}
	switch {
	case target.isFolder():
		return r.walkFolder(target.FileID, folders)
	case target.isFile():
		if !utils.IsSupportedImportExtension(fileExtension(target.FileName)) {
			return nil
		}
		return r.syncFile(*target, folders)
	case target.isWeDoc():
		return r.syncSelectedWeDoc(*target, folders)
	default:
		return nil
	}
}

// walkFolder traverses folderID depth-first with an explicit stack. Names of
// ancestor folders are carried so every file lands under its source path.
func (r *syncRun) walkFolder(folderID string, ancestorFolders []string) error {
	type frame struct {
		id      string
		folders []string
	}
	stack := []frame{{id: folderID, folders: ancestorFolders}}
	for len(stack) > 0 {
		if err := r.canceled(); err != nil {
			return err
		}
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if r.visited[cur.id] {
			continue
		}
		r.visited[cur.id] = true
		if len(r.visited) > maxTraversalFolders {
			return r.abort(fmt.Errorf("%w: WeCom folder tree exceeds %d folders",
				datasource.ErrFetchFailed, maxTraversalFolders))
		}

		entries, err := r.listFiles(cur.id)
		if err != nil {
			if statusOf(err) == http.StatusNotFound {
				return r.abort(fmt.Errorf("%w: WeCom folder %s disappeared during the scan",
					datasource.ErrFetchFailed, cur.id))
			}
			return r.abort(mapListError(err, cur.id))
		}
		if err := validateListing(entries); err != nil {
			return r.abort(err)
		}
		sort.SliceStable(entries, func(i, j int) bool {
			if entries[i].FileName != entries[j].FileName {
				return entries[i].FileName < entries[j].FileName
			}
			return entries[i].FileID < entries[j].FileID
		})

		for _, e := range entries {
			if e.isDeleted() {
				continue
			}
			switch {
			case e.isFile():
				if utils.IsSupportedImportExtension(fileExtension(e.FileName)) {
					if err := r.syncFile(e, cur.folders); err != nil {
						return err
					}
				}
			case e.isFolder():
				stack = append(stack, frame{
					id:      e.FileID,
					folders: appendFolder(cur.folders, e.FileName),
				})
			case e.isWeDoc():
				if err := r.syncSelectedWeDoc(e, cur.folders); err != nil {
					return err
				}
			default:
				logger.Infof(r.ctx, "[WeCom] skip unsupported WeDrive entry %s (name=%q type=%d)",
					e.FileID, e.FileName, e.FileType)
			}
		}
	}
	return nil
}

// validateListing rejects entries the traversal cannot trust; a bad listing is
// a directory failure so the run emits no deletions.
func validateListing(entries []wecomEntry) error {
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		bad := e.FileID == "" || seen[e.FileID] ||
			(!e.isFolder() && !e.isFile() && !e.isWeDoc())
		if e.isFolder() || e.isFile() {
			bad = bad || !validEntryName(e.FileName)
		}
		if bad {
			return fmt.Errorf("%w: %w: WeCom directory listing", datasource.ErrFetchFailed, errInvalidResponse)
		}
		seen[e.FileID] = true
	}
	return nil
}

func appendFolder(parent []string, name string) []string {
	folders := make([]string, 0, len(parent)+1)
	folders = append(folders, parent...)
	return append(folders, name)
}

func (r *syncRun) syncSelectedWeDoc(e wecomEntry, folders []string) error {
	if !e.isReadableWeDoc() {
		logger.Infof(r.ctx, "[WeCom] skip native WeDoc %s (name=%q type=%d): %s",
			e.FileID, e.FileName, e.FileType, errorReason(reasonWeDocUnsupported))
		return nil
	}
	docID, ok := r.docIDs[e.FileID]
	if !ok || docID == "" {
		// WeCom only returns a docid when the app creates the document; a
		// member-created WeDoc in the space cannot be read without one.
		logger.Infof(r.ctx, "[WeCom] skip native WeDoc %s (name=%q type=%d): no docid binding in settings.doc_ids",
			e.FileID, e.FileName, e.FileType)
		return nil
	}
	return r.syncWeDoc(e, folders, docID)
}

// syncWeDoc reads a native WeDoc through the WeDoc content APIs and emits it
// as Markdown. The fingerprint is stored only after Emit succeeds.
func (r *syncRun) syncWeDoc(e wecomEntry, folders []string, docID string) error {
	if err := r.canceled(); err != nil {
		return err
	}
	key := externalID(r.spaceID, e.FileID)
	if r.seen[key] {
		return nil
	}
	r.seen[key] = true

	fp := wedocFingerprint(e, docID)
	if previous := r.cur.Files[key]; previous != "" && previous == fp {
		datasource.RecordUnchangedItem(r.h)
		return nil
	}

	body, err := r.fetchWeDoc(e, docID)
	if err != nil {
		if canceled := r.canceledOr(err); canceled != err {
			return canceled
		}
		if credentialErr := credentialError(err); errors.Is(credentialErr, datasource.ErrInvalidCredentials) {
			return r.abort(credentialErr)
		}
		return r.fetchError(key, e, folders, err, wedocReason(err))
	}
	if int64(len(body)) == 0 {
		return r.failFile(key, e, folders, reasonEmptyFile, 0)
	}
	if int64(len(body)) > r.limit {
		return r.failFile(key, e, folders, reasonFileTooLarge, 0)
	}
	if err := r.emit(r.buildWeDocItem(e, folders, docID, body)); err != nil {
		if errors.Is(err, datasource.ErrItemIngestFailed) {
			return r.markFailed(key)
		}
		return err
	}
	r.cur.Files[key] = fp
	return r.mutated()
}

func (r *syncRun) fetchWeDoc(e wecomEntry, docID string) ([]byte, error) {
	var (
		text string
		err  error
	)
	switch e.FileType {
	case fileTypeWeDoc:
		var root wedocNode
		root, err = r.client.documentGet(r.ctx, docID)
		if err == nil {
			text = renderDocument(root)
		}
	case fileTypeWeSheet:
		text, err = r.client.renderSpreadsheet(r.ctx, docID)
	case fileTypeWeForm:
		now := time.Now().Unix()
		since := e.Ctime
		if since <= 0 || since > now {
			since = now - 365*24*3600
		}
		text, err = r.client.renderForm(r.ctx, docID, since, now)
	default:
		return nil, fmt.Errorf("%w: %s: %s", datasource.ErrFetchFailed, reasonWeDocUnsupported, errorReason(reasonWeDocUnsupported))
	}
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(text) == "" {
		return nil, errEmptyFile
	}
	return []byte(text), nil
}

func wedocReason(err error) string {
	var apiErr *apiError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrCode {
		case 301085: // invalid docid
			return reasonWeDocPermission
		case 48001, 48002:
			return reasonTokenRejected
		}
	}
	switch {
	case statusOf(err) == http.StatusForbidden:
		return reasonWeDocPermission
	case statusOf(err) == http.StatusNotFound:
		return reasonNotFound
	case errors.Is(err, errInvalidResponse):
		return reasonInvalidResponse
	case errors.Is(err, errEmptyFile):
		return reasonEmptyFile
	case errors.Is(err, errTooLarge):
		return reasonFileTooLarge
	case errors.Is(err, errSSRFBlocked):
		return reasonSSRFBlocked
	default:
		return reasonFetchFailed
	}
}

func wedocFingerprint(e wecomEntry, docID string) string {
	return fmt.Sprintf("d:%s|m:%d|z:%d", docID, e.Mtime, e.size())
}

func (r *syncRun) buildWeDocItem(e wecomEntry, folders []string, docID string, body []byte) types.FetchedItem {
	name := strings.TrimSpace(e.FileName)
	if name == "" {
		name = e.FileID
	}
	fileName := name
	if !utils.IsSupportedImportExtension(fileExtension(fileName)) {
		fileName += ".md"
	}
	metadata := map[string]string{
		"channel":           types.ChannelWecomDrive,
		"source_type":       "wecom_wedoc",
		"wecom_space_id":    r.spaceID,
		"wecom_space_name":  r.spaceName,
		"wecom_file_id":     e.FileID,
		"wecom_file_type":   strconv.Itoa(e.FileType),
		"wecom_docid":       docID,
		"wecom_mtime":       strconv.FormatInt(e.Mtime, 10),
		"wecom_size":        strconv.FormatInt(e.size(), 10),
		"wecom_father_id":   e.FatherID,
		"wecom_folder_path": strings.Join(folders, "/"),
	}
	if e.URL != "" {
		metadata["source_url"] = e.URL
	}
	return types.FetchedItem{
		ExternalID:       externalID(r.spaceID, e.FileID),
		Title:            r.title(e, folders),
		Content:          body,
		ContentType:      "text/markdown; charset=utf-8",
		FileName:         knowledgeFileName(r.spaceName, folders, fileName),
		URL:              e.URL,
		UpdatedAt:        time.Unix(e.Mtime, 0).UTC(),
		CreatedAt:        time.Unix(e.Ctime, 0).UTC(),
		Metadata:         metadata,
		SourceResourceID: resourceID(r.spaceID, nil),
	}
}

// syncFile downloads and emits one file unless its fingerprint is unchanged.
// The fingerprint is stored only after Emit succeeds.
func (r *syncRun) syncFile(e wecomEntry, folders []string) error {
	if err := r.canceled(); err != nil {
		return err
	}
	key := externalID(r.spaceID, e.FileID)
	if r.seen[key] {
		return nil
	}
	r.seen[key] = true

	fp := fingerprint(e)
	if previous := r.cur.Files[key]; previous != "" && previous == fp {
		datasource.RecordUnchangedItem(r.h)
		return nil
	}
	size := e.size()
	if size > r.limit {
		return r.failFile(key, e, folders, reasonFileTooLarge, 0)
	}

	link, cookie, err := r.client.downloadLink(r.ctx, e.FileID)
	if err != nil {
		return r.fetchError(key, e, folders, err, linkReason(err))
	}
	body, err := r.client.download(r.ctx, link, cookie, size, r.limit)
	if err != nil {
		return r.fetchError(key, e, folders, err, downloadReason(err))
	}
	if err := r.emit(r.buildItem(e, folders, body)); err != nil {
		if errors.Is(err, datasource.ErrItemIngestFailed) {
			return r.markFailed(key)
		}
		return err
	}
	r.cur.Files[key] = fp
	return r.mutated()
}

func linkReason(err error) string {
	switch {
	case statusOf(err) == http.StatusForbidden:
		return reasonPermissionDenied
	case statusOf(err) == http.StatusNotFound:
		return reasonNotFound
	case errors.Is(err, errInvalidResponse):
		return reasonInvalidResponse
	default:
		return reasonFetchFailed
	}
}

func downloadReason(err error) string {
	switch {
	case errors.Is(err, errSSRFBlocked):
		return reasonSSRFBlocked
	case errors.Is(err, errTooLarge):
		return reasonFileTooLarge
	case errors.Is(err, errEmptyFile):
		return reasonEmptyFile
	case errors.Is(err, errSourceChanged):
		return reasonSourceChanged
	default:
		return reasonFetchFailed
	}
}

// fetchError isolates a per-file failure as an error item, except for
// cancellation and an over-long Retry-After, which end the run.
func (r *syncRun) fetchError(key string, e wecomEntry, folders []string, err error, code string) error {
	if canceled := r.canceledOr(err); canceled != err {
		return canceled
	}
	if errors.Is(err, errRetryAfterTooLong) {
		return r.abort(err)
	}
	logger.Warnf(r.ctx, "[WeCom] fetch failed: space=%s file=%s code=%s: %v",
		r.spaceID, e.FileID, code, err)
	return r.failFile(key, e, folders, code, statusOf(err))
}

func (r *syncRun) failFile(key string, e wecomEntry, folders []string, code string, status int) error {
	if err := r.emit(r.errorItem(key, e, folders, code, status)); err != nil {
		return err
	}
	return r.markFailed(key)
}

// markFailed keeps a known file alive with an empty fingerprint so it is
// retried next run and still reconciled if it disappears.
func (r *syncRun) markFailed(key string) error {
	value, known := r.cur.Files[key]
	_, inBaseline := r.cur.FullSyncBaseline[key]
	if (known && value != "") || (!known && inBaseline) {
		r.cur.Files[key] = ""
		return r.mutated()
	}
	return nil
}

// reconcile emits deletions for every known file not seen this run. It only
// runs after every selection enumerated successfully.
func (r *syncRun) reconcile() error {
	if err := r.canceled(); err != nil {
		return err
	}
	missing := make(map[string]bool)
	for key := range r.cur.Files {
		if !r.seen[key] {
			missing[key] = true
		}
	}
	if r.cur.FullSync {
		for key := range r.cur.FullSyncBaseline {
			if !r.seen[key] {
				missing[key] = true
			}
		}
	}
	keys := make([]string, 0, len(missing))
	for key := range missing {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if len(keys) > 0 && r.unsaved > 0 {
		if err := r.checkpoint(); err != nil {
			return err
		}
	}
	for _, key := range keys {
		if err := r.emit(types.FetchedItem{
			ExternalID:       key,
			Title:            key,
			IsDeleted:        true,
			SourceResourceID: resourceID(r.spaceID, nil),
			Metadata:         map[string]string{"channel": types.ChannelWecomDrive},
		}); err != nil {
			return err
		}
		delete(r.cur.Files, key)
		delete(r.cur.FullSyncBaseline, key)
		if err := r.mutated(); err != nil {
			return err
		}
	}
	if r.cur.FullSync {
		r.cur.FullSync = false
		r.cur.FullSyncBaseline = nil
		r.unsaved++
	}
	if r.unsaved > 0 {
		return r.checkpoint()
	}
	return nil
}

func (r *syncRun) title(e wecomEntry, folders []string) string {
	name := strings.TrimSpace(e.FileName)
	if name == "" {
		name = e.FileID
	}
	if len(folders) == 0 {
		return name
	}
	return r.spaceName + "/" + strings.Join(folders, "/") + "/" + name
}

func (r *syncRun) buildItem(e wecomEntry, folders []string, body []byte) types.FetchedItem {
	name := strings.TrimSpace(e.FileName)
	if name == "" {
		name = e.FileID
	}
	metadata := map[string]string{
		"channel":           types.ChannelWecomDrive,
		"source_type":       "wecom_wedrive",
		"wecom_space_id":    r.spaceID,
		"wecom_space_name":  r.spaceName,
		"wecom_file_id":     e.FileID,
		"wecom_file_type":   strconv.Itoa(e.FileType),
		"wecom_mtime":       strconv.FormatInt(e.Mtime, 10),
		"wecom_size":        strconv.FormatInt(e.size(), 10),
		"wecom_sha":         e.Sha,
		"wecom_father_id":   e.FatherID,
		"wecom_folder_path": strings.Join(folders, "/"),
	}
	if e.URL != "" {
		metadata["source_url"] = e.URL
	}
	return types.FetchedItem{
		ExternalID:       externalID(r.spaceID, e.FileID),
		Title:            r.title(e, folders),
		Content:          body,
		ContentType:      http.DetectContentType(body),
		FileName:         knowledgeFileName(r.spaceName, folders, name),
		URL:              e.URL,
		UpdatedAt:        time.Unix(e.Mtime, 0).UTC(),
		CreatedAt:        time.Unix(e.Ctime, 0).UTC(),
		Metadata:         metadata,
		SourceResourceID: resourceID(r.spaceID, nil),
	}
}

// errorItem follows the service contract for failed fetches: no content, a
// stable reason code and English fallback text. The text is fixed so
// credentials and signed links never reach sync logs.
func (r *syncRun) errorItem(key string, e wecomEntry, folders []string, code string, status int) types.FetchedItem {
	item := types.FetchedItem{
		ExternalID:       key,
		Title:            r.title(e, folders),
		SourceResourceID: resourceID(r.spaceID, nil),
	}
	item.Metadata = map[string]string{
		"channel":           types.ChannelWecomDrive,
		"source_type":       "wecom_wedrive",
		"wecom_space_id":    r.spaceID,
		"wecom_file_id":     e.FileID,
		"wecom_folder_path": strings.Join(folders, "/"),
		"error":             errorReason(code),
		"error_reason_code": code,
		"error_reason":      errorReason(code),
	}
	if status > 0 {
		item.Metadata["error_reason_code_value"] = strconv.Itoa(status)
	}
	return item
}

// mapListError classifies a listing failure: 404 means the resource is gone,
// 403 is a permission scoping problem rather than a bad token. Token failures
// propagate unchanged so the run ends with ErrInvalidCredentials.
func mapListError(err error, fatherID string) error {
	var apiErr *apiError
	if errors.As(err, &apiErr) {
		return credentialError(err)
	}
	switch statusOf(err) {
	case http.StatusNotFound:
		return fmt.Errorf("%w: WeCom folder %s", datasource.ErrResourceNotFound, fatherID)
	case http.StatusForbidden:
		return fmt.Errorf("%w: %s: WeCom folder %s", datasource.ErrFetchFailed, reasonPermissionDenied, fatherID)
	default:
		return err
	}
}

// fileExtension returns the lowercase extension (with dot) of a file name.
func fileExtension(name string) string {
	i := strings.LastIndex(name, ".")
	if i < 0 || i == len(name)-1 {
		return ""
	}
	return strings.ToLower(name[i:])
}
