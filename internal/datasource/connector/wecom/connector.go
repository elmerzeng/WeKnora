package wecom

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/datasource"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/utils"
)

var (
	_ datasource.Connector                     = (*Connector)(nil)
	_ datasource.StreamingConnector            = (*Connector)(nil)
	_ datasource.FullStreamingConnector        = (*Connector)(nil)
	_ datasource.ItemFailureIsolatingConnector = (*Connector)(nil)
)

// Connector is stateless: every data source carries its own corp credentials in
// its encrypted credentials and the root space in its selection.
type Connector struct{}

// NewConnector creates the WeCom connector registered in the container.
func NewConnector() *Connector { return &Connector{} }

// Type returns the connector type key stored on data sources.
func (*Connector) Type() string { return types.ConnectorTypeWeCom }

// IsolatesItemIngestFailures reports that WeCom tracks per-file fingerprints
// independently so one failed item does not block syncing remaining files.
func (*Connector) IsolatesItemIngestFailures() bool { return true }

// Validate checks the credentials locally, mints an access token and, when a
// space is selected, confirms it exists and is reachable.
func (*Connector) Validate(ctx context.Context, ds *types.DataSourceConfig) error {
	cfg, err := parseConfig(ds)
	if err != nil {
		return err
	}
	if _, err := docIDBindings(ds); err != nil {
		return err
	}
	client := newClient(cfg)
	if _, err := client.accessToken(ctx); err != nil {
		return credentialError(err)
	}
	spaceID, err := rootSpaceID(ds)
	if err != nil {
		// A draft without a space is handled by ValidateCredentials before
		// this point; here a missing space is a configuration error.
		return err
	}
	_, err = client.space(ctx, spaceID)
	return credentialError(err)
}

// ValidateCredentials checks that the corp id / secret pair mints a token,
// without requiring a selected space. Draft data sources use it while the
// picker has no resource yet.
func (*Connector) ValidateCredentials(ctx context.Context, ds *types.DataSourceConfig) error {
	cfg, err := parseConfig(ds)
	if err != nil {
		return err
	}
	_, err = newClient(cfg).accessToken(ctx)
	return credentialError(err)
}

// ListResources lazily lists one level:
//   - parentID == ""            -> the space root (from the selection or the
//     space_id credential) as a single expandable resource;
//   - parentID == "<space>"     -> the root's direct children;
//   - parentID == "<space>:<f>" -> that folder's direct children.
//
// Folders, ordinary files with a supported extension, and native WeDocs that
// have a docid binding in settings.doc_ids are offered; other native WeDocs
// are omitted because WeCom returns a docid only when the app creates the
// document.
func (c *Connector) ListResources(
	ctx context.Context, ds *types.DataSourceConfig, parentID string,
) ([]types.Resource, error) {
	cfg, err := parseConfig(ds)
	if err != nil {
		return nil, err
	}
	docIDs, err := docIDBindings(ds)
	if err != nil {
		return nil, err
	}
	client := newClient(cfg)

	if strings.TrimSpace(parentID) == "" {
		spaceID, err := rootSpaceID(ds)
		if err != nil {
			return nil, err
		}
		space, err := client.space(ctx, spaceID)
		if err != nil {
			return nil, credentialError(err)
		}
		// Confirm the root is listable too: a space the app can read metadata
		// for but not list would fail every expansion otherwise.
		if _, err := client.listFiles(ctx, spaceID, spaceID); err != nil {
			return nil, mapListError(err, spaceID)
		}
		name := strings.TrimSpace(space.SpaceName)
		if name == "" {
			name = spaceID
		}
		return []types.Resource{{
			ExternalID:  spaceID,
			Name:        name,
			Type:        "wecom_space",
			HasChildren: true,
			Metadata:    map[string]interface{}{"space_id": spaceID},
		}}, nil
	}

	spaceID, folders, err := parseResourceID(parentID)
	if err != nil {
		return nil, err
	}
	fatherID := spaceID
	if len(folders) > 0 {
		fatherID = folders[len(folders)-1]
	}
	entries, err := client.listFiles(ctx, spaceID, fatherID)
	if err != nil {
		return nil, mapListError(err, fatherID)
	}
	out := make([]types.Resource, 0, len(entries))
	for _, e := range entries {
		if e.isDeleted() || !validEntryName(e.FileName) {
			continue
		}
		var kind string
		switch {
		case e.isFolder():
			kind = "folder"
		case e.isFile():
			if !utils.IsSupportedImportExtension(fileExtension(e.FileName)) {
				continue
			}
			kind = "file"
		case e.isReadableWeDoc():
			if docIDs[e.FileID] == "" {
				continue
			}
			kind = "wedoc"
		default:
			// Slides and unbound WeDocs have no readable content path.
			continue
		}
		out = append(out, types.Resource{
			ExternalID:  resourceID(spaceID, append(folders, e.FileID)),
			Name:        e.FileName,
			Type:        kind,
			ParentID:    parentID,
			HasChildren: e.isFolder(),
			ModifiedAt:  time.Unix(e.Mtime, 0).UTC(),
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].ExternalID < out[j].ExternalID
	})
	return out, nil
}

// ResolveResourceAncestors derives the picker path from the IDs themselves, so
// revealing a saved selection costs no API calls.
func (*Connector) ResolveResourceAncestors(
	_ context.Context, _ *types.DataSourceConfig, ids []string,
) ([]string, error) {
	seen := make(map[string]bool)
	out := make([]string, 0)
	for _, id := range ids {
		spaceID, folders, err := parseResourceID(id)
		if err != nil {
			continue
		}
		chain := []string{spaceID}
		// The selection itself needs no expansion; only the folders above it.
		for i := 0; i < len(folders)-1; i++ {
			chain = append(chain, resourceID(spaceID, folders[:i+1]))
		}
		for _, ancestor := range chain {
			if !seen[ancestor] {
				seen[ancestor] = true
				out = append(out, ancestor)
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

// collector adapts the streaming engine to the collecting Connector methods.
type collector struct{ items []types.FetchedItem }

func (h *collector) Emit(_ context.Context, item types.FetchedItem) error {
	h.items = append(h.items, item)
	return nil
}

func (*collector) Checkpoint(context.Context, *types.SyncCursor) error { return nil }

// FetchAll collects a fresh sync of the given resources without a cursor.
func (c *Connector) FetchAll(
	ctx context.Context, ds *types.DataSourceConfig, resourceIDs []string,
) ([]types.FetchedItem, error) {
	if ds == nil {
		return nil, datasource.ErrInvalidConfig
	}
	dsCopy := *ds
	dsCopy.ResourceIDs = resourceIDs
	items, _, err := c.FetchIncremental(ctx, &dsCopy, nil)
	return items, err
}

// FetchIncremental collects one streaming run into memory.
func (c *Connector) FetchIncremental(
	ctx context.Context, ds *types.DataSourceConfig, old *types.SyncCursor,
) ([]types.FetchedItem, *types.SyncCursor, error) {
	h := &collector{}
	next, err := c.FetchStream(ctx, ds, old, h)
	return h.items, next, err
}

// FetchStream is the production sync path: it walks the selected scope, emits
// changed files as they are downloaded and checkpoints the cursor so an
// interrupted run resumes instead of restarting.
func (c *Connector) FetchStream(
	ctx context.Context, ds *types.DataSourceConfig, old *types.SyncCursor, h datasource.StreamHandler,
) (*types.SyncCursor, error) {
	return c.runSync(ctx, ds, old, h, false)
}

// FetchFullStream re-downloads every file while keeping the old cursor as a
// deletion baseline until the run completes.
func (c *Connector) FetchFullStream(
	ctx context.Context, ds *types.DataSourceConfig, old *types.SyncCursor, h datasource.StreamHandler,
) (*types.SyncCursor, error) {
	return c.runSync(ctx, ds, old, h, true)
}
