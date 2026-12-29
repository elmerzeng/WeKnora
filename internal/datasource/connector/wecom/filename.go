package wecom

import (
	"fmt"
	"path"
	"strings"
	"unicode"

	"github.com/Tencent/WeKnora/internal/datasource"
)

// resourceID joins a space id and a folder chain. The root is the space id
// alone; a folder below it is "<spaceid>:<fileid>:<fileid>...". IDs are never
// URL-decoded. The space id is opaque (as returned by WeCom) and may not
// contain ":", so the split is unambiguous.
func resourceID(spaceID string, folderIDs []string) string {
	if len(folderIDs) == 0 {
		return spaceID
	}
	return spaceID + ":" + strings.Join(folderIDs, ":")
}

// parseResourceID splits a resource id into the root space id and the folder
// chain below it. The root yields an empty chain.
func parseResourceID(id string) (spaceID string, folders []string, err error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", nil, fmt.Errorf("%w: wecom resource id is empty", datasource.ErrInvalidConfig)
	}
	parts := strings.Split(id, ":")
	spaceID = strings.TrimSpace(parts[0])
	if spaceID == "" {
		return "", nil, fmt.Errorf("%w: wecom resource id must start with a space id", datasource.ErrInvalidConfig)
	}
	for _, folder := range parts[1:] {
		folder = strings.TrimSpace(folder)
		if folder == "" {
			return "", nil, fmt.Errorf("%w: wecom resource id has an empty folder segment", datasource.ErrInvalidConfig)
		}
		folders = append(folders, folder)
	}
	return spaceID, folders, nil
}

// externalID is the durable identity of a file across syncs. A WeDrive fileid
// is stable when the file is moved, so identity is the fileid, namespaced by
// the space to keep two spaces' ids from colliding in one data source's cursor.
func externalID(spaceID, fileID string) string {
	return "wecom:" + spaceID + ":" + fileID
}

// knowledgeFileName maps a WeDrive file to the knowledge base folder convention
// "<space name>/<folder>/.../<file>". Every segment is sanitized on its own;
// depth and length limits are applied by the service.
func knowledgeFileName(spaceName string, folders []string, fileName string) string {
	parts := make([]string, 0, len(folders)+2)
	parts = append(parts, datasource.SanitizeFileName(spaceName))
	for _, folder := range folders {
		parts = append(parts, datasource.SanitizeFileName(folder))
	}
	ext := path.Ext(fileName)
	base := datasource.SanitizeFileName(strings.TrimSuffix(fileName, ext)) + ext
	return strings.Join(append(parts, base), "/")
}

// validEntryName accepts a single non-empty path segment; it is not used as a
// path, but a name that cannot be rendered is treated as a broken listing.
func validEntryName(name string) bool {
	return name != "" && name != "." && name != ".." &&
		!strings.ContainsAny(name, "/\\") && !strings.ContainsFunc(name, unicode.IsControl)
}

// fingerprint identifies a file version. WeDrive lists sha, md5, mtime and
// size; sha is the strongest signal, but chunk-uploaded files may report an
// empty sha, so mtime and size always participate.
func fingerprint(e wecomEntry) string {
	sum := e.Sha
	if sum == "" {
		sum = e.Md5
	}
	return fmt.Sprintf("s:%s|m:%d|z:%d", sum, e.Mtime, e.size())
}
