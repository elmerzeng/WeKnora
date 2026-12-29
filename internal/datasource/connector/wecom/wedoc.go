package wecom

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/datasource"
	"github.com/Tencent/WeKnora/internal/types"
)

// WeDoc (微文档) API notes:
//
//   - WeCom only issues a docid in the response of the document-creation APIs
//     (create_doc, create_form); file_list/file_info return only fileid and a
//     share URL for file_type 3-6. The connector therefore accepts a manual
//     docid binding in settings.doc_ids ({"<fileid>": "<docid>"} or a list of
//     "<fileid>:<docid>" entries) and never tries to derive a docid from a
//     fileid or URL.
//   - document/get returns a Document node tree. ParagraphProperty has no
//     heading/outline field, so paragraphs are emitted as Markdown text with
//     run-level bold/italic/underline/strikethrough markers only.
//   - spreadsheet ranges are capped at 1000 rows x 200 columns and 10000 cells
//     per request, so sheets are read in tiles.
//   - form answers require repeated_id and an explicit [start_time, end_time]
//     day range; answers are read in batches of at most 100 answer_ids.
const (
	wedocMaxCellsPerRange = 10000
	wedocMaxColsPerRange  = 200
	wedocRowsPerRange     = 1000
	wedocAnswerBatch      = 100
	wedocStatisticLimit   = 10000
	wedocMaxSheetRows     = 100000
	wedocMaxSheets        = 200
	wedocMaxFormAnswers   = 20000
	wedocMaxRepeatedIDs   = 50
	// wedocAnswerWindowSeconds is the widest single get_form_statistic request
	// window; submissions are filtered by day, so a wide range keeps the number
	// of requests small.
	wedocAnswerWindowSeconds = 365 * 24 * 3600
)

// docIDBindings parses settings.doc_ids. Accepted shapes:
//
//	map:   {"<fileid>": "<docid>", ...}
//	list:  ["<fileid>:<docid>", "<fileid>=<docid>", ...]
//	text:  newline/comma separated entries in either form above
func docIDBindings(ds *types.DataSourceConfig) (map[string]string, error) {
	out := make(map[string]string)
	if ds == nil || ds.Settings == nil {
		return out, nil
	}
	raw, ok := ds.Settings["doc_ids"]
	if !ok || raw == nil {
		return out, nil
	}
	add := func(fileID, docID string) error {
		fileID, docID = strings.TrimSpace(fileID), strings.TrimSpace(docID)
		if fileID == "" || docID == "" {
			return fmt.Errorf("%w: doc_ids entries must pair a non-empty fileid and docid", datasource.ErrInvalidConfig)
		}
		if containsSpaceOrControl(docID) || strings.ContainsAny(docID, ":/\\=") {
			return fmt.Errorf("%w: docid for %q must be a single token", datasource.ErrInvalidConfig, fileID)
		}
		if previous, exists := out[fileID]; exists && previous != docID {
			return fmt.Errorf("%w: conflicting docid mappings for file %q", datasource.ErrInvalidConfig, fileID)
		}
		out[fileID] = docID
		return nil
	}
	parseEntry := func(entry string) error {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil
		}
		sep := ":"
		if strings.Contains(entry, "=") && !strings.Contains(entry, ":") {
			sep = "="
		}
		fileID, docID, found := strings.Cut(entry, sep)
		if !found {
			// A bare docid has no fileid to bind to; reject rather than guess.
			return fmt.Errorf("%w: doc_ids entry %q must be fileid:docid", datasource.ErrInvalidConfig, entry)
		}
		return add(fileID, docID)
	}
	switch v := raw.(type) {
	case map[string]interface{}:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			sval, ok := v[k].(string)
			if !ok {
				return nil, fmt.Errorf("%w: doc_ids value for %q must be a string", datasource.ErrInvalidConfig, k)
			}
			if err := add(k, sval); err != nil {
				return nil, err
			}
		}
	case map[string]string:
		for k, sval := range v {
			if err := add(k, sval); err != nil {
				return nil, err
			}
		}
	case []interface{}:
		for _, item := range v {
			sval, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("%w: doc_ids list entries must be strings", datasource.ErrInvalidConfig)
			}
			if err := parseEntry(sval); err != nil {
				return nil, err
			}
		}
	case []string:
		for _, item := range v {
			if err := parseEntry(item); err != nil {
				return nil, err
			}
		}
	case string:
		for _, entry := range strings.FieldsFunc(v, func(r rune) bool {
			return r == '\n' || r == '\r' || r == ',' || r == ';'
		}) {
			if err := parseEntry(entry); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("%w: doc_ids must be an object, list or text", datasource.ErrInvalidConfig)
	}
	return out, nil
}

// ──────────────────────────────────────────────────────────────────────
// Document (doc_type 3) content
// ──────────────────────────────────────────────────────────────────────

type wedocNode struct {
	Type     string      `json:"type"`
	Text     string      `json:"text"`
	Children []wedocNode `json:"children"`
	Property wedocProp   `json:"property"`
}

type wedocProp struct {
	Paragraph *wedocParagraphProp `json:"paragraph_property"`
	Run       *wedocRunProp       `json:"run_property"`
	TableRow  *wedocTableRowProp  `json:"table_row_property"`
}

type wedocParagraphProp struct {
	Number *wedocNumberProp `json:"number_property"`
}

type wedocNumberProp struct {
	NestingLevel int    `json:"nesting_level"`
	NumberID     string `json:"number_id"`
}

type wedocRunProp struct {
	Bold      bool `json:"bold"`
	Italics   bool `json:"italics"`
	Underline bool `json:"underline"`
	Strike    bool `json:"strike"`
}

type wedocTableRowProp struct {
	IsHeader bool `json:"is_header"`
}

type documentResponse struct {
	Version  int       `json:"version"`
	Document wedocNode `json:"document"`
}

func (c *client) documentGet(ctx context.Context, docID string) (wedocNode, error) {
	var out documentResponse
	if err := c.postJSON(ctx, wedocAPI+"document/get", "document/get", map[string]string{"docid": docID}, &out); err != nil {
		return wedocNode{}, err
	}
	if out.Document.Type == "" && out.Document.Text == "" && len(out.Document.Children) == 0 {
		return wedocNode{}, invalidResponse("document/get")
	}
	return out.Document, nil
}

// renderDocument turns a Document node tree into Markdown.
func renderDocument(root wedocNode) string {
	var b strings.Builder
	renderBlock(&b, root)
	return normalizeMarkdown(b.String())
}

func renderBlock(b *strings.Builder, node wedocNode) {
	switch node.Type {
	case "Document", "MainStory", "Section":
		for _, child := range node.Children {
			renderBlock(b, child)
		}
	case "Paragraph":
		writeParagraph(b, node)
	case "Table":
		writeTable(b, node)
	default:
		// Unknown block types still contribute any nested text.
		for _, child := range node.Children {
			renderBlock(b, child)
		}
	}
}

func writeParagraph(b *strings.Builder, node wedocNode) {
	text := strings.TrimRight(renderInline(node.Children, ""), " \t")
	if strings.TrimSpace(text) == "" {
		// Preserve blank paragraphs as paragraph breaks, but do not create
		// runs of empty lines.
		if b.Len() > 0 && !strings.HasSuffix(b.String(), "\n\n") {
			b.WriteString("\n")
		}
		return
	}
	if p := node.Property.Paragraph; p != nil && p.Number != nil && p.Number.NumberID != "" {
		indent := strings.Repeat("  ", max(0, p.Number.NestingLevel))
		text = indent + "- " + strings.ReplaceAll(text, "\n", "\n"+indent+"  ")
	}
	b.WriteString(text)
	b.WriteString("\n\n")
}

func renderInline(nodes []wedocNode, inherited string) string {
	var b strings.Builder
	for _, node := range nodes {
		switch node.Type {
		case "Text":
			b.WriteString(applyRunStyle(node.Text, runStyle(node.Property.Run, inherited)))
		case "Drawing":
			// Images and embedded objects have no readable text representation.
			continue
		default:
			if len(node.Children) > 0 {
				b.WriteString(renderInline(node.Children, inherited))
			} else if node.Text != "" {
				b.WriteString(applyRunStyle(node.Text, runStyle(node.Property.Run, inherited)))
			}
		}
	}
	return b.String()
}

func runStyle(p *wedocRunProp, inherited string) string {
	style := inherited
	if p == nil {
		return style
	}
	if p.Bold && !strings.Contains(style, "b") {
		style += "b"
	}
	if p.Italics && !strings.Contains(style, "i") {
		style += "i"
	}
	if p.Underline && !strings.Contains(style, "u") {
		style += "u"
	}
	if p.Strike && !strings.Contains(style, "s") {
		style += "s"
	}
	return style
}

func applyRunStyle(text, style string) string {
	if text == "" || style == "" {
		return text
	}
	// Style markers cannot span leading/trailing whitespace in Markdown.
	lead := len(text) - len(strings.TrimLeft(text, " \t\r\n"))
	trail := len(text) - len(strings.TrimRight(text, " \t\r\n"))
	if lead+trail >= len(text) {
		return text
	}
	core := text[lead : len(text)-trail]
	out := core
	if strings.Contains(style, "b") && strings.Contains(style, "i") {
		out = "***" + out + "***"
	} else if strings.Contains(style, "b") {
		out = "**" + out + "**"
	} else if strings.Contains(style, "i") {
		out = "*" + out + "*"
	}
	if strings.Contains(style, "s") {
		out = "~~" + out + "~~"
	}
	// Underline has no Markdown equivalent; keep the text unwrapped.
	return text[:lead] + out + text[len(text)-trail:]
}

func writeTable(b *strings.Builder, table wedocNode) {
	var rows [][]string
	headerRow := -1
	for _, row := range table.Children {
		if row.Type != "TableRow" {
			continue
		}
		cells := make([]string, 0, len(row.Children))
		for _, cell := range row.Children {
			if cell.Type != "TableCell" {
				continue
			}
			cells = append(cells, renderTableCell(cell))
		}
		if headerRow < 0 && row.Property.TableRow != nil && row.Property.TableRow.IsHeader {
			headerRow = len(rows)
		}
		rows = append(rows, cells)
	}
	if len(rows) == 0 {
		return
	}
	width := 0
	for _, row := range rows {
		if len(row) > width {
			width = len(row)
		}
	}
	if width == 0 {
		return
	}
	for i, row := range rows {
		for len(row) < width {
			row = append(row, "")
		}
		rows[i] = row
		b.WriteString("|")
		for _, cell := range row {
			b.WriteString(" ")
			b.WriteString(escapeTableCell(cell))
			b.WriteString(" |")
		}
		b.WriteString("\n")
		if i == headerRow || (headerRow < 0 && i == 0) {
			b.WriteString("|")
			for j := 0; j < width; j++ {
				b.WriteString(" --- |")
			}
			b.WriteString("\n")
		}
	}
	b.WriteString("\n")
}

func renderTableCell(cell wedocNode) string {
	var parts []string
	var walk func(nodes []wedocNode)
	walk = func(nodes []wedocNode) {
		for _, node := range nodes {
			switch node.Type {
			case "Paragraph":
				text := strings.TrimSpace(renderInline(node.Children, ""))
				if text != "" {
					parts = append(parts, text)
				}
			case "Table":
				var nested strings.Builder
				writeTable(&nested, node)
				if strings.TrimSpace(nested.String()) != "" {
					parts = append(parts, strings.TrimSpace(nested.String()))
				}
			default:
				if len(node.Children) > 0 {
					walk(node.Children)
				} else if node.Text != "" {
					parts = append(parts, strings.TrimSpace(node.Text))
				}
			}
		}
	}
	walk(cell.Children)
	return strings.Join(parts, "<br>")
}

func escapeTableCell(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "\r\n", "<br>")
	s = strings.ReplaceAll(s, "\n", "<br>")
	return s
}

// ──────────────────────────────────────────────────────────────────────
// Spreadsheet (doc_type 4) content
// ──────────────────────────────────────────────────────────────────────

type sheetProperty struct {
	SheetID     string `json:"sheet_id"`
	Title       string `json:"title"`
	RowCount    int    `json:"row_count"`
	ColumnCount int    `json:"column_count"`
}

func (c *client) sheetProperties(ctx context.Context, docID string) ([]sheetProperty, error) {
	var out struct {
		Properties []sheetProperty `json:"properties"`
	}
	if err := c.postJSON(ctx, wedocAPI+"spreadsheet/get_sheet_properties", "get_sheet_properties",
		map[string]string{"docid": docID}, &out); err != nil {
		return nil, err
	}
	return out.Properties, nil
}

type sheetCellValue struct {
	Text string `json:"text"`
	Link *struct {
		Text string `json:"text"`
		URL  string `json:"url"`
	} `json:"link"`
}

type sheetCell struct {
	CellValue sheetCellValue `json:"cell_value"`
}

type sheetRow struct {
	Values []sheetCell `json:"values"`
}

type sheetRangeResult struct {
	StartRow    int        `json:"start_row"`
	StartColumn int        `json:"start_column"`
	Rows        []sheetRow `json:"rows"`
}

func (c *client) sheetRange(ctx context.Context, docID, sheetID, cellRange string) (sheetRangeResult, error) {
	var out struct {
		Data struct {
			Result *sheetRangeResult `json:"result"`
		} `json:"data"`
	}
	if err := c.postJSON(ctx, wedocAPI+"spreadsheet/get_sheet_range_data", "get_sheet_range_data",
		map[string]string{"docid": docID, "sheet_id": sheetID, "range": cellRange}, &out); err != nil {
		return sheetRangeResult{}, err
	}
	if out.Data.Result == nil {
		return sheetRangeResult{}, invalidResponse("get_sheet_range_data")
	}
	return *out.Data.Result, nil
}

// renderSpreadsheet reads every worksheet in tiles and renders one Markdown
// table per sheet.
func (c *client) renderSpreadsheet(ctx context.Context, docID string) (string, error) {
	properties, err := c.sheetProperties(ctx, docID)
	if err != nil {
		return "", err
	}
	if len(properties) == 0 {
		return "", errEmptyFile
	}
	var b strings.Builder
	for i, sheet := range properties {
		if i >= wedocMaxSheets {
			break
		}
		rows := sheet.RowCount
		if rows <= 0 {
			continue
		}
		if rows > wedocMaxSheetRows {
			rows = wedocMaxSheetRows
		}
		cols := sheet.ColumnCount
		if cols <= 0 {
			cols = 1
		}
		if cols > wedocMaxColsPerRange {
			cols = wedocMaxColsPerRange
		}
		grid := make([][]string, rows)
		width := 0
		for startRow := 0; startRow < rows; startRow += wedocRowsPerRange {
			endRow := min(rows-1, startRow+wedocRowsPerRange-1)
			// Keep each tile within the 10000-cell limit.
			rowsPerTile := min(endRow-startRow+1, max(1, wedocMaxCellsPerRange/cols))
			for tileStart := startRow; tileStart <= endRow; tileStart += rowsPerTile {
				tileEnd := min(endRow, tileStart+rowsPerTile-1)
				cellRange := fmt.Sprintf("A%d:%s%d", tileStart+1, columnName(cols), tileEnd+1)
				result, err := c.sheetRange(ctx, docID, sheet.SheetID, cellRange)
				if err != nil {
					return "", err
				}
				for r, row := range result.Rows {
					rowIdx := result.StartRow + r
					if rowIdx < 0 || rowIdx >= rows {
						continue
					}
					if grid[rowIdx] == nil {
						grid[rowIdx] = make([]string, cols)
					}
					for colIdx, cell := range row.Values {
						idx := result.StartColumn + colIdx
						if idx < 0 || idx >= cols {
							continue
						}
						grid[rowIdx][idx] = renderCellValue(cell.CellValue)
						if idx+1 > width {
							width = idx + 1
						}
					}
				}
			}
		}
		// Trim trailing empty rows to keep excerpts compact.
		for len(grid) > 0 && rowEmpty(grid[len(grid)-1]) {
			grid = grid[:len(grid)-1]
		}
		if len(grid) == 0 {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("\n")
		}
		if strings.TrimSpace(sheet.Title) != "" {
			b.WriteString("## ")
			b.WriteString(strings.TrimSpace(sheet.Title))
			b.WriteString("\n\n")
		}
		writeGrid(&b, grid, width)
	}
	if b.Len() == 0 {
		return "", errEmptyFile
	}
	return normalizeMarkdown(b.String()), nil
}

func renderCellValue(v sheetCellValue) string {
	if v.Link != nil {
		text := strings.TrimSpace(v.Link.Text)
		url := strings.TrimSpace(v.Link.URL)
		switch {
		case url != "" && text != "" && text != url:
			return "[" + text + "](" + url + ")"
		case url != "":
			return url
		default:
			return text
		}
	}
	return v.Text
}

func rowEmpty(row []string) bool {
	for _, cell := range row {
		if strings.TrimSpace(cell) != "" {
			return false
		}
	}
	return true
}

func writeGrid(b *strings.Builder, grid [][]string, width int) {
	if width == 0 {
		for _, row := range grid {
			if len(row) > width {
				width = len(row)
			}
		}
	}
	if width == 0 {
		return
	}
	for i, row := range grid {
		b.WriteString("|")
		for c := 0; c < width; c++ {
			cell := ""
			if c < len(row) {
				cell = row[c]
			}
			b.WriteString(" ")
			b.WriteString(escapeTableCell(cell))
			b.WriteString(" |")
		}
		b.WriteString("\n")
		if i == 0 {
			b.WriteString("|")
			for c := 0; c < width; c++ {
				b.WriteString(" --- |")
			}
			b.WriteString("\n")
		}
	}
}

// columnName converts a 1-based column index to an A1-notation label (A, B,
// ..., Z, AA, ...).
func columnName(index int) string {
	if index < 1 {
		index = 1
	}
	name := ""
	for index > 0 {
		index--
		name = string(rune('A'+index%26)) + name
		index /= 26
	}
	return name
}

// ──────────────────────────────────────────────────────────────────────
// Collection form (file_type 5) content
// ──────────────────────────────────────────────────────────────────────

type formOption struct {
	Key   int    `json:"key"`
	Value string `json:"value"`
}

type formQuestion struct {
	QuestionID int          `json:"question_id"`
	Title      string       `json:"title"`
	Pos        int          `json:"pos"`
	Status     int          `json:"status"`
	ReplyType  int          `json:"reply_type"`
	MustReply  bool         `json:"must_reply"`
	Note       string       `json:"note"`
	OptionItem []formOption `json:"option_item"`
}

type formInfo struct {
	FormID    string `json:"formid"`
	FormTitle string `json:"form_title"`
	FormDesc  string `json:"form_desc"`
	Questions struct {
		Items []formQuestion `json:"items"`
	} `json:"form_question"`
}

type formInfoResponse struct {
	FormInfo   *formInfo `json:"form_info"`
	RepeatedID []string  `json:"repeated_id"`
}

type formSubmitUser struct {
	UserID     string `json:"userid"`
	UserName   string `json:"user_name"`
	SubmitTime int64  `json:"submit_time"`
	AnswerID   uint64 `json:"answer_id"`
}

type formAnswerItem struct {
	QuestionID    int                     `json:"question_id"`
	TextReply     string                  `json:"text_reply"`
	OptionReply   []int                   `json:"option_reply"`
	OptionExtend  []formOptionExtendReply `json:"option_extend_reply"`
	FileExtend    []formFileExtendReply   `json:"file_extend_reply"`
	Department    *formDepartmentReply    `json:"department_reply"`
	Member        *formMemberReply        `json:"member_reply"`
	DurationReply *formDurationReply      `json:"duration_reply"`
}

type formOptionExtendReply struct {
	OptionReply int    `json:"option_reply"`
	ExtendText  string `json:"extend_text"`
}

type formFileExtendReply struct {
	Name   string `json:"name"`
	FileID string `json:"fileid"`
}

type formDepartmentReply struct {
	List []struct {
		DepartmentID int `json:"department_id"`
	} `json:"list"`
}

type formMemberReply struct {
	List []struct {
		UserID string `json:"userid"`
	} `json:"list"`
}

type formDurationReply struct {
	BeginTime int64   `json:"begin_time"`
	EndTime   int64   `json:"end_time"`
	Days      float64 `json:"days"`
	Hours     float64 `json:"hours"`
}

type formAnswer struct {
	AnswerID     uint64 `json:"answer_id"`
	UserName     string `json:"user_name"`
	Ctime        int64  `json:"ctime"`
	Mtime        int64  `json:"mtime"`
	AnswerStatus int    `json:"answer_status"`
	Reply        struct {
		Items []formAnswerItem `json:"items"`
	} `json:"reply"`
}

func (c *client) formInfo(ctx context.Context, formID string) (formInfo, []string, error) {
	var out formInfoResponse
	if err := c.postJSON(ctx, wedocAPI+"get_form_info", "get_form_info", map[string]string{"formid": formID}, &out); err != nil {
		return formInfo{}, nil, err
	}
	if out.FormInfo == nil {
		return formInfo{}, nil, invalidResponse("get_form_info")
	}
	return *out.FormInfo, out.RepeatedID, nil
}

// formAnswerIDs lists every submitted answer_id for one repeated period.
func (c *client) formAnswerIDs(ctx context.Context, repeatedID string, since, until int64) ([]uint64, error) {
	window := int64(wedocAnswerWindowSeconds)
	var ids []uint64
	for start := since; start <= until && len(ids) < wedocMaxFormAnswers; start += window {
		end := min(until, start+window-1)
		var cursor uint64
		hasCursor := false
		for page := 0; page < 1000 && len(ids) < wedocMaxFormAnswers; page++ {
			payload := map[string]any{
				"repeated_id": repeatedID,
				"req_type":    2,
				"start_time":  start,
				"end_time":    end,
				"limit":       wedocStatisticLimit,
			}
			if hasCursor {
				payload["cursor"] = cursor
			}
			var out struct {
				SubmitUsers []formSubmitUser `json:"submit_users"`
				HasMore     bool             `json:"has_more"`
				Cursor      uint64           `json:"cursor"`
			}
			if err := c.postJSON(ctx, wedocAPI+"get_form_statistic", "get_form_statistic", payload, &out); err != nil {
				return nil, err
			}
			for _, u := range out.SubmitUsers {
				if u.AnswerID != 0 {
					ids = append(ids, u.AnswerID)
				}
			}
			if !out.HasMore {
				break
			}
			if out.Cursor == cursor && hasCursor {
				return nil, invalidResponse("get_form_statistic")
			}
			cursor = out.Cursor
			hasCursor = true
		}
	}
	return ids, nil
}

func (c *client) formAnswers(ctx context.Context, repeatedID string, ids []uint64) ([]formAnswer, error) {
	var out []formAnswer
	for start := 0; start < len(ids); start += wedocAnswerBatch {
		end := min(len(ids), start+wedocAnswerBatch)
		var response struct {
			Answer *struct {
				AnswerList []formAnswer `json:"answer_list"`
			} `json:"answer"`
		}
		if err := c.postJSON(ctx, wedocAPI+"get_form_answer", "get_form_answer",
			map[string]any{"repeated_id": repeatedID, "answer_ids": ids[start:end]}, &response); err != nil {
			return nil, err
		}
		if response.Answer == nil {
			return nil, invalidResponse("get_form_answer")
		}
		out = append(out, response.Answer.AnswerList...)
	}
	return out, nil
}

// renderForm renders the form schema and, when available, submitted answers
// within [since, until] as Markdown.
func (c *client) renderForm(ctx context.Context, formID string, since, until int64) (string, error) {
	info, repeatedIDs, err := c.formInfo(ctx, formID)
	if err != nil {
		return "", err
	}
	questions := info.Questions.Items
	sort.SliceStable(questions, func(i, j int) bool {
		if questions[i].Pos != questions[j].Pos {
			return questions[i].Pos < questions[j].Pos
		}
		return questions[i].QuestionID < questions[j].QuestionID
	})
	questionByID := make(map[int]formQuestion, len(questions))
	for _, q := range questions {
		questionByID[q.QuestionID] = q
	}

	var b strings.Builder
	title := strings.TrimSpace(info.FormTitle)
	if title != "" {
		b.WriteString("# " + title + "\n\n")
	}
	if desc := strings.TrimSpace(info.FormDesc); desc != "" {
		b.WriteString(desc + "\n\n")
	}
	b.WriteString("## 问题\n\n")
	if len(questions) == 0 {
		b.WriteString("（无问题）\n\n")
	}
	for _, q := range questions {
		writeFormQuestion(&b, q)
	}

	if len(repeatedIDs) > 0 {
		if len(repeatedIDs) > wedocMaxRepeatedIDs {
			repeatedIDs = repeatedIDs[:wedocMaxRepeatedIDs]
		}
		var answers []formAnswer
		for _, repeatedID := range repeatedIDs {
			ids, err := c.formAnswerIDs(ctx, repeatedID, since, until)
			if err != nil {
				return "", err
			}
			if len(ids) == 0 {
				continue
			}
			batch, err := c.formAnswers(ctx, repeatedID, ids)
			if err != nil {
				return "", err
			}
			answers = append(answers, batch...)
			if len(answers) >= wedocMaxFormAnswers {
				answers = answers[:wedocMaxFormAnswers]
				break
			}
		}
		sort.SliceStable(answers, func(i, j int) bool {
			if answers[i].Ctime != answers[j].Ctime {
				return answers[i].Ctime < answers[j].Ctime
			}
			return answers[i].AnswerID < answers[j].AnswerID
		})
		b.WriteString("## 回答\n\n")
		if len(answers) == 0 {
			b.WriteString("（暂无回答）\n\n")
		}
		for _, answer := range answers {
			if answer.AnswerStatus != 1 {
				continue
			}
			writeFormAnswer(&b, answer, questionByID)
		}
	}
	return normalizeMarkdown(b.String()), nil
}

func replyTypeName(t int) string {
	switch t {
	case 1:
		return "文本"
	case 2:
		return "单选"
	case 3:
		return "多选"
	case 5:
		return "位置"
	case 9:
		return "图片"
	case 10:
		return "文件"
	case 11:
		return "日期"
	case 14:
		return "时间"
	case 15:
		return "下拉"
	case 16:
		return "体温"
	case 17:
		return "签名"
	case 18:
		return "部门"
	case 19:
		return "成员"
	case 22:
		return "时长"
	default:
		return "问题"
	}
}

func writeFormQuestion(b *strings.Builder, q formQuestion) {
	title := strings.TrimSpace(q.Title)
	if title == "" {
		title = "问题 " + strconv.Itoa(q.QuestionID)
	}
	fmt.Fprintf(b, "### %s\n\n", title)
	var meta []string
	meta = append(meta, "类型："+replyTypeName(q.ReplyType))
	if q.MustReply {
		meta = append(meta, "必填")
	}
	b.WriteString(strings.Join(meta, "，") + "\n\n")
	if note := strings.TrimSpace(q.Note); note != "" {
		b.WriteString("说明：" + note + "\n\n")
	}
	if len(q.OptionItem) > 0 {
		for _, opt := range q.OptionItem {
			fmt.Fprintf(b, "- %s\n", strings.TrimSpace(opt.Value))
		}
		b.WriteString("\n")
	}
}

func writeFormAnswer(b *strings.Builder, answer formAnswer, questions map[int]formQuestion) {
	name := strings.TrimSpace(answer.UserName)
	if name == "" {
		name = "匿名用户"
	}
	fmt.Fprintf(b, "### %s", name)
	if answer.Ctime > 0 {
		fmt.Fprintf(b, "（%s）", time.Unix(answer.Ctime, 0).Format("2006-01-02 15:04:05"))
	}
	b.WriteString("\n\n")
	if len(answer.Reply.Items) == 0 {
		b.WriteString("- （无回答内容）\n\n")
		return
	}
	for _, item := range answer.Reply.Items {
		q, known := questions[item.QuestionID]
		title := fmt.Sprintf("问题 %d", item.QuestionID)
		if known && strings.TrimSpace(q.Title) != "" {
			title = strings.TrimSpace(q.Title)
		}
		fmt.Fprintf(b, "- %s：%s\n", title, strings.ReplaceAll(formatFormReply(item, q), "\n", "；"))
	}
	b.WriteString("\n")
}

func formatFormReply(item formAnswerItem, q formQuestion) string {
	var parts []string
	optionNames := make(map[int]string, len(q.OptionItem))
	for _, opt := range q.OptionItem {
		optionNames[opt.Key] = opt.Value
	}
	optionLabel := func(key int) string {
		if name, ok := optionNames[key]; ok && strings.TrimSpace(name) != "" {
			return strings.TrimSpace(name)
		}
		return strconv.Itoa(key) + "（选项）"
	}
	if text := strings.TrimSpace(item.TextReply); text != "" {
		parts = append(parts, text)
	}
	for _, key := range item.OptionReply {
		parts = append(parts, optionLabel(key))
	}
	extend := make(map[int]string, len(item.OptionExtend))
	for _, ext := range item.OptionExtend {
		if strings.TrimSpace(ext.ExtendText) != "" {
			extend[ext.OptionReply] = strings.TrimSpace(ext.ExtendText)
		}
	}
	for key, text := range extend {
		if len(item.OptionReply) == 0 {
			parts = append(parts, optionLabel(key))
		}
		parts = append(parts, "补充："+text)
	}
	for _, file := range item.FileExtend {
		if strings.TrimSpace(file.Name) != "" {
			parts = append(parts, "文件："+strings.TrimSpace(file.Name))
		}
	}
	if item.Department != nil && len(item.Department.List) > 0 {
		ids := make([]string, 0, len(item.Department.List))
		for _, dep := range item.Department.List {
			ids = append(ids, strconv.Itoa(dep.DepartmentID))
		}
		parts = append(parts, "部门："+strings.Join(ids, "、"))
	}
	if item.Member != nil && len(item.Member.List) > 0 {
		ids := make([]string, 0, len(item.Member.List))
		for _, m := range item.Member.List {
			ids = append(ids, m.UserID)
		}
		parts = append(parts, "成员："+strings.Join(ids, "、"))
	}
	if d := item.DurationReply; d != nil && (d.Days != 0 || d.Hours != 0 || d.BeginTime != 0) {
		if d.Days != 0 || d.Hours != 0 {
			parts = append(parts, fmt.Sprintf("时长：%g 天 %g 小时", d.Days, d.Hours))
		} else {
			parts = append(parts, fmt.Sprintf("时长：%d - %d", d.BeginTime, d.EndTime))
		}
	}
	if len(parts) == 0 {
		return "（空）"
	}
	return strings.Join(parts, "；")
}

// normalizeMarkdown collapses excessive blank lines and trims trailing spaces.
func normalizeMarkdown(s string) string {
	lines := strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n")
	out := make([]string, 0, len(lines))
	blank := 0
	for _, line := range lines {
		line = strings.TrimRight(line, " \t")
		if strings.TrimSpace(line) == "" {
			blank++
			if blank > 1 || len(out) == 0 {
				continue
			}
			out = append(out, "")
			continue
		}
		blank = 0
		out = append(out, line)
	}
	return strings.TrimRight(strings.Join(out, "\n"), "\n") + "\n"
}
