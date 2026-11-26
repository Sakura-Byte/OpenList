package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/cmd/flags"
	"github.com/OpenListTeam/OpenList/v4/internal/bootstrap"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	internalModel "github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/spf13/cobra"
)

var (
	migrateModernDryRun bool
	migrateModernApply  bool
	migrateModernBackup string
	migrateModernJSON   bool
)

var (
	adBlockDivRe       = regexp.MustCompile(`(?is)<(?:div|section|aside|p)\b[^>]*(?:data-track-content|data-content-name|data-nosnippet|sponsored)[^>]*>.*?</(?:div|section|aside|p)>`)
	adLinkedImgRe      = regexp.MustCompile(`(?is)<a\b[^>]*href=["']([^"']+)["'][^>]*>\s*<img\b[^>]*src=["']([^"']+)["'][^>]*>\s*</a>`)
	attrContentNameRe  = regexp.MustCompile(`(?i)data-content-name=["']([^"']+)["']`)
	attrContentPieceRe = regexp.MustCompile(`(?i)data-content-piece=["']([^"']+)["']`)
	attrHrefRe         = regexp.MustCompile(`(?i)href=["']([^"']+)["']`)
	attrImgSrcRe       = regexp.MustCompile(`(?i)<img\b[^>]*src=["']([^"']+)["']`)
	headerPasswordRe   = regexp.MustCompile(`(?i)^[>\-\*\s]*(?:解压密码|解压码|密码)\s*[:：]\s*(.+)$`)
	headerSourceRe     = regexp.MustCompile(`(?i)^[>\-\*\s]*(?:收集自|来自|搬运自|来源|原始链接|原帖|出处)\s*[:：]?\s*(.+)$`)
	hopeSelectorRe     = regexp.MustCompile(`\.hope-(?:ui|c)-[A-Za-z0-9_-]+`)
	duplicateRootIDRe  = regexp.MustCompile(`(?i)<[a-z0-9]+\b[^>]*\bid=["']root["']`)
	bgFixedRe          = regexp.MustCompile(`(?i)background-attachment\s*:\s*fixed`)
	fakePerfTimeoutRe  = regexp.MustCompile(`(?s)setTimeout\s*\(.*?10000`)
)

type ExtractedPromoCandidate struct {
	Slot       string `json:"slot"`
	Title      string `json:"title"`
	Image      string `json:"image,omitempty"`
	CTAUrl     string `json:"cta_url,omitempty"`
	TrackName  string `json:"track_name,omitempty"`
	TrackPiece string `json:"track_piece,omitempty"`
	SourcePath string `json:"source_path"`
}

type MetaRowAudit struct {
	ID                       uint     `json:"id"`
	Path                     string   `json:"path"`
	DuplicatesRootReadme     bool     `json:"duplicates_root_readme"`
	HasEmbeddedBannerAd      bool     `json:"has_embedded_banner_ad"`
	SuggestedSourceNote      string   `json:"suggested_source_note,omitempty"`
	SuggestedPasswords       []string `json:"suggested_passwords,omitempty"`
	SuggestedRemainingHeader string   `json:"suggested_remaining_header,omitempty"`
}

type AnnouncementAudit struct {
	Present          bool   `json:"present"`
	IsDefaultWelcome bool   `json:"is_default_welcome"`
	SuggestedTarget  string `json:"suggested_target,omitempty"` // "promotion:popup_ad" | "notice"
	Reason           string `json:"reason,omitempty"`
	Preview          string `json:"preview,omitempty"`
}

type CustomizeFinding struct {
	Location       string `json:"location"` // "customize_head" | "customize_body"
	Category       string `json:"category"`
	Detail         string `json:"detail"`
	Recommendation string `json:"recommendation"`
}

type ModernMigrationReport struct {
	TotalMetas                  int                       `json:"total_metas"`
	RootReadmePresent           bool                      `json:"root_readme_present"`
	RootReadmeSubEnabled        bool                      `json:"root_readme_sub_enabled"`
	DuplicateRootReadmeCount    int                       `json:"duplicate_root_readme_count"`
	HeadersWithEmbeddedAdsCount int                       `json:"headers_with_embedded_ads_count"`
	HeadersWithPasswordsCount   int                       `json:"headers_with_passwords_count"`
	HeadersWithSourceNoteCount  int                       `json:"headers_with_source_note_count"`
	MetaAudits                  []MetaRowAudit            `json:"meta_audits"`
	DeduplicatedBannerPromos    []ExtractedPromoCandidate `json:"deduplicated_banner_promos"`
	Announcement                AnnouncementAudit         `json:"announcement"`
	CustomizeFindings           []CustomizeFinding        `json:"customize_findings"`
}

type ModernMigrationBackup struct {
	CreatedAt  time.Time                   `json:"created_at"`
	Metas      []internalModel.Meta        `json:"metas"`
	Settings   []internalModel.SettingItem `json:"settings"`
	Notices    []internalModel.Notice      `json:"notices"`
	Promotions []internalModel.Promotion   `json:"promotions"`
}

var migrateModernCmd = &cobra.Command{
	Use:   "migrate-modern",
	Short: "Audit legacy x_meta and customize_head/body hacks and suggest or apply native modernizations",
	RunE: func(cmd *cobra.Command, args []string) error {
		bootstrap.Init()
		defer bootstrap.Release()

		metas, err := db.GetAllMetas()
		if err != nil {
			return fmt.Errorf("failed to load metas: %w", err)
		}
		settingItems, err := op.GetSettingItems()
		if err != nil {
			return fmt.Errorf("failed to load settings: %w", err)
		}
		settingsMap := make(map[string]string, len(settingItems))
		for _, item := range settingItems {
			settingsMap[item.Key] = item.Value
		}
		notices, err := db.GetAllNotices()
		if err != nil {
			return fmt.Errorf("failed to load notices: %w", err)
		}
		promos, err := db.GetAllPromotions()
		if err != nil {
			return fmt.Errorf("failed to load promotions: %w", err)
		}

		report := AnalyzeModernMigration(metas, settingsMap)
		if migrateModernJSON {
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			if err := enc.Encode(report); err != nil {
				return err
			}
		} else {
			fmt.Fprintln(cmd.OutOrStdout(), FormatModernMigrationReport(report))
		}

		effectiveDryRun := migrateModernDryRun && !migrateModernApply
		if effectiveDryRun {
			if !migrateModernJSON {
				fmt.Fprintln(cmd.OutOrStdout(), "[dry-run] No database rows were modified. Re-run with --apply to write a backup JSON and apply safe extractions.")
			}
			return nil
		}

		backupPath := strings.TrimSpace(migrateModernBackup)
		if backupPath == "" {
			backupPath = filepath.Join(flags.DataDir, fmt.Sprintf("migrate-modern-backup-%s.json", time.Now().UTC().Format("20060102-150405")))
		}
		backup := ModernMigrationBackup{
			CreatedAt:  time.Now().UTC(),
			Metas:      metas,
			Settings:   settingItems,
			Notices:    notices,
			Promotions: promos,
		}
		if err := writeMigrationBackup(backupPath, backup); err != nil {
			return fmt.Errorf("aborted before write: failed to save backup %s: %w", backupPath, err)
		}
		applied, err := ApplyModernMigration(metas, settingsMap, notices, promos, report)
		if err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "[applied] Backup written to %s; updated %d meta row(s), created %d promotion(s), %d notice(s).\n",
			backupPath, applied.UpdatedMetas, applied.CreatedPromos, applied.CreatedNotices)
		return nil
	},
}

func init() {
	RootCmd.AddCommand(migrateModernCmd)
	migrateModernCmd.Flags().BoolVar(&migrateModernDryRun, "dry-run", true, "Inspect database and print modernization report without writing changes")
	migrateModernCmd.Flags().BoolVar(&migrateModernApply, "apply", false, "Write JSON backup and apply safe structured field extractions")
	migrateModernCmd.Flags().StringVar(&migrateModernBackup, "backup", "", "Custom file path for pre-apply JSON backup")
	migrateModernCmd.Flags().BoolVar(&migrateModernJSON, "json", false, "Emit audit report as JSON")
}

func normalizeNewlines(s string) string {
	return strings.TrimSpace(strings.ReplaceAll(s, "\r\n", "\n"))
}

// AnalyzeModernMigration performs a pure, side-effect-free audit of x_meta rows
// and x_setting_items values to detect legacy customize hacks, duplicated root
// Readmes, embedded ad banners, and structured source_note / archive_passwords.
func AnalyzeModernMigration(metas []internalModel.Meta, settings map[string]string) ModernMigrationReport {
	report := ModernMigrationReport{
		TotalMetas:               len(metas),
		MetaAudits:               make([]MetaRowAudit, 0),
		DeduplicatedBannerPromos: make([]ExtractedPromoCandidate, 0),
		CustomizeFindings:        make([]CustomizeFinding, 0),
	}

	var rootMeta *internalModel.Meta
	for i := range metas {
		if utils.FixAndCleanPath(metas[i].Path) == "/" {
			rootMeta = &metas[i]
			break
		}
	}
	var rootReadmeNorm string
	if rootMeta != nil && normalizeNewlines(rootMeta.Readme) != "" {
		report.RootReadmePresent = true
		report.RootReadmeSubEnabled = rootMeta.RSub
		rootReadmeNorm = normalizeNewlines(rootMeta.Readme)
	}

	seenPromoKeys := make(map[string]struct{})
	sortedMetas := make([]internalModel.Meta, len(metas))
	copy(sortedMetas, metas)
	sort.Slice(sortedMetas, func(i, j int) bool {
		return utils.FixAndCleanPath(sortedMetas[i].Path) < utils.FixAndCleanPath(sortedMetas[j].Path)
	})

	for _, m := range sortedMetas {
		cleanPath := utils.FixAndCleanPath(m.Path)
		rowAudit := MetaRowAudit{
			ID:   m.ID,
			Path: cleanPath,
		}

		if cleanPath != "/" && rootReadmeNorm != "" && normalizeNewlines(m.Readme) == rootReadmeNorm {
			rowAudit.DuplicatesRootReadme = true
			report.DuplicateRootReadmeCount++
		}

		if strings.TrimSpace(m.Header) != "" {
			promos, strippedHeader, hadAd := extractHeaderAds(m.Header, cleanPath)
			if hadAd {
				rowAudit.HasEmbeddedBannerAd = true
				report.HeadersWithEmbeddedAdsCount++
				for _, cand := range promos {
					key := cand.CTAUrl + "|" + cand.Image + "|" + cand.TrackName + "|" + cand.TrackPiece
					if _, exists := seenPromoKeys[key]; !exists {
						seenPromoKeys[key] = struct{}{}
						report.DeduplicatedBannerPromos = append(report.DeduplicatedBannerPromos, cand)
					}
				}
			}

			passwords, sourceNote, remaining := extractHeaderFacts(strippedHeader)
			if len(m.ArchivePasswords) == 0 && len(passwords) > 0 {
				rowAudit.SuggestedPasswords = passwords
				report.HeadersWithPasswordsCount++
			}
			if strings.TrimSpace(m.SourceNote) == "" && sourceNote != "" {
				rowAudit.SuggestedSourceNote = sourceNote
				report.HeadersWithSourceNoteCount++
			}
			rowAudit.SuggestedRemainingHeader = remaining
		}

		if rowAudit.DuplicatesRootReadme || rowAudit.HasEmbeddedBannerAd || len(rowAudit.SuggestedPasswords) > 0 || rowAudit.SuggestedSourceNote != "" {
			report.MetaAudits = append(report.MetaAudits, rowAudit)
		}
	}

	report.Announcement = analyzeAnnouncementSetting(settings[conf.Announcement])
	report.CustomizeFindings = append(report.CustomizeFindings, analyzeCustomizeSnippet("customize_head", settings[conf.CustomizeHead])...)
	report.CustomizeFindings = append(report.CustomizeFindings, analyzeCustomizeSnippet("customize_body", settings[conf.CustomizeBody])...)
	return report
}

func extractHeaderAds(header, sourcePath string) ([]ExtractedPromoCandidate, string, bool) {
	var candidates []ExtractedPromoCandidate
	hadAd := false

	working := adBlockDivRe.ReplaceAllStringFunc(header, func(block string) string {
		hadAd = true
		candidates = append(candidates, parsePromoCandidateFromHTML(block, sourcePath, "header_banner"))
		return "\n"
	})

	working = adLinkedImgRe.ReplaceAllStringFunc(working, func(block string) string {
		lower := strings.ToLower(block)
		// Treat linked banner images with tracking/sponsored attributes or known ad Redirects as header banners
		if strings.Contains(lower, "data-track-content") || strings.Contains(lower, "sponsored") || strings.Contains(lower, "amberwick") || strings.Contains(lower, "utm_") || strings.Contains(lower, "aff") {
			hadAd = true
			candidates = append(candidates, parsePromoCandidateFromHTML(block, sourcePath, "header_banner"))
			return "\n"
		}
		return block
	})

	return candidates, strings.TrimSpace(working), hadAd
}

func parsePromoCandidateFromHTML(fragment, sourcePath, slot string) ExtractedPromoCandidate {
	cand := ExtractedPromoCandidate{
		Slot:       slot,
		SourcePath: sourcePath,
	}
	if m := attrContentNameRe.FindStringSubmatch(fragment); len(m) == 2 {
		cand.TrackName = strings.TrimSpace(m[1])
		cand.Title = cand.TrackName
	}
	if m := attrContentPieceRe.FindStringSubmatch(fragment); len(m) == 2 {
		cand.TrackPiece = strings.TrimSpace(m[1])
	}
	if m := attrHrefRe.FindStringSubmatch(fragment); len(m) == 2 {
		cand.CTAUrl = strings.TrimSpace(m[1])
	}
	if m := attrImgSrcRe.FindStringSubmatch(fragment); len(m) == 2 {
		cand.Image = strings.TrimSpace(m[1])
	}
	if cand.Title == "" {
		if cand.TrackPiece != "" {
			cand.Title = cand.TrackPiece
		} else {
			cand.Title = "Migrated Promotion (" + sourcePath + ")"
		}
	}
	return cand
}

func extractHeaderFacts(header string) (passwords []string, sourceNote string, remaining string) {
	if strings.TrimSpace(header) == "" {
		return nil, "", ""
	}
	lines := strings.Split(strings.ReplaceAll(header, "\r\n", "\n"), "\n")
	var kept []string
	var sourceParts []string
	seenPw := make(map[string]struct{})

	for _, rawLine := range lines {
		trimmed := strings.TrimSpace(rawLine)
		if trimmed == "" {
			kept = append(kept, "")
			continue
		}
		if m := headerPasswordRe.FindStringSubmatch(trimmed); len(m) == 2 {
			for _, p := range splitPasswordCandidates(m[1]) {
				if _, ok := seenPw[p]; !ok {
					seenPw[p] = struct{}{}
					passwords = append(passwords, p)
				}
			}
			continue
		}
		if m := headerSourceRe.FindStringSubmatch(trimmed); len(m) == 2 {
			val := strings.TrimSpace(m[1])
			if val != "" {
				// Preserve the original phrasing (e.g. "收集自 ..." / "来自 ...") when it reads naturally
				cleanedFull := strings.TrimLeft(trimmed, ">-* \t")
				sourceParts = append(sourceParts, cleanedFull)
				continue
			}
		}
		kept = append(kept, rawLine)
	}

	sourceNote = strings.Join(sourceParts, "；")
	remaining = strings.TrimSpace(strings.Join(kept, "\n"))
	return passwords, sourceNote, remaining
}

func splitPasswordCandidates(raw string) []string {
	cleaned := strings.TrimSpace(raw)
	for _, sep := range []string{"、", "，", ",", " / ", "｜", "|", " 或 "} {
		cleaned = strings.ReplaceAll(cleaned, sep, "\n")
	}
	var out []string
	for _, token := range strings.Split(cleaned, "\n") {
		token = strings.TrimSpace(token)
		token = strings.Trim(token, "`*\"' ")
		if token == "" || token == "无" || strings.EqualFold(token, "none") {
			continue
		}
		out = append(out, token)
	}
	return out
}

func analyzeAnnouncementSetting(raw string) AnnouncementAudit {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return AnnouncementAudit{Present: false}
	}
	if strings.Contains(trimmed, "Welcome to the OpenList project!") {
		return AnnouncementAudit{
			Present:          true,
			IsDefaultWelcome: true,
		}
	}
	lower := strings.ToLower(trimmed)
	preview := strings.Join(strings.Fields(trimmed), " ")
	if runes := []rune(preview); len(runes) > 96 {
		preview = string(runes[:95]) + "…"
	}

	isPromo := strings.Contains(lower, "data-track-content") ||
		strings.Contains(lower, "sponsored") ||
		strings.Contains(lower, "<img") ||
		strings.Contains(trimmed, "广告") ||
		strings.Contains(trimmed, "赞助商") ||
		strings.Contains(lower, "amberwick")

	if isPromo {
		return AnnouncementAudit{
			Present:         true,
			SuggestedTarget: "promotion:popup_ad",
			Reason:          "Contains ad creative/image/tracking markup; move to Promotions (slot=popup_ad) to decouple from site maintenance notices",
			Preview:         preview,
		}
	}
	return AnnouncementAudit{
		Present:         true,
		SuggestedTarget: "notice",
		Reason:          "Contains site announcement Markdown; move to Notices table with version_hash dismiss tracking",
		Preview:         preview,
	}
}

func analyzeCustomizeSnippet(location, raw string) []CustomizeFinding {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	lower := strings.ToLower(raw)
	var findings []CustomizeFinding

	if matches := hopeSelectorRe.FindAllString(raw, -1); len(matches) > 0 {
		uniq := uniqueStrings(matches)
		sample := strings.Join(uniq[:min(len(uniq), 4)], ", ")
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "fragile_hope_css",
			Detail:         fmt.Sprintf("Found %d legacy HopeUI/Stitches selector(s): %s", len(uniq), sample),
			Recommendation: "Replace with native appearance_wallpaper, appearance_surface_mode=glass, and stable --ol-* CSS tokens",
		})
	}
	if strings.Contains(lower, "polyfill.io") {
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "supply_chain_script",
			Detail:         "Loads external polyfill.io script (deprecated / supply-chain risk & TLS timeout blocker)",
			Recommendation: "Remove external polyfill.io script tag immediately",
		})
	}
	if strings.Contains(lower, "jquery") {
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "heavy_legacy_script",
			Detail:         "Loads external jQuery library",
			Recommendation: "Remove jQuery and enable native site_launch_at + footer_show_uptime",
		})
	}
	if strings.Contains(lower, "font-awesome") || strings.Contains(lower, "fontawesome") {
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "heavy_icon_stylesheet",
			Detail:         "Loads external FontAwesome stylesheet",
			Recommendation: "Remove FontAwesome and configure JSON footer_links (rendered with built-in Tabler SVG icons)",
		})
	}
	if strings.Contains(lower, "sweetalert") {
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "unused_modal_library",
			Detail:         "Loads external SweetAlert script",
			Recommendation: "Remove SweetAlert; use native Notices / Promotions modals",
		})
	}
	if location == "customize_body" && duplicateRootIDRe.MatchString(raw) {
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "dom_id_conflict",
			Detail:         `Declares a duplicate id="root" element inside customize_body`,
			Recommendation: "Remove duplicate #root container and use native Footer settings",
		})
	}
	if bgFixedRe.MatchString(raw) {
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "scroll_repaint_bottleneck",
			Detail:         "Uses background-attachment: fixed (causes full-viewport repaint jank when scrolling with blur)",
			Recommendation: "Set appearance_wallpaper to use the dedicated fixed GPU layer (.ol-home__wallpaper)",
		})
	}
	if fakePerfTimeoutRe.MatchString(raw) {
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "synthetic_load_timer",
			Detail:         "Uses setTimeout(..., 10000) synthetic page load timer",
			Recommendation: "Enable footer_show_perf=true for real PerformanceNavigationTiming metrics",
		})
	}
	if strings.Contains(lower, "localstorage") && (strings.Contains(lower, "notice") || strings.Contains(lower, "modal") || strings.Contains(lower, "popup")) {
		findings = append(findings, CustomizeFinding{
			Location:       location,
			Category:       "hand_rolled_notice_modal",
			Detail:         "Contains inline DOM/localStorage announcement popup script",
			Recommendation: "Migrate announcement into /@manage/notices with automatic version_hash tracking",
		})
	}
	return findings
}

func uniqueStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

func FormatModernMigrationReport(r ModernMigrationReport) string {
	var b strings.Builder
	b.WriteString("=== OpenList Modernization Audit Report ===\n")
	fmt.Fprintf(&b, "Metas scanned:                  %d\n", r.TotalMetas)
	fmt.Fprintf(&b, "Root (/) Readme present:        %v (r_sub=%v)\n", r.RootReadmePresent, r.RootReadmeSubEnabled)
	fmt.Fprintf(&b, "Child duplicate root Readmes:   %d\n", r.DuplicateRootReadmeCount)
	fmt.Fprintf(&b, "Headers with embedded ads:      %d (%d unique banner creative(s))\n", r.HeadersWithEmbeddedAdsCount, len(r.DeduplicatedBannerPromos))
	fmt.Fprintf(&b, "Headers with archive passwords: %d\n", r.HeadersWithPasswordsCount)
	fmt.Fprintf(&b, "Headers with source notes:      %d\n", r.HeadersWithSourceNoteCount)

	if len(r.MetaAudits) > 0 {
		b.WriteString("\n--- Suggested x_meta Modernizations ---\n")
		for _, ma := range r.MetaAudits {
			fmt.Fprintf(&b, "* [%s] (id=%d):", ma.Path, ma.ID)
			if ma.DuplicatesRootReadme {
				b.WriteString(" [duplicate root Readme]")
			}
			if ma.HasEmbeddedBannerAd {
				b.WriteString(" [embedded header ad -> header_banner]")
			}
			if len(ma.SuggestedPasswords) > 0 {
				fmt.Fprintf(&b, " archive_passwords=%v", ma.SuggestedPasswords)
			}
			if ma.SuggestedSourceNote != "" {
				fmt.Fprintf(&b, " source_note=%q", ma.SuggestedSourceNote)
			}
			b.WriteString("\n")
		}
	}

	b.WriteString("\n--- Announcement Channel Audit ---\n")
	switch {
	case !r.Announcement.Present:
		b.WriteString("* announcement setting is empty.\n")
	case r.Announcement.IsDefaultWelcome:
		b.WriteString("* announcement setting uses stock OpenList welcome text (no migration needed).\n")
	default:
		fmt.Fprintf(&b, "* announcement -> %s (%s)\n", r.Announcement.SuggestedTarget, r.Announcement.Reason)
	}

	b.WriteString("\n--- Customize Head / Body Audit ---\n")
	if len(r.CustomizeFindings) == 0 {
		b.WriteString("* Clean: no legacy HopeUI selectors or deprecated external scripts detected.\n")
	} else {
		for _, f := range r.CustomizeFindings {
			fmt.Fprintf(&b, "* [%s] %s: %s\n  -> %s\n", f.Location, f.Category, f.Detail, f.Recommendation)
		}
	}
	return b.String()
}

type MigrationApplyStats struct {
	UpdatedMetas   int
	CreatedPromos  int
	CreatedNotices int
}

func writeMigrationBackup(path string, backup ModernMigrationBackup) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	raw, err := json.MarshalIndent(backup, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o600)
}

// ApplyModernMigration performs safe, non-destructive structured field extractions
// (populating empty Meta.SourceNote and Meta.ArchivePasswords, clearing byte-identical
// child Readmes only when root RSub=true, and seeding Promotions/Notices when empty).
func ApplyModernMigration(metas []internalModel.Meta, settings map[string]string, existingNotices []internalModel.Notice, existingPromos []internalModel.Promotion, report ModernMigrationReport) (MigrationApplyStats, error) {
	var stats MigrationApplyStats
	metaByID := make(map[uint]internalModel.Meta, len(metas))
	for _, m := range metas {
		metaByID[m.ID] = m
	}

	for _, audit := range report.MetaAudits {
		m, ok := metaByID[audit.ID]
		if !ok {
			continue
		}
		changed := false
		if len(m.ArchivePasswords) == 0 && len(audit.SuggestedPasswords) > 0 {
			m.ArchivePasswords = audit.SuggestedPasswords
			m.ArchivePasswordsSub = m.HeaderSub
			changed = true
		}
		if strings.TrimSpace(m.SourceNote) == "" && audit.SuggestedSourceNote != "" {
			m.SourceNote = audit.SuggestedSourceNote
			m.SourceSub = m.HeaderSub
			changed = true
		}
		if audit.DuplicatesRootReadme && report.RootReadmeSubEnabled && utils.FixAndCleanPath(m.Path) != "/" {
			m.Readme = ""
			changed = true
		}
		if changed {
			if err := op.UpdateMeta(&m); err != nil {
				return stats, err
			}
			stats.UpdatedMetas++
		}
	}

	if len(existingPromos) == 0 {
		for idx, cand := range report.DeduplicatedBannerPromos {
			p := &internalModel.Promotion{
				Slot:       "header_banner",
				Title:      cand.Title,
				Image:      cand.Image,
				CTAUrl:     cand.CTAUrl,
				TrackName:  cand.TrackName,
				TrackPiece: cand.TrackPiece,
				PathPrefix: "/",
				Priority:   100 - idx,
				Enabled:    true,
			}
			if err := op.CreatePromotion(p); err != nil {
				return stats, err
			}
			stats.CreatedPromos++
		}
		if report.Announcement.SuggestedTarget == "promotion:popup_ad" {
			cand := parsePromoCandidateFromHTML(settings[conf.Announcement], "/", "popup_ad")
			p := &internalModel.Promotion{
				Slot:       "popup_ad",
				Title:      cand.Title,
				Body:       settings[conf.Announcement],
				Image:      cand.Image,
				CTAUrl:     cand.CTAUrl,
				TrackName:  cand.TrackName,
				TrackPiece: cand.TrackPiece,
				FreqCap:    "session",
				PathPrefix: "/",
				Priority:   100,
				Enabled:    true,
			}
			if err := op.CreatePromotion(p); err != nil {
				return stats, err
			}
			stats.CreatedPromos++
		}
	}

	if len(existingNotices) == 0 && report.Announcement.SuggestedTarget == "notice" {
		n := &internalModel.Notice{
			Title:           "站点公告",
			Content:         settings[conf.Announcement],
			Severity:        "info",
			DisplayType:     "auto",
			DismissStrategy: "until_updated",
			PathPrefix:      "/",
			Enabled:         true,
		}
		if err := op.CreateNotice(n); err != nil {
			return stats, err
		}
		stats.CreatedNotices++
	}

	return stats, nil
}
