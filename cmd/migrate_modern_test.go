package cmd

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	internalModel "github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestAnalyzeModernMigrationRealisticACGDBFixture(t *testing.T) {
	rootReadme := "# ACG Database\n\n本站收录 Anime、ASMR、Galgame 资源。\n\n## 赞助支持\n感谢支持！"
	bannerAdHTML := `<div style="border-radius:12px" data-track-content data-content-name="NebulaCDN" data-content-piece="top-banner-1" data-nosnippet><a href="https://sponsor.example/nebula" rel="noopener sponsored"><img src="https://img.example/nebula-2x1.webp" /></a></div>`

	metas := []internalModel.Meta{
		{
			ID:     1,
			Path:   "/",
			Readme: rootReadme,
			RSub:   true,
		},
		{
			ID:        2,
			Path:      "/Galgames/0. 新汉化Galgame",
			Header:    bannerAdHTML + "\n收集自 [各汉化组发布页](https://bbs.example/list)\n解压密码：rxmk、OneTakt\n请使用 7-Zip 解压分卷包。",
			HeaderSub: true,
			Readme:    rootReadme + "\r\n",
		},
		{
			ID:        3,
			Path:      "/3D",
			Header:    bannerAdHTML + "\n密码：`acgdb.pw`\n若只有声音没有画面，请更换播放器。",
			HeaderSub: true,
			Readme:    rootReadme,
		},
		{
			ID:     4,
			Path:   "/CleanCustom",
			Readme: "独立子目录说明，与根目录不同",
		},
	}

	settings := map[string]string{
		conf.Announcement: `<div data-track-content data-content-name="PopupSponsor" data-content-piece="popup-v1"><a href="https://sponsor.example/popup"><img src="https://img.example/popup.webp"></a></div>`,
		conf.CustomizeHead: `
			<script src="https://polyfill.io/v3/polyfill.min.js?features=String.prototype.replaceAll"></script>
			<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.1.2/css/all.min.css">
			<style>
				.hope-c-PJLV-ikSuVsl-css, .hope-ui-dark .hope-c-PJLV-iiuDLME-css {
					background-attachment: fixed;
					backdrop-filter: blur(10px);
				}
			</style>`,
		conf.CustomizeBody: `
			<div id="root"><span id="day_show"></span></div>
			<script src="https://cdnjs.cloudflare.com/ajax/libs/jquery/3.3.1/jquery.min.js"></script>
			<script src="https://unpkg.com/sweetalert@2.1.0/dist/sweetalert.min.js"></script>
			<script>
				setTimeout(function() { var loadTime = Date.now() - performance.timing.navigationStart - 10000; }, 10000);
				if (localStorage.getItem("site-notice-v2") !== "ack") { /* popup */ }
			</script>`,
	}

	report := AnalyzeModernMigration(metas, settings)
	require.Equal(t, 4, report.TotalMetas)
	require.True(t, report.RootReadmePresent)
	require.True(t, report.RootReadmeSubEnabled)
	require.Equal(t, 2, report.DuplicateRootReadmeCount)
	require.Equal(t, 2, report.HeadersWithEmbeddedAdsCount)
	// Same banner ad pasted into 2 directories must deduplicate to 1 promotion candidate!
	require.Len(t, report.DeduplicatedBannerPromos, 1)
	require.Equal(t, "NebulaCDN", report.DeduplicatedBannerPromos[0].TrackName)
	require.Equal(t, "https://sponsor.example/nebula", report.DeduplicatedBannerPromos[0].CTAUrl)
	require.Equal(t, "https://img.example/nebula-2x1.webp", report.DeduplicatedBannerPromos[0].Image)

	require.Equal(t, 2, report.HeadersWithPasswordsCount)
	require.Equal(t, 1, report.HeadersWithSourceNoteCount)

	var galAudit, threeDAudit *MetaRowAudit
	for i := range report.MetaAudits {
		switch report.MetaAudits[i].Path {
		case "/Galgames/0. 新汉化Galgame":
			galAudit = &report.MetaAudits[i]
		case "/3D":
			threeDAudit = &report.MetaAudits[i]
		}
	}
	require.NotNil(t, galAudit)
	require.Equal(t, []string{"rxmk", "OneTakt"}, galAudit.SuggestedPasswords)
	require.Equal(t, "收集自 [各汉化组发布页](https://bbs.example/list)", galAudit.SuggestedSourceNote)
	require.Equal(t, "请使用 7-Zip 解压分卷包。", galAudit.SuggestedRemainingHeader)

	require.NotNil(t, threeDAudit)
	require.Equal(t, []string{"acgdb.pw"}, threeDAudit.SuggestedPasswords)
	require.Equal(t, "若只有声音没有画面，请更换播放器。", threeDAudit.SuggestedRemainingHeader)

	require.Equal(t, "promotion:popup_ad", report.Announcement.SuggestedTarget)

	categories := make(map[string]bool)
	for _, f := range report.CustomizeFindings {
		categories[f.Category] = true
	}
	for _, expectedCat := range []string{
		"fragile_hope_css",
		"supply_chain_script",
		"heavy_legacy_script",
		"heavy_icon_stylesheet",
		"unused_modal_library",
		"dom_id_conflict",
		"scroll_repaint_bottleneck",
		"synthetic_load_timer",
		"hand_rolled_notice_modal",
	} {
		require.Truef(t, categories[expectedCat], "expected customize finding %q", expectedCat)
	}

	formatted := FormatModernMigrationReport(report)
	require.Contains(t, formatted, "Child duplicate root Readmes:   2")
	require.Contains(t, formatted, "1 unique banner creative(s)")
	require.Contains(t, formatted, "promotion:popup_ad")
}

func TestApplyModernMigrationWithBackupAndSQLite(t *testing.T) {
	oldConf := conf.Conf
	conf.Conf = conf.DefaultConfig(t.TempDir())
	t.Cleanup(func() { conf.Conf = oldConf })

	testDB, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "migrate.db")), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	db.Init(testDB)
	t.Cleanup(func() {
		op.Cache.ClearAll()
		db.Close()
	})

	rootMeta := &internalModel.Meta{Path: "/", Readme: "Global Root Readme", RSub: true}
	childMeta := &internalModel.Meta{
		Path:      "/ASMR",
		Header:    "来自 [DLsite 汉化组](https://dlsite.example)\n解压密码：asmr123 / asmr456",
		HeaderSub: true,
		Readme:    "Global Root Readme",
	}
	require.NoError(t, op.CreateMeta(rootMeta))
	require.NoError(t, op.CreateMeta(childMeta))

	metas, err := db.GetAllMetas()
	require.NoError(t, err)
	settings := map[string]string{
		conf.Announcement: "存储节点将于今晚 02:00 进行例行维护升级。",
	}

	report := AnalyzeModernMigration(metas, settings)
	require.Equal(t, "notice", report.Announcement.SuggestedTarget)

	backupFile := filepath.Join(t.TempDir(), "backup.json")
	require.NoError(t, writeMigrationBackup(backupFile, ModernMigrationBackup{Metas: metas}))
	stat, err := os.Stat(backupFile)
	require.NoError(t, err)
	require.Greater(t, stat.Size(), int64(20))

	applied, err := ApplyModernMigration(metas, settings, nil, nil, report)
	require.NoError(t, err)
	require.Equal(t, 1, applied.UpdatedMetas)
	require.Equal(t, 1, applied.CreatedNotices)

	resolved, err := op.GetNearestMeta("/ASMR/sub")
	require.NoError(t, err)
	require.Equal(t, "Global Root Readme", resolved.Readme)
	require.Equal(t, "来自 [DLsite 汉化组](https://dlsite.example)", resolved.SourceNote)
	require.Equal(t, []string{"asmr123", "asmr456"}, resolved.ArchivePasswords)

	storedChild, err := op.GetMetaById(childMeta.ID)
	require.NoError(t, err)
	require.Empty(t, storedChild.Readme, "duplicate child Readme cleared safely when root RSub=true")

	pubNotices, err := op.GetPublicNotices(time.Now())
	require.NoError(t, err)
	require.Len(t, pubNotices.Active, 1)
	require.Contains(t, pubNotices.Active[0].Content, "例行维护升级")
}
