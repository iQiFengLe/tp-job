package repository

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"tp-job/internal/domain"
)

var wsRe = regexp.MustCompile(`\s+`)

// normalizeSQL 归一化 sqlite_master 索引定义:去掉 IF NOT EXISTS、压缩空白。
func normalizeSQL(s string) string {
	s = strings.TrimSpace(wsRe.ReplaceAllString(s, " "))
	s = strings.ReplaceAll(s, "CREATE UNIQUE INDEX IF NOT EXISTS", "CREATE UNIQUE INDEX")
	s = strings.ReplaceAll(s, "CREATE INDEX IF NOT EXISTS", "CREATE INDEX")
	return s
}

// normalizeSQLiteDefault 规范化 PRAGMA table_info 的 dflt_value(SQLite 对字符串默认值的单双引号可能不同)。
func normalizeSQLiteDefault(v *string) string {
	if v == nil {
		return "<NULL>"
	}
	s := strings.TrimSpace(*v)
	if len(s) >= 2 && ((s[0] == '\'' && s[len(s)-1] == '\'') || (s[0] == '"' && s[len(s)-1] == '"')) {
		return "'" + s[1:len(s)-1] + "'"
	}
	return s
}

// dumpSchema 语义导出 sqlite 业务表结构(列序/类型/非空/默认值/主键 + 索引定义),
// 排除 sqlite_* 与 goose_db_version。与 migrate_mysql_test.go 同构:支持 0002+ ALTER TABLE
// 增量迁移后仍与 GORM AutoMigrate 保持精确的列级与索引级一致性守门。
func dumpSchema(t *testing.T, db *gorm.DB) string {
	t.Helper()
	var tables []string
	if err := db.Raw(`SELECT name FROM sqlite_master
		WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name != 'goose_db_version'
		ORDER BY name`).Scan(&tables).Error; err != nil {
		t.Fatalf("list sqlite tables: %v", err)
	}
	var b strings.Builder
	type colInfo struct {
		CID       int     `gorm:"column:cid"`
		Name      string  `gorm:"column:name"`
		Type      string  `gorm:"column:type"`
		NotNull   int     `gorm:"column:notnull"`
		DfltValue *string `gorm:"column:dflt_value"`
		PK        int     `gorm:"column:pk"`
	}
	for _, tbl := range tables {
		var cols []colInfo
		if err := db.Raw("PRAGMA table_info(`" + tbl + "`)").Scan(&cols).Error; err != nil {
			t.Fatalf("PRAGMA table_info(%s): %v", tbl, err)
		}
		for _, c := range cols {
			b.WriteString(fmt.Sprintf("col|%s|%d|%s|%s|%d|%s|%d\n",
				tbl, c.CID, c.Name, strings.ToLower(strings.TrimSpace(c.Type)),
				c.NotNull, normalizeSQLiteDefault(c.DfltValue), c.PK))
		}
	}
	type idxRow struct {
		Name string
		SQL  string
	}
	var idxs []idxRow
	if err := db.Raw(`SELECT name, sql FROM sqlite_master
		WHERE type = 'index' AND sql IS NOT NULL AND name NOT LIKE 'sqlite_%'
		ORDER BY name`).Scan(&idxs).Error; err != nil {
		t.Fatalf("list sqlite indexes: %v", err)
	}
	for _, r := range idxs {
		b.WriteString("idx|" + r.Name + "|" + normalizeSQL(r.SQL) + "\n")
	}
	return b.String()
}

// newDumpDB 开一个全新临时 sqlite 库,并在 t.Cleanup 关闭(避免 Windows 临时文件锁)。
func newDumpDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "d.db")), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	return db
}

// autoMigrateAll 在 db 上 AutoMigrate 全部 domain 表。
func autoMigrateAll(t *testing.T, db *gorm.DB) {
	t.Helper()
	if err := db.AutoMigrate(&domain.App{}, &domain.Job{}, &domain.Instance{}, &domain.Callback{}, &domain.AdminUser{}); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
}

// initBaselineV1 用 0001_init.sql 建出“老版本 AutoMigrate 库”(不含 goose_db_version 与 0002 新增列),
// 供 TestMigrateAdoptsExistingLib 验证接管老库并增量升级到最新版。
func initBaselineV1(t *testing.T, db *gorm.DB) {
	t.Helper()
	raw, err := fs.ReadFile(migrationsFS, "migrations/sqlite/0001_init.sql")
	if err != nil {
		t.Fatalf("read 0001_init.sql: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("db.DB(): %v", err)
	}
	if _, err := sqlDB.Exec(string(raw)); err != nil {
		t.Fatalf("exec 0001_init.sql: %v", err)
	}
}

// TestSchemaParitySQLite 守门:goose 全量迁移建出的 schema 必须与 GORM AutoMigrate 产物语义等价。
func TestSchemaParitySQLite(t *testing.T) {
	a := newDumpDB(t)
	autoMigrateAll(t, a)
	want := dumpSchema(t, a)

	b := newDumpDB(t)
	if err := migrateUp(b); err != nil {
		t.Fatalf("migrateUp: %v", err)
	}
	got := dumpSchema(t, b)

	if want != got {
		t.Fatalf("migrations 与 AutoMigrate 产物不一致(schema 漂移!):\n--- AutoMigrate ---\n%s\n--- migrateUp ---\n%s\n", want, got)
	}
}

// TestMigrateIdempotent 幂等性:同一库连跑两次 migrateUp,schema 应保持不变。
func TestMigrateIdempotent(t *testing.T) {
	db := newDumpDB(t)
	if err := migrateUp(db); err != nil {
		t.Fatalf("首次 migrateUp: %v", err)
	}
	first := dumpSchema(t, db)
	if err := migrateUp(db); err != nil {
		t.Fatalf("二次 migrateUp(应幂等): %v", err)
	}
	second := dumpSchema(t, db)
	if first != second {
		t.Fatalf("二次迁移后 schema 变化(应保持不变):\n--- 第一次 ---\n%s\n--- 第二次 ---\n%s\n", first, second)
	}
}

// TestMigrateAdoptsExistingLib 接管既有 0001 老库并增量升级到最新版本:数据不丢、结构对齐最新 AutoMigrate。
func TestMigrateAdoptsExistingLib(t *testing.T) {
	db := newDumpDB(t)
	initBaselineV1(t, db) // 模拟旧版本(0001 结构、无 goose_db_version)
	if err := db.Create(&domain.App{AppName: "adopt-test", Password: "x", Status: 1}).Error; err != nil {
		t.Fatalf("create app: %v", err)
	}
	if err := migrateUp(db); err != nil { // 新二进制接管并执行 0002 增量
		t.Fatalf("migrateUp 接管既有库: %v", err)
	}
	var n int64
	if err := db.Model(&domain.App{}).Count(&n).Error; err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("接管后数据丢失: want 1 app, got %d", n)
	}
	got := dumpSchema(t, db)
	ref := newDumpDB(t)
	autoMigrateAll(t, ref)
	want := dumpSchema(t, ref)
	if got != want {
		t.Fatalf("接管升级后 schema 与 AutoMigrate 产物不一致:\n--- AutoMigrate ---\n%s\n--- 接管后 ---\n%s\n", want, got)
	}
}
