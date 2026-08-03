package repository

import (
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"tp-job/internal/domain"
)

var wsRe = regexp.MustCompile(`\s+`)

// normalizeSQL 归一化 sqlite_master 的 sql:去掉 IF NOT EXISTS(baseline 特有)、压缩空白。
// 使 baseline 的 "CREATE TABLE IF NOT EXISTS" 与 AutoMigrate 的 "CREATE TABLE" 对齐后可逐字对比。
func normalizeSQL(s string) string {
	s = strings.TrimSpace(wsRe.ReplaceAllString(s, " "))
	s = strings.ReplaceAll(s, "CREATE TABLE IF NOT EXISTS", "CREATE TABLE")
	s = strings.ReplaceAll(s, "CREATE UNIQUE INDEX IF NOT EXISTS", "CREATE UNIQUE INDEX")
	s = strings.ReplaceAll(s, "CREATE INDEX IF NOT EXISTS", "CREATE INDEX")
	return s
}

// dumpSchema 查询 db 的 sqlite_master,返回归一化后的 schema 描述(每行 "type|name|sql")。
// 排除 sqlite_*(含 sqlite_sequence)与 goose_db_version。按 (type,name) 排序,保证两侧可逐行对比。
func dumpSchema(t *testing.T, db *gorm.DB) string {
	t.Helper()
	type row struct {
		Type string
		Name string
		SQL  string
	}
	var rows []row
	if err := db.Raw(`SELECT type, name, sql FROM sqlite_master
		WHERE type IN ('table','index') AND sql IS NOT NULL
		AND name NOT LIKE 'sqlite_%' AND name != 'goose_db_version'
		ORDER BY type, name`).Scan(&rows).Error; err != nil {
		t.Fatalf("dump sqlite_master: %v", err)
	}
	var b strings.Builder
	for _, r := range rows {
		b.WriteString(r.Type + "|" + r.Name + "|" + normalizeSQL(r.SQL) + "\n")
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

// autoMigrateAll 在 db 上 AutoMigrate 全部 domain 表(模拟旧二进制的建表路径)。
func autoMigrateAll(t *testing.T, db *gorm.DB) {
	t.Helper()
	if err := db.AutoMigrate(&domain.App{}, &domain.Job{}, &domain.Instance{}, &domain.Callback{}, &domain.AdminUser{}); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
}

// TestSchemaParitySQLite 守门:goose baseline 建出的 schema 必须与 GORM AutoMigrate 产物逐字等价。
// 既有 AutoMigrate 库靠 baseline 幂等接管(IF NOT EXISTS 跳过)——若两者不一致,接管后老库与新库
// schema 静默漂移 → 运行时错误。此测试是 baseline 漂移的唯一防线。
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
		t.Fatalf("baseline 与 AutoMigrate 产物不一致(schema 漂移!):\n--- AutoMigrate ---\n%s\n--- migrateUp ---\n%s\n", want, got)
	}
}

// TestMigrateIdempotent 幂等性:同一库连跑两次 migrateUp,schema 应保持不变
// (第二次全是 IF NOT EXISTS 跳过)。覆盖"全新库重启"与"无增量时重复启动"。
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

// TestMigrateAdoptsExistingLib 接管既有 AutoMigrate 库:先 AutoMigrate 建表 + 写数据
// (模拟旧二进制),再 migrateUp(模拟升级到 goose 版)。数据不丢、表结构对齐 AutoMigrate 产物。
func TestMigrateAdoptsExistingLib(t *testing.T) {
	db := newDumpDB(t)
	autoMigrateAll(t, db) // 旧二进制建表
	if err := db.Create(&domain.App{AppName: "adopt-test", Password: "x", Status: 1}).Error; err != nil {
		t.Fatalf("create app: %v", err)
	}
	if err := migrateUp(db); err != nil { // 新二进制接管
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
		t.Fatalf("接管后 schema 与 AutoMigrate 产物不一致:\n--- AutoMigrate ---\n%s\n--- 接管后 ---\n%s\n", want, got)
	}
}
