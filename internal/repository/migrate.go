package repository

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log"

	"github.com/pressly/goose/v3"
	"gorm.io/gorm"
)

//go:embed all:migrations
var migrationsFS embed.FS

// migrateUp 用 goose 把数据库迁移到最新版本,替代旧的 db.AutoMigrate 建表路径。
//
// 按底层驱动(gorm Dialector 名)选 migrations/{sqlite,mysql} 子目录并配对应方言。
//   - sqlite → goose.DialectSQLite3
//   - mysql  → goose.DialectMySQL
//
// 既有 AutoMigrate 库靠 baseline 里的 CREATE TABLE IF NOT EXISTS 幂等接管(表已存在则
// 静默跳过、首次登记版本);全新库正常建表。两条路径在此汇合,不依赖版本表戏法。
// 后续 schema 变更(加/改/删列、改索引——AutoMigrate 做不到)走增量迁移脚本,版本化、可审计。
func migrateUp(db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("migrate: 获取底层 *sql.DB: %w", err)
	}
	driver := db.Dialector.Name()
	dialect, err := dialectFor(driver)
	if err != nil {
		return err
	}
	fsys, err := fs.Sub(migrationsFS, "migrations/"+driver)
	if err != nil {
		return fmt.Errorf("migrate: embed 子树 migrations/%s: %w", driver, err)
	}

	logAdoptionState(sqlDB, dialect) // 纯诊断日志,不参与控制流

	provider, err := goose.NewProvider(dialect, sqlDB, fsys)
	if err != nil {
		return fmt.Errorf("migrate: 创建 goose provider: %w", err)
	}
	// 不调 provider.Close()——goose 的 Close 会关闭传入的 *sql.DB,而该连接后续还要供 Store 查询用。
	// provider 是一次性对象,Up 完即弃,由 GC 回收。

	if _, err := provider.Up(context.Background()); err != nil {
		var pe *goose.PartialError
		if errors.As(err, &pe) {
			return fmt.Errorf("migrate: 已应用 %d 条后失败: %w", len(pe.Applied), pe.Err)
		}
		return fmt.Errorf("migrate up: %w", err)
	}
	return nil
}

// dialectFor 把 gorm Dialector 名映射到 goose 方言常量。子目录名与 Dialector 名一致
// (glebarez/sqlite 返回 "sqlite"、gorm mysql 返回 "mysql"),fs.Sub 直接复用,无需额外映射。
func dialectFor(name string) (goose.Dialect, error) {
	switch name {
	case "sqlite":
		return goose.DialectSQLite3, nil
	case "mysql":
		return goose.DialectMySQL, nil
	default:
		return "", fmt.Errorf("migrate: 不支持的驱动 %q(仅 sqlite/mysql)", name)
	}
}

// logAdoptionState 输出本次启动的迁移场景日志(增量 / 接管既有 AutoMigrate 库 / 全新库),
// 便于运维辨认。幂等 baseline 已保证正确,此函数不参与控制流——即便侦测写错,migrateUp 仍自洽。
func logAdoptionState(sqlDB *sql.DB, dialect goose.Dialect) {
	hasVersion := tableExists(sqlDB, dialect, "goose_db_version")
	hasJob := tableExists(sqlDB, dialect, "job")
	switch {
	case hasVersion:
		log.Printf("[migrate] 增量应用新版本")
	case hasJob:
		log.Printf("[migrate] 接管既有 AutoMigrate 库(baseline 幂等跳过,首次登记版本)")
	default:
		log.Printf("[migrate] 全新库,执行 baseline")
	}
}

// tableExists 跨驱动查表是否存在。
func tableExists(sqlDB *sql.DB, dialect goose.Dialect, name string) bool {
	var q string
	if dialect == goose.DialectSQLite3 {
		q = "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1"
	} else {
		q = "SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=? LIMIT 1"
	}
	var x int
	return sqlDB.QueryRow(q, name).Scan(&x) == nil
}
