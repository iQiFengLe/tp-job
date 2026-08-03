// Package repository 是 domain model 的仓储层(App/Job/Instance CRUD)。
//
// 由调用方(main.go / 测试)负责打开 db,经 FromDB 构建——便于 SQLite 单写者模型下
// 统一连接管理。
package repository

import (
	"gorm.io/gorm"
)

// Store domain 仓储聚合。
type Store struct {
	DB        *gorm.DB
	Driver    string // 数据库驱动类型(sqlite/mysql),用于 health 接口展示
	App       AppStore
	Job       JobStore
	Instance  InstanceStore
	Callback  CallbackStore
	AdminUser AdminUserStore
}

// FromDB 基于已打开的 gorm.DB 构建仓储,并执行 goose 版本化迁移(建表 / 接管既有库 /
// 增量升级,见 migrate.go)。替代旧的 AutoMigrate——后者只能加列,无法改/删列或改索引,
// 是生产 schema 演进的隐患。
func FromDB(db *gorm.DB) (*Store, error) {
	if err := migrateUp(db); err != nil {
		return nil, err
	}
	s := &Store{DB: db}
	s.App = AppStore{db: db}
	s.Job = JobStore{db: db}
	s.Instance = InstanceStore{db: db}
	s.Callback = CallbackStore{db: db}
	s.AdminUser = AdminUserStore{db: db}
	return s, nil
}
