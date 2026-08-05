package repository

import (
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// dumpMySQLSchema 从 information_schema dump 当前库的业务表结构(排除 goose_db_version),
// 序列化为逐行文本供逐字对比。列按 (表名, ordinal_position)、索引按 (表名, 索引名, SEQ_IN_INDEX)
// 排序——列序/索引内列序参与对比(同 sqlite 逐字守门语义),索引间的创建顺序不参与
// (baseline 内联 KEY 与 AutoMigrate 分步建索引顺序本就不同,语义等价)。
//
// 不走 SHOW CREATE TABLE 逐字对比:两种建表路径的 DDL 文本在键定义顺序/表选项格式上
// 天然有差异,而 information_schema 的列/索引视图正是"语义等价"的规范形式。
func dumpMySQLSchema(t *testing.T, db *gorm.DB) string {
	t.Helper()
	var b strings.Builder

	type colRow struct {
		Table    string  `gorm:"column:TABLE_NAME"`
		Name     string  `gorm:"column:COLUMN_NAME"`
		Type     string  `gorm:"column:COLUMN_TYPE"`
		Nullable string  `gorm:"column:IS_NULLABLE"`
		Default  *string `gorm:"column:COLUMN_DEFAULT"`
		Extra    string  `gorm:"column:EXTRA"`
	}
	var cols []colRow
	if err := db.Raw(`SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA
		FROM information_schema.columns
		WHERE table_schema = DATABASE() AND table_name != 'goose_db_version'
		ORDER BY TABLE_NAME, ORDINAL_POSITION`).Scan(&cols).Error; err != nil {
		t.Fatalf("dump information_schema.columns: %v", err)
	}
	for _, r := range cols {
		def := "<NULL>"
		if r.Default != nil {
			def = *r.Default
		}
		b.WriteString(strings.Join([]string{"col", r.Table, r.Name, r.Type, r.Nullable, def, r.Extra}, "|") + "\n")
	}

	type idxRow struct {
		Table     string `gorm:"column:TABLE_NAME"`
		Name      string `gorm:"column:INDEX_NAME"`
		NonUnique int    `gorm:"column:NON_UNIQUE"`
		Col       string `gorm:"column:COLUMN_NAME"`
	}
	var idxs []idxRow
	if err := db.Raw(`SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, COLUMN_NAME
		FROM information_schema.statistics
		WHERE table_schema = DATABASE() AND table_name != 'goose_db_version'
		ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX`).Scan(&idxs).Error; err != nil {
		t.Fatalf("dump information_schema.statistics: %v", err)
	}
	// 聚合同一索引的列(行序已是 SEQ_IN_INDEX,直接按出现序拼接)
	type idxKey struct{ table, name string }
	idxCols := map[idxKey][]string{}
	idxUnique := map[idxKey]int{}
	var idxOrder []idxKey
	for _, r := range idxs {
		k := idxKey{r.Table, r.Name}
		if _, seen := idxCols[k]; !seen {
			idxOrder = append(idxOrder, k)
			idxUnique[k] = r.NonUnique
		}
		idxCols[k] = append(idxCols[k], r.Col)
	}
	sort.Slice(idxOrder, func(i, j int) bool {
		if idxOrder[i].table != idxOrder[j].table {
			return idxOrder[i].table < idxOrder[j].table
		}
		return idxOrder[i].name < idxOrder[j].name
	})
	for _, k := range idxOrder {
		b.WriteString(strings.Join([]string{"idx", k.table, k.name,
			strconv.Itoa(idxUnique[k]), strings.Join(idxCols[k], ",")}, "|") + "\n")
	}
	return b.String()
}

// dropAllMySQLTables 清空当前库全部表(测试复用同一库顺序跑两条建表路径)。
func dropAllMySQLTables(t *testing.T, db *gorm.DB) {
	t.Helper()
	var tables []string
	if err := db.Raw("SHOW TABLES").Scan(&tables).Error; err != nil {
		t.Fatalf("SHOW TABLES: %v", err)
	}
	if err := db.Exec("SET FOREIGN_KEY_CHECKS=0").Error; err != nil {
		t.Fatalf("关外键检查: %v", err)
	}
	for _, tbl := range tables {
		if err := db.Exec("DROP TABLE IF EXISTS `" + tbl + "`").Error; err != nil {
			t.Fatalf("DROP TABLE %s: %v", tbl, err)
		}
	}
	if err := db.Exec("SET FOREIGN_KEY_CHECKS=1").Error; err != nil {
		t.Fatalf("开外键检查: %v", err)
	}
}

// TestSchemaParityMySQL 守门:mysql baseline 建出的 schema 必须与 GORM AutoMigrate 在真实
// mysql 上的产物等价(同 TestSchemaParitySQLite 之于 sqlite)。baseline 的类型映射是人工
// 对齐的,只有连真实实例才能验证 gorm mysql driver 的实际产物——sqlite 守门替代不了。
//
// 需真实 mysql 实例,TP_JOB_TEST_MYSQL_DSN 门控(格式同 config.yaml 的 database.mysql.dsn):
// CI 经 mysql:8 service 注入强制执行;本地未设则 skip(本地开发不强制装 mysql)。
// ⚠ 测试会 DROP 目标库全部表,务必指向一次性测试库,严禁指向生产/共享库。
func TestSchemaParityMySQL(t *testing.T) {
	dsn := os.Getenv("TP_JOB_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("未设 TP_JOB_TEST_MYSQL_DSN,跳过 mysql parity(CI 经 mysql:8 service 强制执行)")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("连接 mysql: %v", err)
	}
	if sqlDB, err := db.DB(); err == nil {
		t.Cleanup(func() { _ = sqlDB.Close() })
	}

	dropAllMySQLTables(t, db)
	autoMigrateAll(t, db)
	want := dumpMySQLSchema(t, db)

	dropAllMySQLTables(t, db)
	if err := migrateUp(db); err != nil {
		t.Fatalf("migrateUp: %v", err)
	}
	got := dumpMySQLSchema(t, db)

	if want != got {
		t.Fatalf("mysql baseline 与 AutoMigrate 产物不一致(schema 漂移!):\n--- AutoMigrate ---\n%s\n--- migrateUp ---\n%s\n", want, got)
	}
}
