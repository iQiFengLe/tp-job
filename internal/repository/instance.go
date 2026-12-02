package repository

import (
	"time"
	"unicode/utf8"

	"gorm.io/gorm"

	"tp-job/internal/domain"
)

// maxTextBytes 保护 MySQL TEXT(65,535 字节)列在严格模式下不因超大 result/progress_message 报 Error 1406 回滚事务。
const maxTextBytes = 60000

func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes || maxBytes <= 0 {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

type InstanceStore struct{ db *gorm.DB }

// Create 创建实例(状态/参数等由调用方在 ins 指定)。
func (s InstanceStore) Create(ins *domain.Instance) error {
	return s.db.Create(ins).Error
}

// Get 按主键 id。
func (s InstanceStore) Get(id int64) (*domain.Instance, error) {
	var ins domain.Instance
	if err := s.db.Where("id = ?", id).First(&ins).Error; err != nil {
		return nil, err
	}
	return &ins, nil
}

// GetLatestByRoot 按逻辑触发链首 rootID 查该重试链最新实例(包含链首自身:root_instance_id=0 的首实例)。
// 同链实例按自增主键 ID 排序即时间序,取 id 最大者。rootID<=0 返回 gorm.ErrRecordNotFound。
func (s InstanceStore) GetLatestByRoot(rootID int64) (*domain.Instance, error) {
	if rootID <= 0 {
		return nil, gorm.ErrRecordNotFound
	}
	var ins domain.Instance
	if err := s.db.Where("id = ? OR root_instance_id = ?", rootID, rootID).
		Order("id DESC").First(&ins).Error; err != nil {
		return nil, err
	}
	return &ins, nil
}

// MarkDispatched 实例派发成功:单条原子 UPDATE 置 waiting_receive + 绑定承接 worker + start_time。
// 仅当 status = queued 时生效(防覆盖并发已终态或已 running 实例,也不留下终态实例的 worker_address 脏字段)。
func (s InstanceStore) MarkDispatched(id int64, workerAddress string) (int64, error) {
	res := s.db.Model(&domain.Instance{}).
		Where("id = ? AND status = ?", id, domain.StatusQueued).
		Updates(map[string]any{
			"worker_address": workerAddress,
			"start_time":     time.Now(),
			"status":         domain.StatusWaitingReceive,
		})
	return res.RowsAffected, res.Error
}

// InstanceFilter 实例列表过滤。
type InstanceFilter struct {
	AppID    int64
	JobID    int64
	Status   string
	StatusIn []string // 多状态 OR 查询(非空时与 Status 叠加)
	RootID   int64    // 按归属分组过滤(可选)
	Page     int
	Size     int
}

// List 按过滤条件分页查询(按 created_at DESC)。
func (s InstanceStore) List(f InstanceFilter) ([]domain.Instance, int64, error) {
	var list []domain.Instance
	var total int64
	q := s.db.Model(&domain.Instance{})
	if f.AppID > 0 {
		q = q.Where("app_id = ?", f.AppID)
	}
	if f.JobID > 0 {
		q = q.Where("job_id = ?", f.JobID)
	}
	if f.Status != "" {
		q = q.Where("status = ?", f.Status)
	}
	if len(f.StatusIn) > 0 {
		q = q.Where("status IN ?", f.StatusIn)
	}
	if f.RootID > 0 {
		q = q.Where("(id = ? OR root_instance_id = ?)", f.RootID, f.RootID)
	}
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	page, size := f.Page, f.Size
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = 20
	}
	if err := q.Order("created_at DESC, id DESC").Offset((page - 1) * size).Limit(size).Find(&list).Error; err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

// resultFields 构造 UpdateResult 路径(终态守护写)的字段集:终态写 end_time;
// queued 解绑 worker(worker 回报 WAITING_DISPATCH=1 表示无法处理,清 worker_address + start_time
// 使其可重新选址派发;否则绑定仍指向无法处理的 worker,重派时可能再次选中)。
// UpdateResult 与 UpdateResultWithCallback 共用,避免终态/解绑规则双事实源。
func resultFields(status, result string) map[string]any {
	fields := map[string]any{"status": status}
	if result != "" {
		fields["result"] = truncateUTF8Bytes(result, maxTextBytes)
	}
	if domain.StatusTerminal(status) {
		fields["end_time"] = time.Now()
	}
	if status == domain.StatusQueued {
		fields["worker_address"] = nil
		fields["start_time"] = nil
	}
	return fields
}

// forceStatusFields 构造 SetStatus 路径(管理员强制,无守护)的字段集:终态写 end_time,
// 非终态清 end_time(复活)。SetStatus 与 SetStatusWithCallback 共用。
func forceStatusFields(status, result string) map[string]any {
	fields := map[string]any{"status": status}
	if result != "" {
		fields["result"] = truncateUTF8Bytes(result, maxTextBytes)
	}
	if domain.StatusTerminal(status) {
		fields["end_time"] = time.Now()
	} else {
		fields["end_time"] = nil  // 复活:清空 end_time
		fields["duration_ms"] = 0 // 复活:清空旧耗时(重新执行后由终态写入重算)
	}
	return fields
}

// durationMillisFor 读实例当前 start_time/trigger_time,算 now 相对的执行耗时(毫秒),供终态写入注入。
// start_time 派发时设置;为空(异常/迁移脏数据)退到 trigger_time;零值或负值兜底 0。纯 Go 算——项目 sqlite/mysql
// 双驱动,不能用 julianday/TIMESTAMPDIFF 等方言函数。
func (s InstanceStore) durationMillisFor(db *gorm.DB, id int64, now time.Time) int64 {
	var cur domain.Instance
	if err := db.Select("start_time, trigger_time").Where("id = ?", id).First(&cur).Error; err != nil {
		return 0
	}
	base := cur.TriggerTime
	if cur.StartTime != nil {
		base = *cur.StartTime
	}
	if base.IsZero() {
		return 0
	}
	if d := now.Sub(base).Milliseconds(); d > 0 {
		return d
	}
	return 0
}

// UpdateResult 写入状态/结果(终态不可回退守护:仅当前非终态时才更新,worker 乱序/迟到上报不覆盖既有终态)。
// 终态顺带写 duration_ms:resultFields 已置 end_time=now,此处取该 now 算执行耗时一并写入。
func (s InstanceStore) UpdateResult(id int64, status, result string) error {
	fields := resultFields(status, result)
	if domain.StatusTerminal(status) {
		if now, ok := fields["end_time"].(time.Time); ok {
			fields["duration_ms"] = s.durationMillisFor(s.db, id, now)
		}
	}
	return s.db.Model(&domain.Instance{}).
		Where("id = ? AND status NOT IN ?", id, domain.TerminalStatuses()).
		Updates(fields).Error
}

// SetStatus 强制写入状态(管理员纠错,不守护终态,可把终态实例复活或改终态)。
// 终态写 duration_ms(同 UpdateResult);非终态(复活)forceStatusFields 已清 duration。
func (s InstanceStore) SetStatus(id int64, status, result string) error {
	fields := forceStatusFields(status, result)
	if domain.StatusTerminal(status) {
		if now, ok := fields["end_time"].(time.Time); ok {
			fields["duration_ms"] = s.durationMillisFor(s.db, id, now)
		}
	}
	return s.db.Model(&domain.Instance{}).Where("id = ?", id).Updates(fields).Error
}

// SetNextRetryTime 设定 DB 驱动重试到点时间。
func (s InstanceStore) SetNextRetryTime(id int64, t time.Time) error {
	return s.db.Model(&domain.Instance{}).Where("id = ?", id).Update("next_retry_time", t).Error
}

// ClearNextRetryTime 原子清重试标记(去重):仅当非空时清,返回是否抢到。
func (s InstanceStore) ClearNextRetryTime(id int64) (bool, error) {
	res := s.db.Model(&domain.Instance{}).Where("id = ? AND next_retry_time IS NOT NULL", id).
		Update("next_retry_time", nil)
	return res.RowsAffected > 0, res.Error
}

// UpdatePriority 调整 queued 实例优先级;WHERE status=queued 守护(防误改已派发实例),非 queued
// (rows==0)由调用方处理。纯 CRUD 无校验;仅写 priority 单列,与 ClearNextRetryTime 同构。
func (s InstanceStore) UpdatePriority(id int64, priority int) (int64, error) {
	res := s.db.Model(&domain.Instance{}).
		Where("id = ? AND status = ?", id, domain.StatusQueued).
		Update("priority", priority)
	return res.RowsAffected, res.Error
}

// statusCountRow GROUP BY status 的计数行(CountByStatus 专用)。
type statusCountRow struct {
	Status string
	Count  int64
}

// CountByStatus 统计 app 下实例按状态分组的计数,返回 by_status + total。
// since 非零时仅统计 trigger_time >= since 的窗口(管理端"近 N 小时"概览);零值=全量。
// 供实例统计接口,替代前端"拉最近一批实例自行聚合"(超批大小即不准)。只读查询,无事务。
func (s InstanceStore) CountByStatus(appID int64, since time.Time) (map[string]int64, int64, error) {
	q := s.db.Model(&domain.Instance{}).Where("app_id = ?", appID)
	if !since.IsZero() {
		q = q.Where("trigger_time >= ?", since)
	}
	var rows []statusCountRow
	if err := q.Select("status, COUNT(*) AS count").Group("status").Scan(&rows).Error; err != nil {
		return nil, 0, err
	}
	by := make(map[string]int64, len(rows))
	var total int64
	for _, r := range rows {
		by[r.Status] = r.Count
		total += r.Count
	}
	return by, total, nil
}

// ListRetryDue failed/timeout 且 next_retry_time 到期的实例,供 RetryPump 扫描(两者皆可重试)。
func (s InstanceStore) ListRetryDue(now time.Time, limit int) ([]domain.Instance, error) {
	var list []domain.Instance
	if limit <= 0 {
		limit = 500
	}
	err := s.db.Where("status IN ? AND next_retry_time IS NOT NULL AND next_retry_time <= ?",
		[]string{domain.StatusFailed, domain.StatusTimeout}, now).
		Order("next_retry_time ASC").Limit(limit).Find(&list).Error
	return list, err
}

// ListGeneralizedActive 已派发但未终结(waiting_receive/running),供 reaper / 启动恢复扫描。
// limit<=0 取默认上限,避免活跃实例极多时单轮全表扫打爆;调用方应批量预加载 job 消除 N+1。
// 按 start_time 升序:stallReason 的超时判定亦基于 start_time,卡得最久(最可能 stalled)的实例
// 优先落在 limit 窗口内——无 ORDER BY 时 DB 返回物理顺序,活跃数 > limit 时可能让不可回收的长任务
// 占满窗口,而真正 stalled 的实例(start_time 更小)反被截断漏扫。waiting/running 实例派发即设
// start_time,非空,无需考虑 NULL 排序。
//
// olderThan 非零时仅返回 start_time < olderThan 的实例:RecoverStaleActive 据此只清理"重启前
// 已超 grace"的实例(大概率真失联),近期活跃实例交 reaper 按真实失联(心跳/TimeoutSec)判定——
// 避免重启即批量失败转移仍在正常执行的长任务。reaper 调用传 time.Time{}(零值=不限)。
func (s InstanceStore) ListGeneralizedActive(olderThan time.Time, limit int) ([]domain.Instance, error) {
	if limit <= 0 {
		limit = 500
	}
	var list []domain.Instance
	q := s.db.Where("status IN ?", []string{domain.StatusWaitingReceive, domain.StatusRunning})
	if !olderThan.IsZero() {
		// NULL start_time(异常/迁移脏数据,正常派发实例必设)视为超期一并清理,避免滞留。
		q = q.Where("start_time < ? OR start_time IS NULL", olderThan)
	}
	err := q.Order("start_time ASC").Limit(limit).Find(&list).Error
	return list, err
}

// ListQueued 返回 status=queued 的实例(任意 trigger_type:manual/auto/retry),供调度器启动恢复。
// 手动优先队列是纯内存,重启即丢;queued 实例不被 reaper(只看 waiting_receive/running)/
// RetryPump(只看 failed)捞,需在启动时重新入队,否则永久滞留。auto/retry 触发路径在
// Create(queued) 与 Dispatch 之间崩溃也会残留 queued,故恢复不再限定 trigger_type。
// limit>0 限制单次扫描量(防极端积压重启时一次性 load 打爆内存);调用方据 len==limit 判断是否还有剩余。
func (s InstanceStore) ListQueued(limit int) ([]domain.Instance, error) {
	var list []domain.Instance
	q := s.db.Where("status = ?", domain.StatusQueued).Order("trigger_time ASC, id ASC")
	if limit > 0 {
		q = q.Limit(limit)
	}
	err := q.Find(&list).Error
	return list, err
}

// ListUnboundQueued 返回 queued 且 worker_address=null 且距上次更新超过阈值的实例。
// 用于 reaper 扫描"worker 无法处理已解绑"的实例:worker 回报 WAITING_DISPATCH(1→queued)
// 表示无法处理(资源不足/依赖缺失),UpdateResult 会解绑 worker_address。该方法捞出这些实例,
// 由 reaper 转 failed 触发重试(有 RetryCount 的会重派,无的定格 failed)。
//
// 仅回收 trigger_type 为 auto/retry 的实例:这两类不会"排队等槽"(auto 定时触发 tryAcquire
// 失败即跳过本次;retry 槽满走 SetNextRetryTime),故无 worker_address 的 queued 必为派发后被解绑。
// manual 实例由 SubmitManualDelayed 落库后进内存优先队列等 MaxConcurrency 槽,等槽期间 updated_at
// 不刷新且 worker_address 为空——若纳入回收会被误杀(并发打满时 30s 后转 failed,RetryCount=0 则丢失、
// >0 则重复执行)。manual 派发后被解绑的极少见边界(可手动 stop 处理),不在此自动回收。
//
// worker_address 为空串或 NULL 都算解绑(GORM Updates 空串不写 NULL);
// updated_at < staleTime 避免误杀刚解绑的实例。按 updated_at ASC:卡得最久的优先处理。limit 500 防单轮全表扫打爆。
func (s InstanceStore) ListUnboundQueued(staleThreshold time.Duration) ([]domain.Instance, error) {
	var list []domain.Instance
	staleTime := time.Now().Add(-staleThreshold)
	err := s.db.Where(
		"status = ? AND trigger_type IN ? AND (worker_address IS NULL OR worker_address = '') AND updated_at < ?",
		domain.StatusQueued, []string{"auto", "retry"}, staleTime,
	).Order("updated_at ASC").Limit(500).Find(&list).Error
	return list, err
}

// ===== 状态变更 + 回调(同事务) =====
//
// *WithCallback 系列在写实例状态的同事务内顺带插入一条 callback 记录。build 是闭包:接收 tx 内
// UPDATE 后 SELECT 出的最新实例行,返回待入库的 callback。闭包拿 latest 构造 payload,保证快照
// 是事件瞬间 DB 真实值(避免"读快照构造 cb 期间并发改 DB"的 TOCTOU 致 payload stale)。返回
// RowsAffected:status 实际变化(匹配 WHERE)才 >0,调用方据此判断是否真事件。
//
// ⚠ build 闭包在事务内执行,严禁内部用根 db(s.st.* / 任何非 tx 的 DB 句柄)再查——会从连接池
// 拿到另一条连接,该查询不在本事务内,读不到事务未提交的数据,破坏隔离/TOCTOU(MaxOpenConns=1 时代
// 是直接死锁——唯一连接被事务占着自己等自己,曾因 statusCallback 闭包内 s.st.Job.Get 导致
// reportInstanceStatus 一触发即整服务卡死;现多连接虽不再卡死,但读旧值更隐蔽)。闭包需要的数据(如 job)
// 必须在事务外预查,通过闭包变量传入,闭包内只用 latest(tx 给的)+ 预查值构造 callback。
//
// build==nil(回调未启用 Noop)时:CreateWithCallback/MarkDispatchedWithCallback/SetStatusWithCallback
// 走原无回调快捷路径(免事务开销);UpdateResultWithCallback/FailDispatchWithCallback 仍走事务以返回
// 真实 RowsAffected(reaper/recover/failDispatch 据此判断实例是否已被并发终结),rows>0 且 build==nil
// 时不插 cb。build(latest)==nil(job 无 callback_url)亦不插 cb(走事务但无 cb 写入)。

// CreateWithCallback 创建实例;build 非 nil 时在 Create 后(ins 已含自增 ID,作为 latest)调用,
// 同事务插入回调。用 build 闭包而非预构造 cb:保证 payload 快照里的 instance 字段是 Create 后真实值。
func (s InstanceStore) CreateWithCallback(ins *domain.Instance, build func(latest *domain.Instance) *domain.Callback) error {
	if build == nil {
		return s.db.Create(ins).Error
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(ins).Error; err != nil {
			return err
		}
		cb := build(ins) // ins 已由 Create 填充,作为 latest
		if cb == nil {
			return nil
		}
		cb.InstanceID = ins.ID
		return tx.Create(cb).Error
	})
}

// MarkDispatchedWithCallback 置 waiting_receive;单条原子 UPDATE(WHERE status=queued),
// status 真变化(rows>0)且 build(latest) 非 nil 才插回调。
func (s InstanceStore) MarkDispatchedWithCallback(id int64, workerAddress string, build func(latest *domain.Instance) *domain.Callback) (int64, error) {
	if build == nil {
		return s.MarkDispatched(id, workerAddress) // 无回调走原路径,免事务开销(返回真实 rows)
	}
	var rows int64
	err := s.db.Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&domain.Instance{}).
			Where("id = ? AND status = ?", id, domain.StatusQueued).
			Updates(map[string]any{
				"worker_address": workerAddress,
				"start_time":     time.Now(),
				"status":         domain.StatusWaitingReceive,
			})
		if res.Error != nil {
			return res.Error
		}
		rows = res.RowsAffected
		if rows == 0 {
			return nil // 已终态或已派发,守护未改
		}
		var latest domain.Instance
		if err := tx.Where("id = ?", id).First(&latest).Error; err != nil {
			return err
		}
		cb := build(&latest)
		if cb == nil {
			return nil
		}
		cb.InstanceID = id
		return tx.Create(cb).Error
	})
	return rows, err
}

// UpdateResultWithCallback 写状态/结果(终态守护);status 真变化(rows>0)且 build(latest) 非 nil 才插回调。
// 始终走事务(即便 build==nil)以返回真实 RowsAffected——reaper/recover 据此判断实例是否已被并发终结,
// 不能早返回到不返回 rows 的 UpdateResult 快路径。
func (s InstanceStore) UpdateResultWithCallback(id int64, status, result string, build func(latest *domain.Instance) *domain.Callback) (int64, error) {
	return s.UpdateResultWithProgressAndCallback(id, status, result, nil, nil, build)
}

// UpdateResultWithProgressAndCallback 写状态/结果并可选附带进度与进度说明(终态守护);
// rows>0 且 build(latest) 非 nil 时同事务插入回调。
func (s InstanceStore) UpdateResultWithProgressAndCallback(id int64, status, result string, progress *float64, progressMsg *string, build func(latest *domain.Instance) *domain.Callback) (int64, error) {
	var rows int64
	err := s.db.Transaction(func(tx *gorm.DB) error {
		fields := resultFields(status, result)
		if progress != nil {
			fields["progress"] = *progress
		}
		if progressMsg != nil {
			fields["progress_message"] = truncateUTF8Bytes(*progressMsg, maxTextBytes)
		}
		if domain.StatusTerminal(status) {
			if now, ok := fields["end_time"].(time.Time); ok {
				fields["duration_ms"] = s.durationMillisFor(tx, id, now)
			}
		}
		res := tx.Model(&domain.Instance{}).
			Where("id = ? AND status NOT IN ?", id, domain.TerminalStatuses()).
			Updates(fields)
		if res.Error != nil {
			return res.Error
		}
		rows = res.RowsAffected
		if rows == 0 || build == nil {
			return nil
		}
		var latest domain.Instance
		if err := tx.Where("id = ?", id).First(&latest).Error; err != nil {
			return err
		}
		cb := build(&latest)
		if cb == nil {
			return nil
		}
		cb.InstanceID = id
		return tx.Create(cb).Error
	})
	return rows, err
}

// UpdateProgressWithCallback 仅更新非终态实例的进度(及可选 progress_message / result),不改 status。
// 终态守护:已终态则 rows=0 且不插回调。build 非 nil 且 rows>0 时同事务插入回调(event_status="progress")。
func (s InstanceStore) UpdateProgressWithCallback(id int64, progress float64, progressMsg, result *string, build func(latest *domain.Instance) *domain.Callback) (int64, error) {
	var rows int64
	err := s.db.Transaction(func(tx *gorm.DB) error {
		fields := map[string]any{
			"progress": progress,
		}
		if progressMsg != nil {
			fields["progress_message"] = truncateUTF8Bytes(*progressMsg, maxTextBytes)
		}
		if result != nil {
			fields["result"] = truncateUTF8Bytes(*result, maxTextBytes)
		}
		res := tx.Model(&domain.Instance{}).
			Where("id = ? AND status NOT IN ?", id, domain.TerminalStatuses()).
			Updates(fields)
		if res.Error != nil {
			return res.Error
		}
		rows = res.RowsAffected
		if rows == 0 || build == nil {
			return nil
		}
		var latest domain.Instance
		if err := tx.Where("id = ?", id).First(&latest).Error; err != nil {
			return err
		}
		cb := build(&latest)
		if cb == nil {
			return nil
		}
		cb.InstanceID = id
		return tx.Create(cb).Error
	})
	return rows, err
}

// FailDispatchWithCallback 派发失败善后专用:置 failed + 清 worker_address/start_time + end_time,
// status 真变化(rows>0)且 build(latest) 非 nil 才插回调。始终走事务以返回真实 RowsAffected
// (failDispatch 据此决定是否 scheduleRetry)。终态守护:并发 stop/cancel 已置终态时 rows=0,不覆盖。
//
// 清 worker 绑定是因为派发失败(选后即绑下 Send 失败时 worker_address 已先于 POST commit),
// 该绑定无意义且会误导(展示一个 failed 实例仍指向某 worker);与 worker 回报 failed(保留
// worker_address 供审计"哪个 worker 执行失败")路径区分,故不复用 UpdateResultWithCallback。
func (s InstanceStore) FailDispatchWithCallback(id int64, reason string, build func(latest *domain.Instance) *domain.Callback) (int64, error) {
	var rows int64
	err := s.db.Transaction(func(tx *gorm.DB) error {
		fields := map[string]any{
			"status":         domain.StatusFailed,
			"worker_address": nil,
			"start_time":     nil,
			"end_time":       time.Now(),
		}
		if reason != "" {
			fields["result"] = truncateUTF8Bytes(reason, maxTextBytes)
		}
		res := tx.Model(&domain.Instance{}).
			Where("id = ? AND status NOT IN ?", id, domain.TerminalStatuses()).
			Updates(fields)
		if res.Error != nil {
			return res.Error
		}
		rows = res.RowsAffected
		if rows == 0 || build == nil {
			return nil
		}
		var latest domain.Instance
		if err := tx.Where("id = ?", id).First(&latest).Error; err != nil {
			return err
		}
		cb := build(&latest)
		if cb == nil {
			return nil
		}
		cb.InstanceID = id
		return tx.Create(cb).Error
	})
	return rows, err
}

// MarkSkippedWithCallback 排队等待超时专用:queued → skipped。rows>0 且 build(latest) 非 nil 才插回调。
//
// 守卫用 status='queued' 而非"非终态":扫超时(reaper)与派发(queued→waiting_receive)并发时,
// 宽守卫会把已被并发派发的实例从 waiting_receive 误标 skipped——实例已在 worker 上执行,
// 本地却定格 skipped 且无人再推进(不可重试),任务静默丢失。窄守卫下该竞态 rows=0,派发胜出。
// 终态写入复用 resultFields(end_time + duration_ms;StartTime 为 nil 时 duration 自 TriggerTime
// 起算,恰好=排队等待时长)。
func (s InstanceStore) MarkSkippedWithCallback(id int64, reason string, build func(latest *domain.Instance) *domain.Callback) (int64, error) {
	var rows int64
	err := s.db.Transaction(func(tx *gorm.DB) error {
		fields := resultFields(domain.StatusSkipped, reason)
		if now, ok := fields["end_time"].(time.Time); ok {
			fields["duration_ms"] = s.durationMillisFor(tx, id, now)
		}
		res := tx.Model(&domain.Instance{}).
			Where("id = ? AND status = ?", id, domain.StatusQueued).
			Updates(fields)
		if res.Error != nil {
			return res.Error
		}
		rows = res.RowsAffected
		if rows == 0 || build == nil {
			return nil
		}
		var latest domain.Instance
		if err := tx.Where("id = ?", id).First(&latest).Error; err != nil {
			return err
		}
		cb := build(&latest)
		if cb == nil {
			return nil
		}
		cb.InstanceID = id
		return tx.Create(cb).Error
	})
	return rows, err
}

// SetStatusWithCallback 强制写状态(无守护);rows>0 且 build(latest) 非 nil 才插回调。
func (s InstanceStore) SetStatusWithCallback(id int64, status, result string, build func(latest *domain.Instance) *domain.Callback) (int64, error) {
	if build == nil {
		fields := forceStatusFields(status, result)
		if domain.StatusTerminal(status) {
			if now, ok := fields["end_time"].(time.Time); ok {
				fields["duration_ms"] = s.durationMillisFor(s.db, id, now)
			}
		}
		res := s.db.Model(&domain.Instance{}).Where("id = ?", id).Updates(fields)
		return res.RowsAffected, res.Error
	}
	var rows int64
	err := s.db.Transaction(func(tx *gorm.DB) error {
		fields := forceStatusFields(status, result)
		if domain.StatusTerminal(status) {
			if now, ok := fields["end_time"].(time.Time); ok {
				fields["duration_ms"] = s.durationMillisFor(tx, id, now)
			}
		}
		res := tx.Model(&domain.Instance{}).Where("id = ?", id).Updates(fields)
		if res.Error != nil {
			return res.Error
		}
		rows = res.RowsAffected
		if rows == 0 {
			return nil
		}
		var latest domain.Instance
		if err := tx.Where("id = ?", id).First(&latest).Error; err != nil {
			return err
		}
		cb := build(&latest)
		if cb == nil {
			return nil
		}
		cb.InstanceID = id
		return tx.Create(cb).Error
	})
	return rows, err
}

// ExistsRetryChild 是否已存在同 root 且指定 retry_index 的重试实例(retryInstance 去重用,
// 防 OpenAPI Retry 与 RetryPump 对同一 orig 创建两个相同 RetryIndex 的重试实例,破坏重试链语义)。
func (s InstanceStore) ExistsRetryChild(rootID, retryIndex int64) (bool, error) {
	if rootID <= 0 || retryIndex <= 0 {
		return false, nil
	}
	var n int64
	err := s.db.Model(&domain.Instance{}).
		Where("root_instance_id = ? AND retry_index = ?", rootID, retryIndex).
		Limit(1).Count(&n).Error
	return n > 0, err
}
