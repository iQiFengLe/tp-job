package own

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
	"tp-job/internal/dservice"
	"tp-job/internal/instancelog"
	"tp-job/internal/repository"
	"tp-job/internal/workerreg"
)

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newDeps(t *testing.T) (Deps, *repository.Store) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "t.db")), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	st, err := repository.FromDB(db)
	if err != nil {
		t.Fatal(err)
	}
	reg := workerreg.New(time.Minute, nil)
	il := instancelog.New(t.TempDir(), 0)
	sch := dispatch.NewScheduler(st, dispatch.New(reg, time.Second), il, 50*time.Millisecond, discardLog(), dispatch.NoopCallbackBuilder{})
	return Deps{
		Apps: dservice.NewAppService(st), Jobs: dservice.NewJobService(st, sch),
		Instances: dservice.NewInstanceService(st, sch, il, dispatch.NoopCallbackBuilder{}), Store: st,
	}, st
}

func req(t *testing.T, method, path string, body any, d Deps) *httptest.ResponseRecorder {
	t.Helper()
	var rbody *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rbody = bytes.NewReader(b)
	} else {
		rbody = bytes.NewReader(nil)
	}
	g := gin.New()
	Register(g.Group("/api"), d)
	req := httptest.NewRequest(method, path, rbody)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, req)
	return w
}

func bodyData(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &m)
	return m
}

// createApp → createJob → trigger → listInstances 全链路。
func TestOwnFullChain(t *testing.T) {
	d, _ := newDeps(t)

	// 1. createApp
	w := req(t, "POST", "/api/apps", CreateAppReq{AppName: "demo", Password: "p"}, d)
	if w.Code != http.StatusOK {
		t.Fatalf("createApp 应 200, got %d: %s", w.Code, w.Body.String())
	}
	appID := int64(bodyData(t, w)["data"].(map[string]any)["id"].(float64))

	// 2. createJob(cron)
	w = req(t, "POST", "/api/apps/"+itoa(appID)+"/jobs",
		CreateJobReq{Name: "j", ScheduleKind: "api", JobParams: "p1", Tag: "t"}, d)
	if w.Code != http.StatusOK {
		t.Fatalf("createJob 应 200, got %d: %s", w.Code, w.Body.String())
	}
	jobID := int64(bodyData(t, w)["data"].(map[string]any)["id"].(float64))

	// 3. trigger
	w = req(t, "POST", "/api/apps/"+itoa(appID)+"/jobs/"+itoa(jobID)+"/trigger?priority=3", nil, d)
	if w.Code != http.StatusOK {
		t.Fatalf("trigger 应 200, got %d: %s", w.Code, w.Body.String())
	}

	// 4. listInstances:应有 1 个 queued 手动实例(无 worker,不会派出)
	w = req(t, "GET", "/api/apps/"+itoa(appID)+"/instances", nil, d)
	data := bodyData(t, w)["data"].(map[string]any)
	list := data["list"].([]any)
	if len(list) != 1 {
		t.Fatalf("应 1 个实例, got %d", len(list))
	}
	ins := list[0].(map[string]any)
	if ins["status"] != "queued" || ins["trigger_type"] != "manual" {
		t.Fatalf("实例状态/类型不符: %+v", ins)
	}
}

// createJob 非法 schedule_kind → 400。
func TestOwnCreateJobValidate(t *testing.T) {
	d, _ := newDeps(t)
	req(t, "POST", "/api/apps", CreateAppReq{AppName: "a", Password: "p"}, d)
	w := req(t, "POST", "/api/apps/1/jobs", CreateJobReq{Name: "j", ScheduleKind: "bogus"}, d)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("非法 kind 应 400, got %d", w.Code)
	}
}

// setInstancePriority POST .../priority:queued 实例调整成功(200+DB 写入);非 queued→400;跨 app→404。
// 注:此处实例直接 st.Instance.Create 造,不经 pushPending(不在内存堆),UpdateQueuedPriority 未命中
// 但 DB 仍写——覆盖"内存未命中仍写 DB"路径;内存堆重排由 scheduler_test.TestUpdateQueuedPriority 覆盖。
func TestOwnInstancePriority(t *testing.T) {
	d, st := newDeps(t)
	req(t, "POST", "/api/apps", CreateAppReq{AppName: "a", Password: "p"}, d) // app 1
	req(t, "POST", "/api/apps/1/jobs", CreateJobReq{Name: "j", ScheduleKind: "api"}, d)

	// queued 实例:调整成功 + DB 写入
	queued := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusQueued, TriggerType: "manual", Priority: 0}
	_ = st.Instance.Create(queued)
	w := req(t, "POST", "/api/apps/1/instances/"+itoa(queued.ID)+"/priority",
		SetInstancePriorityReq{Priority: 5}, d)
	if w.Code != http.StatusOK {
		t.Fatalf("queued 调整应 200, got %d: %s", w.Code, w.Body.String())
	}
	got, _ := st.Instance.Get(queued.ID)
	if got.Priority != 5 {
		t.Fatalf("DB priority 应=5, got %d", got.Priority)
	}

	// 非 queued(running)→400(ErrInstanceNotQueued)
	running := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning, TriggerType: "manual"}
	_ = st.Instance.Create(running)
	w = req(t, "POST", "/api/apps/1/instances/"+itoa(running.ID)+"/priority",
		SetInstancePriorityReq{Priority: 3}, d)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("非 queued 应 400, got %d", w.Code)
	}

	// 跨 app:实例属 app 1,用 app 2 访问 → 404(GetInApp 归属校验,防身份枚举)
	req(t, "POST", "/api/apps", CreateAppReq{AppName: "b", Password: "p"}, d) // app 2
	w = req(t, "POST", "/api/apps/2/instances/"+itoa(queued.ID)+"/priority",
		SetInstancePriorityReq{Priority: 1}, d)
	if w.Code != http.StatusNotFound {
		t.Fatalf("跨 app 应 404, got %d", w.Code)
	}
}

// getInstance 不存在 → 404。
func TestOwnInstanceNotFound(t *testing.T) {
	d, _ := newDeps(t)
	w := req(t, "GET", "/api/apps/1/instances/999", nil, d)
	if w.Code != http.StatusNotFound {
		t.Fatalf("不存在应 404, got %d", w.Code)
	}
}

// listWorkers 读 workerreg 在线节点。心跳一个 → 列出 1 个;Reg nil 时返回空。
func TestListWorkers(t *testing.T) {
	d, _ := newDeps(t)
	reg := workerreg.New(time.Minute, nil)
	d.Reg = reg

	req(t, "POST", "/api/apps", CreateAppReq{AppName: "a", Password: "p"}, d) // app id=1
	reg.Heartbeat(workerreg.WorkerInfo{
		AppID: 1, WorkerAddress: "10.0.0.1:9000", Protocol: workerreg.ProtocolHTTP,
		Tags: []string{"gpu"}, AcceptNotTagJob: true,
		Metrics: domain.SystemMetrics{Score: 10, CpuProcessors: 4, CpuLoad: 1.2},
	})

	w := req(t, "GET", "/api/apps/1/workers", nil, d)
	if w.Code != http.StatusOK {
		t.Fatalf("应 200, got %d: %s", w.Code, w.Body.String())
	}
	list := bodyData(t, w)["data"].(map[string]any)["list"].([]any)
	if len(list) != 1 {
		t.Fatalf("应 1 个在线 worker, got %d", len(list))
	}
	wk := list[0].(map[string]any)
	if wk["worker_address"] != "10.0.0.1:9000" || wk["protocol"] != "http" {
		t.Fatalf("worker 字段不符: %+v", wk)
	}
}

// Reg 为 nil 时 listWorkers 返回空列表(不 panic)。
func TestListWorkersNilReg(t *testing.T) {
	d, _ := newDeps(t) // Reg 未设
	req(t, "POST", "/api/apps", CreateAppReq{AppName: "a", Password: "p"}, d)
	w := req(t, "GET", "/api/apps/1/workers", nil, d)
	if w.Code != http.StatusOK {
		t.Fatalf("应 200, got %d", w.Code)
	}
	data := bodyData(t, w)["data"].(map[string]any)
	if data["count"].(float64) != 0 {
		t.Fatalf("Reg nil 应 0 worker, got %v", data["count"])
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// 越权防护回归:getInstance / instanceLogs 用 :iid 时校验归属 :appId,跨 app 读取应 404。
// 覆盖 GetInApp/LogsInApp——AppScope 中间件只校验路径 :appId,实例归属在此补齐。
func TestOwnInstanceCrossAppDenied(t *testing.T) {
	d, _ := newDeps(t)

	wa1 := req(t, "POST", "/api/apps", CreateAppReq{AppName: "a1", Password: "p"}, d)
	a1 := int64(bodyData(t, wa1)["data"].(map[string]any)["id"].(float64))
	wa2 := req(t, "POST", "/api/apps", CreateAppReq{AppName: "a2", Password: "p"}, d)
	a2 := int64(bodyData(t, wa2)["data"].(map[string]any)["id"].(float64))

	wj := req(t, "POST", "/api/apps/"+itoa(a1)+"/jobs", CreateJobReq{Name: "j", ScheduleKind: "api"}, d)
	jobID := int64(bodyData(t, wj)["data"].(map[string]any)["id"].(float64))

	// 手动触发 → app1 名下 1 个 queued 实例(SubmitManual 落库即返回,不依赖调度循环)
	req(t, "POST", "/api/apps/"+itoa(a1)+"/jobs/"+itoa(jobID)+"/trigger", nil, d)
	wl := req(t, "GET", "/api/apps/"+itoa(a1)+"/instances", nil, d)
	list := bodyData(t, wl)["data"].(map[string]any)["list"].([]any)
	if len(list) != 1 {
		t.Fatalf("app1 应 1 个实例, got %d", len(list))
	}
	insID := int64(list[0].(map[string]any)["id"].(float64))

	// 自家 app1 读取实例:200
	if w := req(t, "GET", "/api/apps/"+itoa(a1)+"/instances/"+itoa(insID), nil, d); w.Code != http.StatusOK {
		t.Fatalf("自家 app 读取实例应 200, got %d: %s", w.Code, w.Body.String())
	}
	// 跨 app(a2) 读取 app1 的实例:应 404(防身份枚举,非 403)
	if w := req(t, "GET", "/api/apps/"+itoa(a2)+"/instances/"+itoa(insID), nil, d); w.Code != http.StatusNotFound {
		t.Fatalf("跨 app 读取实例应 404, got %d: %s", w.Code, w.Body.String())
	}
	// 跨 app 读日志:同样 404
	if w := req(t, "GET", "/api/apps/"+itoa(a2)+"/instances/"+itoa(insID)+"/logs", nil, d); w.Code != http.StatusNotFound {
		t.Fatalf("跨 app 读日志应 404, got %d: %s", w.Code, w.Body.String())
	}
}

// stopInstance / retryInstance:stop 把 queued→stopped;retry 仅 failed/timeout 可重试(否则 400);跨 app 404。
func TestOwnInstanceStopRetry(t *testing.T) {
	d, st := newDeps(t)

	wa := req(t, "POST", "/api/apps", CreateAppReq{AppName: "a", Password: "p"}, d)
	appID := int64(bodyData(t, wa)["data"].(map[string]any)["id"].(float64))
	wa2 := req(t, "POST", "/api/apps", CreateAppReq{AppName: "a2", Password: "p"}, d)
	a2 := int64(bodyData(t, wa2)["data"].(map[string]any)["id"].(float64))

	// job(retry_count=3,留重试余力) + 触发 → queued 实例(无 worker 不派出)
	wj := req(t, "POST", "/api/apps/"+itoa(appID)+"/jobs",
		CreateJobReq{Name: "j", ScheduleKind: "api", RetryCount: 3}, d)
	if wj.Code != http.StatusOK {
		t.Fatalf("createJob 应 200, got %d: %s", wj.Code, wj.Body.String())
	}
	jobID := int64(bodyData(t, wj)["data"].(map[string]any)["id"].(float64))
	req(t, "POST", "/api/apps/"+itoa(appID)+"/jobs/"+itoa(jobID)+"/trigger", nil, d)
	wl := req(t, "GET", "/api/apps/"+itoa(appID)+"/instances", nil, d)
	list := bodyData(t, wl)["data"].(map[string]any)["list"].([]any)
	insID := int64(list[0].(map[string]any)["id"].(float64))

	// 1. retry queued 实例 → 400(非 failed/timeout)
	if w := req(t, "POST", "/api/apps/"+itoa(appID)+"/instances/"+itoa(insID)+"/retry", nil, d); w.Code != http.StatusBadRequest {
		t.Fatalf("queued 不可重试应 400, got %d: %s", w.Code, w.Body.String())
	}

	// 2. stop queued 实例 → 200,状态变 stopped
	if w := req(t, "POST", "/api/apps/"+itoa(appID)+"/instances/"+itoa(insID)+"/stop", nil, d); w.Code != http.StatusOK {
		t.Fatalf("stop 应 200, got %d: %s", w.Code, w.Body.String())
	}
	wg := req(t, "GET", "/api/apps/"+itoa(appID)+"/instances/"+itoa(insID), nil, d)
	if bodyData(t, wg)["data"].(map[string]any)["status"] != "stopped" {
		t.Fatalf("stop 后状态应 stopped, got %v", bodyData(t, wg)["data"].(map[string]any)["status"])
	}

	// 3. retry stopped 实例 → 仍 400(非 failed/timeout)
	if w := req(t, "POST", "/api/apps/"+itoa(appID)+"/instances/"+itoa(insID)+"/retry", nil, d); w.Code != http.StatusBadRequest {
		t.Fatalf("canceled 不可重试应 400, got %d: %s", w.Code, w.Body.String())
	}

	// 4. retry failed 实例(retry_index=0 < 3,有余力)→ 200。直接造一个 failed 实例。
	ins2 := &domain.Instance{AppID: appID, JobID: jobID, Status: domain.StatusFailed, TriggerType: "manual", RetryIndex: 0}
	if err := st.Instance.Create(ins2); err != nil {
		t.Fatalf("造 failed 实例失败: %v", err)
	}
	if w := req(t, "POST", "/api/apps/"+itoa(appID)+"/instances/"+itoa(ins2.ID)+"/retry", nil, d); w.Code != http.StatusOK {
		t.Fatalf("failed 可重试应 200, got %d: %s", w.Code, w.Body.String())
	}

	// 5. 跨 app stop app1 的实例 → 404(归属校验,GetInApp)
	if w := req(t, "POST", "/api/apps/"+itoa(a2)+"/instances/"+itoa(ins2.ID)+"/stop", nil, d); w.Code != http.StatusNotFound {
		t.Fatalf("跨 app stop 应 404, got %d: %s", w.Code, w.Body.String())
	}
}

// instanceStats GET .../instances/stats:静态段 /stats 不被 :iid 吞掉;默认 24h 窗口分组计数;
// hours=0 全量;非法 hours 回退 24;跨 app 实例不计入。
func TestOwnInstanceStats(t *testing.T) {
	d, st := newDeps(t)
	req(t, "POST", "/api/apps", CreateAppReq{AppName: "a", Password: "p"}, d) // app 1
	req(t, "POST", "/api/apps", CreateAppReq{AppName: "b", Password: "p"}, d) // app 2

	now := time.Now()
	mk := func(appID int64, status string, trig time.Time) {
		_ = st.Instance.Create(&domain.Instance{JobID: 1, AppID: appID, Status: status, TriggerType: "manual", TriggerTime: trig})
	}
	mk(1, domain.StatusSuccess, now)
	mk(1, domain.StatusSuccess, now)
	mk(1, domain.StatusFailed, now)
	mk(1, domain.StatusQueued, now.Add(-48*time.Hour)) // 窗口外
	mk(2, domain.StatusRunning, now)                   // 跨 app

	// 默认 24h 窗口
	w := req(t, "GET", "/api/apps/1/instances/stats", nil, d)
	if w.Code != http.StatusOK {
		t.Fatalf("stats 应 200, got %d: %s", w.Code, w.Body.String())
	}
	data := bodyData(t, w)["data"].(map[string]any)
	if data["total"].(float64) != 3 || data["window_hours"].(float64) != 24 {
		t.Fatalf("默认窗口统计不符: %+v", data)
	}
	by := data["by_status"].(map[string]any)
	if by["success"].(float64) != 2 || by["failed"].(float64) != 1 {
		t.Fatalf("分组计数不符: %+v", by)
	}
	if _, ok := by["queued"]; ok {
		t.Fatalf("窗口外 queued 不应计入: %+v", by)
	}
	if _, ok := by["running"]; ok {
		t.Fatalf("跨 app running 不应计入: %+v", by)
	}

	// hours=0 全量
	w = req(t, "GET", "/api/apps/1/instances/stats?hours=0", nil, d)
	data = bodyData(t, w)["data"].(map[string]any)
	if data["total"].(float64) != 4 || data["window_hours"].(float64) != 0 {
		t.Fatalf("全量统计不符: %+v", data)
	}

	// 非法 hours 回退 24
	w = req(t, "GET", "/api/apps/1/instances/stats?hours=-5", nil, d)
	data = bodyData(t, w)["data"].(map[string]any)
	if data["window_hours"].(float64) != 24 || data["total"].(float64) != 3 {
		t.Fatalf("非法 hours 应回退 24h 窗口: %+v", data)
	}
}
