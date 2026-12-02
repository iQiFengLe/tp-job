package worker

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

func newDeps(t *testing.T) (Deps, *repository.Store, *workerreg.Registry) {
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
		Apps: dservice.NewAppService(st), Instances: dservice.NewInstanceService(st, sch, il, dispatch.NoopCallbackBuilder{}),
		Reg: reg, IL: il, Store: st,
	}, st, reg
}

func postJSON(t *testing.T, r http.Handler, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

// 心跳:注册 worker(appName→AppID),随后 registry 能 Pick 到。
func TestHeartbeatRegisters(t *testing.T) {
	d, st, reg := newDeps(t)
	app, _ := d.Apps.Create("demo", "p", 0)

	g := gin.New()
	Register(g.Group("/worker"), d)

	resp := postJSON(t, g, "/worker/heartbeat", HeartbeatReq{
		AppName: "demo", WorkerAddress: "1.2.3.4:9000",
		SystemMetrics: domain.SystemMetrics{Score: 7}, Tags: []string{"gpu"}, Protocol: "http",
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("应 200, got %d body=%s", resp.Code, resp.Body.String())
	}
	if got := reg.Pick(app.ID, "gpu"); got != "1.2.3.4:9000" {
		t.Fatalf("Pick 应返回注册的 worker, got %q", got)
	}
	_ = st
}

// 心跳:app 不存在 → 404。
func TestHeartbeatUnknownApp(t *testing.T) {
	d, _, _ := newDeps(t)
	g := gin.New()
	Register(g.Group("/worker"), d)
	resp := postJSON(t, g, "/worker/heartbeat", HeartbeatReq{AppName: "nope", WorkerAddress: "x:9"})
	if resp.Code != http.StatusNotFound {
		t.Fatalf("未知 app 应 404, got %d", resp.Code)
	}
}

// 回报 status:running→success;终态后迟到 failed 不覆盖。上报 worker 须与实例绑定一致(B2)。
func TestReportStatus(t *testing.T) {
	d, st, _ := newDeps(t)
	d.Apps.Create("a", "p", 0)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning, WorkerAddress: "1.2.3.4:9000"}
	_ = st.Instance.Create(ins)

	g := gin.New()
	Register(g.Group("/worker"), d)

	postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/status", ReportStatusReq{WorkerAddress: "1.2.3.4:9000", Status: domain.StatusSuccess, Result: "ok"})
	got, _ := st.Instance.Get(ins.ID)
	if got.Status != domain.StatusSuccess {
		t.Fatalf("应为 success, got %s", got.Status)
	}
	// 迟到 failed(同 worker)
	postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/status", ReportStatusReq{WorkerAddress: "1.2.3.4:9000", Status: domain.StatusFailed})
	got, _ = st.Instance.Get(ins.ID)
	if got.Status != domain.StatusSuccess {
		t.Fatalf("终态守护应拒绝覆盖, got %s", got.Status)
	}
}

// 归属校验:上报 worker 与实例绑定不一致 / 缺失 → 403,防伪造 id 篡改他人实例状态(B2)。
func TestReportStatusWorkerMismatch(t *testing.T) {
	d, st, _ := newDeps(t)
	d.Apps.Create("a", "p", 0)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning, WorkerAddress: "real:9000"}
	_ = st.Instance.Create(ins)

	g := gin.New()
	Register(g.Group("/worker"), d)

	// 假 worker 冒充回报 → 403,状态不变
	resp := postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/status", ReportStatusReq{WorkerAddress: "spoof:9000", Status: domain.StatusSuccess})
	if resp.Code != http.StatusForbidden {
		t.Fatalf("worker 不匹配应 403, got %d", resp.Code)
	}
	got, _ := st.Instance.Get(ins.ID)
	if got.Status != domain.StatusRunning {
		t.Fatalf("不匹配回报应被拒,状态不变, got %s", got.Status)
	}
	// 缺 workerAddress 同样拒绝
	resp2 := postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/status", ReportStatusReq{Status: domain.StatusSuccess})
	if resp2.Code != http.StatusForbidden {
		t.Fatalf("缺 workerAddress 应 403, got %d", resp2.Code)
	}
}

// 上报日志:写入实例日志文件。
func TestReportLog(t *testing.T) {
	d, st, _ := newDeps(t)
	il := d.IL
	d.Apps.Create("a", "p", 0)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning}
	_ = st.Instance.Create(ins)

	g := gin.New()
	Register(g.Group("/worker"), d)
	postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/logs", ReportLogReq{Level: "warn", Message: "hello", Time: 1000})

	lines, total, err := il.Read(ins.AppID, ins.ID, ins.RootInstanceID, instancelog.LogQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || len(lines) != 1 {
		t.Fatalf("应 1 行日志, got %d", total)
	}
}

func TestReportProgress(t *testing.T) {
	d, st, _ := newDeps(t)
	d.Apps.Create("a", "p", 0)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning, WorkerAddress: "real:9000"}
	_ = st.Instance.Create(ins)

	g := gin.New()
	Register(g.Group("/worker"), d)

	p := 55.25
	msg := "half"
	resp := postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/progress", ReportProgressReq{
		WorkerAddress: "real:9000", Progress: &p, ProgressMessage: &msg, NotifyCallback: false,
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("合法进度上报应 200, got %d body=%s", resp.Code, resp.Body.String())
	}
	got, _ := st.Instance.Get(ins.ID)
	if got.Progress != 55.25 || got.ProgressMessage != "half" {
		t.Fatalf("进度落库不符: %+v", got)
	}

	// worker 不一致 → 403
	resp403 := postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/progress", ReportProgressReq{
		WorkerAddress: "spoof:9000", Progress: &p,
	})
	if resp403.Code != http.StatusForbidden {
		t.Fatalf("worker 不一致应 403, got %d", resp403.Code)
	}

	// 实例不存在 → 404
	resp404 := postJSON(t, g, "/worker/instances/99999/progress", ReportProgressReq{
		WorkerAddress: "real:9000", Progress: &p,
	})
	if resp404.Code != http.StatusNotFound {
		t.Fatalf("不存在实例应 404, got %d", resp404.Code)
	}

	// 缺 progress / 越界 → 400
	resp400a := postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/progress", ReportProgressReq{WorkerAddress: "real:9000"})
	if resp400a.Code != http.StatusBadRequest {
		t.Fatalf("缺 progress 应 400, got %d", resp400a.Code)
	}
	bad := 101.0
	resp400b := postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/progress", ReportProgressReq{WorkerAddress: "real:9000", Progress: &bad})
	if resp400b.Code != http.StatusBadRequest {
		t.Fatalf("越界 progress 应 400, got %d", resp400b.Code)
	}
}

func TestReportStatusWithProgress(t *testing.T) {
	d, st, _ := newDeps(t)
	d.Apps.Create("a", "p", 0)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusWaitingReceive, WorkerAddress: "w:9"}
	_ = st.Instance.Create(ins)

	g := gin.New()
	Register(g.Group("/worker"), d)

	p := 15.5
	msg := "init"
	resp := postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/status", ReportStatusReq{
		WorkerAddress: "w:9", Status: domain.StatusRunning, Progress: &p, ProgressMessage: &msg,
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("带进度状态上报应 200, got %d", resp.Code)
	}
	got, _ := st.Instance.Get(ins.ID)
	if got.Progress != 15.5 || got.ProgressMessage != "init" {
		t.Fatalf("状态附带进度不符: %+v", got)
	}

	// success 不带 progress 自动置 100
	resp2 := postJSON(t, g, "/worker/instances/"+itoa(ins.ID)+"/status", ReportStatusReq{
		WorkerAddress: "w:9", Status: domain.StatusSuccess, Result: "ok",
	})
	if resp2.Code != http.StatusOK {
		t.Fatalf("success 应 200, got %d", resp2.Code)
	}
	got, _ = st.Instance.Get(ins.ID)
	if got.Progress != 100 {
		t.Fatalf("success 应自动置 100, got %v", got.Progress)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
