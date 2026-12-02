package worker

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"tp-job/internal/dservice"
	"tp-job/internal/instancelog"
	"tp-job/internal/repository"
	"tp-job/internal/workerreg"
)

// Deps worker 协议 handler 的依赖。
type Deps struct {
	Apps      *dservice.AppService
	Instances *dservice.InstanceService
	Reg       *workerreg.Registry
	IL        *instancelog.Logger
	Store     *repository.Store
}

// Register 把 /worker/* 路由挂到给定 group(无鉴权,靠网络隔离)。
func Register(r *gin.RouterGroup, d Deps) {
	r.POST("/heartbeat", d.heartbeat)
	r.POST("/instances/:iid/status", d.reportStatus)
	r.POST("/instances/:iid/progress", d.reportProgress)
	r.POST("/instances/:iid/logs", d.reportLog)
}

func (d Deps) heartbeat(c *gin.Context) {
	var req HeartbeatReq
	if err := c.ShouldBindJSON(&req); err != nil {
		fail(c, http.StatusBadRequest, "参数错误: "+err.Error())
		return
	}
	if req.AppName == "" || req.WorkerAddress == "" {
		fail(c, http.StatusBadRequest, "appName / workerAddress 不能为空")
		return
	}
	if !workerreg.ValidateAddress(req.WorkerAddress) {
		fail(c, http.StatusBadRequest, "workerAddress 格式非法(应为 host:port)")
		return
	}
	app, err := d.Apps.GetByName(req.AppName)
	if err != nil {
		if errors.Is(err, dservice.ErrAppNotFound) {
			fail(c, http.StatusNotFound, "app("+req.AppName+")未注册")
			return
		}
		fail(c, http.StatusInternalServerError, err.Error())
		return
	}
	if app.Status != 1 {
		fail(c, http.StatusForbidden, "app("+req.AppName+")已禁用")
		return
	}
	proto := req.Protocol
	if proto == "" {
		proto = workerreg.ProtocolHTTP
	}
	d.Reg.Heartbeat(workerreg.WorkerInfo{
		AppID:           app.ID,
		WorkerAddress:   req.WorkerAddress,
		Metrics:         req.SystemMetrics,
		Tags:            req.Tags,
		AcceptNotTagJob: req.AcceptNotTagJob,
		Protocol:        proto,
	})
	ok(c, gin.H{"ok": true})
}

// reportStatus worker/管理端上报实例状态。归属校验(上报 worker 须与实例绑定一致)+ 终态守护(已终态不覆盖,
// 乱序/迟到/重复上报不覆盖)+ 终态时释放任务级槽。worker 应在收到 /run 开始执行时即报 running,终态上报
// 失败应重试(幂等)——详见 ReportStatusReq 协议约定,关系到服务端 waiting_receive 接收超时能否生效。
func (d Deps) reportStatus(c *gin.Context) {
	iid := paramInt64(c, "iid")
	var req ReportStatusReq
	if err := c.ShouldBindJSON(&req); err != nil {
		fail(c, http.StatusBadRequest, "参数错误: "+err.Error())
		return
	}
	// 归属校验:上报 worker 须与实例绑定的 worker_address 一致,防伪造实例 id 篡改他人实例状态
	// (iid 自增可枚举;/worker/* 无鉴权,根本防护靠网络隔离,此处为纵深防御)。
	ins, err := d.Instances.Get(iid)
	if err != nil {
		if errors.Is(err, dservice.ErrInstanceNotFound) {
			fail(c, http.StatusNotFound, err.Error())
			return
		}
		fail(c, http.StatusInternalServerError, err.Error())
		return
	}
	if ins.WorkerAddress == "" || req.WorkerAddress != ins.WorkerAddress {
		fail(c, http.StatusForbidden, "worker 与实例绑定不一致,拒绝状态上报")
		return
	}
	if err := d.Instances.ReportStatusWithProgress(iid, req.Status, req.Result, req.Progress, req.ProgressMessage); err != nil {
		if errors.Is(err, dservice.ErrInstanceValidate) {
			fail(c, http.StatusBadRequest, err.Error())
			return
		}
		fail(c, http.StatusInternalServerError, err.Error())
		return
	}
	ok(c, gin.H{"ok": true})
}

// reportProgress worker 上报运行中实例处理进度。归属校验同 reportStatus(403),终态守护由 dservice 兜底。
func (d Deps) reportProgress(c *gin.Context) {
	iid := paramInt64(c, "iid")
	var req ReportProgressReq
	if err := c.ShouldBindJSON(&req); err != nil {
		fail(c, http.StatusBadRequest, "参数错误: "+err.Error())
		return
	}
	ins, err := d.Instances.Get(iid)
	if err != nil {
		if errors.Is(err, dservice.ErrInstanceNotFound) {
			fail(c, http.StatusNotFound, err.Error())
			return
		}
		fail(c, http.StatusInternalServerError, err.Error())
		return
	}
	if ins.WorkerAddress == "" || req.WorkerAddress != ins.WorkerAddress {
		fail(c, http.StatusForbidden, "worker 与实例绑定不一致,拒绝进度上报")
		return
	}
	if req.Progress == nil {
		fail(c, http.StatusBadRequest, "progress 不能为空")
		return
	}
	if err := d.Instances.ReportProgress(iid, dservice.ProgressUpdate{
		Progress:        *req.Progress,
		ProgressMessage: req.ProgressMessage,
		Result:          req.Result,
		NotifyCallback:  req.NotifyCallback,
	}); err != nil {
		if errors.Is(err, dservice.ErrInstanceValidate) {
			fail(c, http.StatusBadRequest, err.Error())
			return
		}
		fail(c, http.StatusInternalServerError, err.Error())
		return
	}
	ok(c, gin.H{"ok": true})
}

func (d Deps) reportLog(c *gin.Context) {
	iid := paramInt64(c, "iid")
	var req ReportLogReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.Status(http.StatusOK) // 对齐 PowerJob:日志上报始终 200,避免 worker 反压
		return
	}
	ins, err := d.Instances.Get(iid)
	if err != nil {
		c.Status(http.StatusOK)
		return
	}
	level := req.Level
	if level == "" {
		level = "info"
	}
	d.IL.Append(ins.AppID, ins.ID, ins.RootInstanceID, instancelog.LogEntry{
		Time:    msToTime(req.Time),
		Kind:    "WORKER",
		Level:   level,
		Message: req.Message,
	})
	c.Status(http.StatusOK) // 对齐 PowerJob:日志上报始终 200,避免 worker 反压
}

// ===== 小工具(协议层内联,避免反向依赖旧 api 包) =====

func ok(c *gin.Context, data any) {
	c.JSON(http.StatusOK, gin.H{"code": 0, "msg": "ok", "data": data})
}

func fail(c *gin.Context, status int, msg string) {
	c.JSON(status, gin.H{"code": status, "msg": msg})
}

func paramInt64(c *gin.Context, key string) int64 {
	n, _ := strconv.ParseInt(c.Param(key), 10, 64)
	return n
}

func msToTime(ms int64) time.Time {
	if ms <= 0 {
		return time.Now()
	}
	return time.UnixMilli(ms)
}
