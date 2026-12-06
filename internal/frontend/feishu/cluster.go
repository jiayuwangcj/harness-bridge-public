package feishu

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (f *Frontend) inspectCluster(ctx context.Context, id string, in Inbound, args []string) error {
	if !f.config.ClusterStatus {
		return f.agentError(ctx, id, in, p.ErrUnsupported)
	}
	if len(args) != 0 {
		return f.reject(ctx, id, in, "集群状态查询无需参数，可直接说“查看整个集群状态”。")
	}
	inspector, ok := f.client.(port.ClusterInspector)
	if !ok {
		return f.agentError(ctx, id, in, p.ErrUnsupported)
	}
	query, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	v, err := inspector.InspectCluster(query, p.ClusterOperation{Version: p.ClusterVersion, ID: p.Key("feishu-cluster", id), Origin: in.Request.Origin})
	if err != nil {
		return f.agentError(ctx, id, in, err)
	}
	if v.Version != p.ClusterVersion {
		return f.agentError(ctx, id, in, p.ErrUnavailable)
	}
	return f.finish(ctx, id, in, renderClusterStatus(v))
}
func renderClusterStatus(v p.ClusterSnapshot) string {
	lines := []string{"集群状态", "快照：" + v.TakenAt.Format(time.RFC3339)}
	for _, n := range v.Nodes {
		status := "心跳超时"
		if n.HeartbeatFresh {
			status = "心跳正常"
		}
		providers := []string{}
		for _, provider := range n.Providers {
			providers = append(providers, provider.ID)
		}
		lines = append(lines, fmt.Sprintf("%s：%s · 执行槽 %d · %s", n.ID, status, n.Slots, strings.Join(providers, ", ")))
		for _, w := range n.Workspaces {
			lines = append(lines, "  工作区 "+w.ID+" · "+w.Path)
		}
	}
	if len(v.Nodes) == 0 {
		lines = append(lines, "尚无注册节点。")
	}
	lines = append(lines, "任务："+clusterTaskCounts(v.Tasks))
	for _, pool := range v.Pools {
		suffix := ""
		if len(pool.Claims) > 0 {
			holders := []string{}
			for _, c := range pool.Claims {
				holders = append(holders, c.Task)
			}
			suffix = " · 占用任务 " + strings.Join(holders, ", ")
		}
		lines = append(lines, fmt.Sprintf("资源 %s：%d/%d%s", pool.Label, pool.Used, pool.Capacity, suffix))
	}
	for _, t := range v.Active {
		phase := string(t.State)
		if t.Phase != "" {
			phase += "/" + t.Phase
		}
		lines = append(lines, "活动 "+t.ID+" · "+t.Frontend+" · "+t.Node+"/"+t.Workspace+" · "+phase)
	}
	if v.ActiveTruncated {
		lines = append(lines, "活动明细仅列前 100 条；任务统计包含全部任务。")
	}
	for _, f := range v.Frontends {
		lines = append(lines, fmt.Sprintf("入口 %s：待投递 %d · %s", f.ID, f.PendingDeliveries, clusterTaskCounts(f.Tasks)))
	}
	lines = append(lines, "资源数值为调度占用；心跳正常不代表模型或聊天入口已就绪。")
	return strings.Join(lines, "\n")
}
func clusterTaskCounts(counts map[p.State]int64) string {
	keys := []string{}
	for state := range counts {
		keys = append(keys, string(state))
	}
	sort.Strings(keys)
	parts := []string{}
	for _, state := range keys {
		parts = append(parts, fmt.Sprintf("%s %d", state, counts[p.State(state)]))
	}
	if len(parts) == 0 {
		return "暂无任务"
	}
	return strings.Join(parts, " · ")
}
