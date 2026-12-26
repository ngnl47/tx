package framework

import (
	"context"
	"fmt"
	"maps"
	"net"

	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/modules/discovery"
)

// 实例身份在服务装配前冻结。进程提供租约和观测身份，业务端点仅对实际提供者公布。
func (inst *instanceRuntime) snapshot() discovery.Instance {
	inst.instanceMu.RLock()
	defer inst.instanceMu.RUnlock()
	process := inst.runtime.instance
	// 已公布的通信声明只读本机目录。排水由宿主推进，不能被迟到的 Watch 状态覆盖。
	if process.Status != discovery.StatusStarting && inst.directory != nil {
		if published, ok := inst.directory.LookupInstance(inst.id); ok && published.ProcessID == process.ID {
			published.Status = process.Status
			return published
		}
	}
	item := discovery.Instance{ID: inst.id, ProcessID: process.ID, Services: []string{inst.name},
		Version: process.Version, Status: process.Status, Endpoints: maps.Clone(inst.endpoints)}
	item.Endpoint = inst.rpcEndpoint
	return item
}

// MemberDirectory 在预检时确定唯一的发现来源。独立宿主仍使用自己的集群配置。
func (current *cmodContext) MemberDirectory() (discovery.EtcdConfig, error) {
	if !current.runtime.hasCMod(CModDiscovery) {
		return discovery.EtcdConfig{}, nil
	}
	return current.runtime.config.Discovery.Etcd.Normalize()
}

// PrepareMembers 为每个受管实例借用同一目录与本实例的更新权。独立宿主自行登记。
func (current *cmodContext) PrepareMembers() *membership.Handle {
	if !current.runtime.hasCMod(CModDiscovery) {
		return nil
	}
	current.scope.members = current.server.discovery.Membership()
	return current.scope.members
}

func (server *Server) publishInstances(ctx context.Context) error {
	var entries []discovery.Publication
	owners := make(map[string]string)
	for _, inst := range server.runtime.instances {
		if !inst.selection.HasCMod(CModDiscovery) && inst.members == nil {
			continue
		}
		entry := discovery.Publication{Instance: inst.snapshot()}
		// 以承担退出交接的实例为准。仅提供 Unary 的实体宿主也能参与首次分配。
		if inst.selection.HasCMod(CModEntityHost) {
			entry.EntityHost = true
			entry.State = membership.Work.String()
		}
		if addr := entry.Endpoint; addr != "" {
			if other, ok := owners[addr]; ok {
				return fmt.Errorf("framework: 实例 %s 和 %s 的 RPC 公布地址重复 %q", other, inst.name, addr)
			}
			owners[addr] = inst.name
		}
		if inst.members != nil {
			entry.Member = inst.members.Prepared()
			for name, addr := range entry.Member.Listeners {
				if published, ok := entry.Endpoints[name]; ok {
					entry.Endpoints[name] = publishedAddress(published, addr)
				}
			}
			if entry.Member.Kind != "" {
				entry.Member.Alias = inst.name
			}
		}
		inst.instanceMu.Lock()
		inst.endpoints = entry.Endpoints
		inst.instanceMu.Unlock()
		entries = append(entries, entry)
	}
	if _, _, err := server.discovery.Publish(ctx, entries); err != nil {
		return err
	}
	for _, inst := range server.runtime.instances {
		if inst.members != nil {
			inst.members.Adopt()
		}
	}
	return nil
}

// publishedAddress 仅替换显式的零端口。反向代理公布的域名、路径和固定端口保持原样。
func publishedAddress(configured, bound string) string {
	if configured == "" {
		return bound
	}
	host, port, err := net.SplitHostPort(configured)
	if err != nil || port != "0" {
		return configured
	}
	_, actual, _ := net.SplitHostPort(bound)
	return net.JoinHostPort(host, actual)
}
