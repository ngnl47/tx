package membership

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Publication 只用于独立目录的首次公布。每个实例由自己的 Handle 续租、更新和注销。
type Publication struct {
	Owner   *Handle
	Members []Member
}

type newMember struct {
	owner            *Handle
	name, key, value string
	lease            clientv3.LeaseID
}

// Publish 在同一 etcd 修订公布整批新成员。节点生命周期锁保证提交前不会并发改状态或注销。
// 登记前只取得空租约，任何一项失败都不会暴露部分可分配的 Node。
func Publish(ctx context.Context, batch []Publication) (err error) {
	var members []newMember
	var cluster uint64
	defer func() {
		if err != nil {
			// 只撤销本轮新租约，绝不按键删除冲突的旧登记。
			for _, m := range members {
				m.owner.revoke(m.owner.ctx, m.lease)
			}
		}
	}()
	for _, p := range batch {
		r := p.Owner
		if r.Shared() {
			return errors.New("registry: 联合目录由 Discovery 整批公布")
		}
		if err := r.ctx.Err(); err != nil {
			return err
		}
		for i := range p.Members {
			member := &p.Members[i]
			data, err := json.Marshal(member)
			if err != nil {
				return err
			}
			grant, err := r.client.Grant(ctx, int64(r.leaseTTL.Seconds()))
			if err != nil {
				return err
			}
			members = append(members, newMember{r, member.Name, r.prefix(member.Name) + member.ID, string(data), grant.ID})
			if cluster != 0 && grant.ClusterId != cluster {
				return errors.New("registry: 同批 Node 必须在同一 etcd 集群公布")
			}
			cluster = grant.ClusterId
		}
	}
	if len(members) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	conditions := make([]clientv3.Cmp, 0, len(members))
	puts := make([]clientv3.Op, 0, len(members))
	for _, m := range members {
		conditions = append(conditions, clientv3.Compare(clientv3.CreateRevision(m.key), "=", 0))
		puts = append(puts, clientv3.OpPut(m.key, m.value, clientv3.WithLease(m.lease)))
	}
	// 提交点后取消走运行期关闭。若回执丢失，以本批独占租约核验整笔事务是否已经生效。
	first := members[0]
	r := first.owner
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.timeout)
	defer cancel()
	result, err := r.client.Txn(op).If(conditions...).Then(puts...).Commit()
	var revision int64
	if err == nil && result.Succeeded {
		revision = result.Header.Revision
	} else {
		verify, stop := context.WithTimeout(r.ctx, r.timeout)
		defer stop()
		got, readErr := r.client.Get(verify, first.key)
		if readErr != nil || len(got.Kvs) != 1 || got.Kvs[0].Lease != int64(first.lease) {
			return errors.Join(fmt.Errorf("registry: 未确认本批成员登记 %s", first.key), err, readErr)
		}
		revision = got.Kvs[0].ModRevision
	}
	for _, m := range members {
		// 只约束本实例已订阅的成员组。远端 Watch 保持最终一致。
		m.owner.mu.Lock()
		if g := m.owner.groups[m.name]; g != nil {
			g.published = revision
		}
		m.owner.mu.Unlock()
		reg := m.owner.registrar(m.key)
		reg.mu.Lock()
		reg.keep(m.lease, m.value)
		reg.mu.Unlock()
	}
	return nil
}
