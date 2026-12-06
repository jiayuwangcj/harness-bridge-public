package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"sort"
	"time"
)

// One repeatable-read view covers heartbeats, allocation claims and delivery
// backlog. This does not allocate a revision or alter any task or resource lock.
func (s *Store) ClusterSnapshot(ctx context.Context) (p.ClusterSnapshot, error) {
	v := p.ClusterSnapshot{Version: p.ClusterVersion, HeartbeatWindowSeconds: 20, Nodes: []p.ClusterNode{}, Pools: []p.ClusterPool{}, Frontends: []p.ClusterFrontend{}, Tasks: map[p.State]int64{}, Active: []p.ClusterTask{}, Recent: []p.ClusterTask{}}
	err := s.readTransaction(ctx, func(tx *sql.Tx, _ int64) error {
		v.TakenAt = time.Now().UTC()
		if err := tx.QueryRowContext(ctx, "SELECT revision FROM hb_clock WHERE id=1").Scan(&v.Revision); err != nil {
			return err
		}
		labels := map[string]struct{ kind, label string }{}
		rows, err := tx.QueryContext(ctx, "SELECT data FROM hb_nodes ORDER BY id")
		if err != nil {
			return err
		}
		for rows.Next() {
			var raw string
			var n p.Node
			if err = rows.Scan(&raw); err != nil {
				break
			}
			if err = json.Unmarshal([]byte(raw), &n); err != nil {
				break
			}
			age := v.TakenAt.Sub(n.Seen)
			item := p.ClusterNode{ID: n.ID, Epoch: n.Epoch, Seen: n.Seen, HeartbeatFresh: !n.Seen.IsZero() && age >= 0 && age <= 20*time.Second, Slots: n.Slots, Workspaces: n.Workspaces, Providers: []p.ClusterProvider{}, Tasks: map[p.State]int64{}}
			for _, provider := range n.Providers {
				caps := []string{}
				for _, c := range provider.Capabilities {
					caps = append(caps, c.ID)
				}
				item.Providers = append(item.Providers, p.ClusterProvider{ID: provider.ID, Capabilities: caps})
			}
			v.Nodes = append(v.Nodes, item)
			labels[nodeSlot(n.ID)] = struct{ kind, label string }{"node", n.ID}
			for _, w := range n.Workspaces {
				id := workspaceSlot(w.Resource)
				label := n.ID + "/" + w.ID
				if prior, ok := labels[id]; ok {
					label = prior.label + ", " + label
				}
				labels[id] = struct{ kind, label string }{"workspace", label}
			}
		}
		if e := rows.Err(); err == nil {
			err = e
		}
		rows.Close()
		if err != nil {
			return err
		}
		fronts := map[string]*p.ClusterFrontend{}
		front := func(id string) *p.ClusterFrontend {
			if fronts[id] == nil {
				fronts[id] = &p.ClusterFrontend{ID: id, Tasks: map[p.State]int64{}}
			}
			return fronts[id]
		}
		rows, err = tx.QueryContext(ctx, "SELECT node_id,owner,state,count(*) FROM hb_tasks GROUP BY node_id,owner,state ORDER BY node_id,owner,state")
		if err != nil {
			return err
		}
		for rows.Next() {
			var node, owner string
			var state p.State
			var count int64
			if err = rows.Scan(&node, &owner, &state, &count); err != nil {
				break
			}
			v.Tasks[state] += count
			front(owner).Tasks[state] += count
			for i := range v.Nodes {
				if v.Nodes[i].ID == node {
					v.Nodes[i].Tasks[state] += count
				}
			}
		}
		if e := rows.Err(); err == nil {
			err = e
		}
		rows.Close()
		if err != nil {
			return err
		}
		rows, err = tx.QueryContext(ctx, "SELECT frontend,count(*) FROM hb_deliveries WHERE acked=0 GROUP BY frontend ORDER BY frontend")
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			var count int64
			if err = rows.Scan(&id, &count); err != nil {
				break
			}
			front(id).PendingDeliveries = count
		}
		if e := rows.Err(); err == nil {
			err = e
		}
		rows.Close()
		if err != nil {
			return err
		}
		keys := []string{}
		for id := range fronts {
			keys = append(keys, id)
		}
		sort.Strings(keys)
		for _, id := range keys {
			v.Frontends = append(v.Frontends, *fronts[id])
		}
		rows, err = tx.QueryContext(ctx, "SELECT p.id,p.capacity,COALESCE(SUM(c.units),0) FROM hb_pools p LEFT JOIN hb_claims c ON c.pool_id=p.id GROUP BY p.id,p.capacity ORDER BY p.id")
		if err != nil {
			return err
		}
		for rows.Next() {
			var pool p.ClusterPool
			if err = rows.Scan(&pool.ID, &pool.Capacity, &pool.Used); err != nil {
				break
			}
			pool.Kind, pool.Label = "resource", pool.ID
			if label, ok := labels[pool.ID]; ok {
				pool.Kind, pool.Label = label.kind, label.label
			}
			pool.Claims = []p.ClusterClaim{}
			v.Pools = append(v.Pools, pool)
		}
		if e := rows.Err(); err == nil {
			err = e
		}
		rows.Close()
		if err != nil {
			return err
		}
		rows, err = tx.QueryContext(ctx, "SELECT pool_id,task_id,units FROM hb_claims ORDER BY pool_id,task_id")
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			var c p.ClusterClaim
			if err = rows.Scan(&id, &c.Task, &c.Units); err != nil {
				break
			}
			for i := range v.Pools {
				if v.Pools[i].ID == id {
					v.Pools[i].Claims = append(v.Pools[i].Claims, c)
					break
				}
			}
		}
		if e := rows.Err(); err == nil {
			err = e
		}
		rows.Close()
		if err != nil {
			return err
		}
		summarize := func(t p.Task) p.ClusterTask {
			r := t.Request
			item := p.ClusterTask{ID: t.ID, Frontend: t.Owner, Node: r.Target.Node, Provider: r.Target.Provider, Workspace: r.Workspace, State: t.State, Created: t.Created}
			if t.Result != nil {
				item.Phase = t.Result.Phase
			}
			return item
		}
		active, err := tasks(ctx, tx, "SELECT data FROM hb_tasks WHERE state NOT IN ('succeeded','failed','cancelled') ORDER BY ordinal LIMIT 101")
		if err != nil {
			return err
		}
		v.ActiveTruncated = len(active) > 100
		for _, t := range active[:min(len(active), 100)] {
			v.Active = append(v.Active, summarize(t))
		}
		recent, err := tasks(ctx, tx, "SELECT data FROM hb_tasks ORDER BY ordinal DESC LIMIT 20")
		if err != nil {
			return err
		}
		for _, t := range recent {
			v.Recent = append(v.Recent, summarize(t))
		}
		return nil
	})
	if err != nil {
		return p.ClusterSnapshot{}, err
	}
	return v, nil
}
