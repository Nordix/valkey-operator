/*
Copyright 2026 Valkey Contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"

	vclient "github.com/valkey-io/valkey-go"
	vmock "github.com/valkey-io/valkey-go/mock"
	"go.uber.org/mock/gomock"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"

	valkeyiov1alpha1 "github.com/valkey-io/valkey-operator/api/v1alpha1"
	"github.com/valkey-io/valkey-operator/internal/valkey"
)

// splitPendingPrimaryFixture scrapes a cluster of two primaries that lost a
// third shard's slots (12288-16383), and a scale-out primary that was MEETed
// to a node which then died before gossip spread. The new primary knows only
// itself and that dead peer, flagged fail?, so cluster_known_nodes is 2, and no
// member of the cluster knows it. commands records every non-scrape command
// per address.
func splitPendingPrimaryFixture(t *testing.T) (*valkey.ClusterState, *valkeyiov1alpha1.ValkeyNodeList, map[string][]string) {
	t.Helper()
	ctrl := gomock.NewController(t)
	commands := map[string][]string{}
	blob := func(s string) vclient.ValkeyResult { return vmock.Result(vmock.ValkeyBlobString(s)) }
	node := func(address, id, shardID, clusterInfo, table string) vclient.Client {
		c := vmock.NewClient(ctrl)
		c.EXPECT().
			DoMulti(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return([]vclient.ValkeyResult{blob(id), blob(shardID), blob("role:master\r\n"), blob(clusterInfo), blob(table)}).
			AnyTimes()
		c.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, cmd vclient.Completed) vclient.ValkeyResult {
				commands[address] = append(commands[address], strings.Join(cmd.Commands(), " "))
				return vmock.Result(vmock.ValkeyString("OK"))
			}).AnyTimes()
		return c
	}
	members := "abc 10.0.0.1:6379@16379 master - 0 0 1 connected 0-8191\n" +
		"ghi 10.0.0.2:6379@16379 master - 0 0 2 connected 8192-12287\n"
	clients := map[string]vclient.Client{
		"10.0.0.1:6379": node("10.0.0.1:6379", "abc", "shard-a",
			"cluster_known_nodes:2\r\ncluster_size:2\r\ncluster_current_epoch:2\r\n",
			strings.Replace(members, "abc 10.0.0.1:6379@16379 master", "abc 10.0.0.1:6379@16379 myself,master", 1)),
		"10.0.0.2:6379": node("10.0.0.2:6379", "ghi", "shard-b",
			"cluster_known_nodes:2\r\ncluster_size:2\r\ncluster_current_epoch:2\r\n",
			strings.Replace(members, "ghi 10.0.0.2:6379@16379 master", "ghi 10.0.0.2:6379@16379 myself,master", 1)),
		// The scale-out primary of shard 2. Its MEET target, "dead" at
		// 10.0.0.7, was deleted with its shard and has not come back.
		// "new" can only flag it fail?: promoting that to fail needs a
		// majority of slot-owning primaries, and "new" knows none.
		"10.0.0.9:6379": node("10.0.0.9:6379", "new", "shard-n",
			"cluster_known_nodes:2\r\ncluster_size:0\r\ncluster_current_epoch:0\r\n",
			"new 10.0.0.9:6379@16379 myself,master - 0 0 0 connected\n"+
				"dead 10.0.0.7:6379@16379 master,fail? - 0 0 0 connected\n"),
	}
	dial := func(_ context.Context, address string) (vclient.Client, error) { return clients[address], nil }
	state := valkey.GetClusterState(context.Background(), []string{"10.0.0.1", "10.0.0.2", "10.0.0.9"}, 6379, dial)

	valkeyNode := func(ip string, shard int) valkeyiov1alpha1.ValkeyNode {
		return valkeyiov1alpha1.ValkeyNode{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{LabelShardIndex: strconv.Itoa(shard), LabelNodeIndex: "0"}},
			Status:     valkeyiov1alpha1.ValkeyNodeStatus{PodIP: ip},
		}
	}
	nodes := &valkeyiov1alpha1.ValkeyNodeList{Items: []valkeyiov1alpha1.ValkeyNode{
		valkeyNode("10.0.0.1", 0), valkeyNode("10.0.0.2", 1), valkeyNode("10.0.0.9", 2),
	}}
	if len(state.PendingNodes) != 1 || state.PendingNodes[0].Id != "new" {
		t.Fatalf("pending nodes = %v, want only the scale-out primary", state.PendingNodes)
	}
	return state, nodes, commands
}

// A pending primary whose every known peer is failing (fail or fail?) is cut
// off from the cluster as much as one that knows no peer, so it is
// introduced again.
func TestMeetIntroducesPendingPrimaryWhosePeersAllFail(t *testing.T) {
	state, _, commands := splitPendingPrimaryFixture(t)
	cluster := &valkeyiov1alpha1.ValkeyCluster{Spec: valkeyiov1alpha1.ValkeyClusterSpec{Shards: 3}}
	r := &ValkeyClusterReconciler{Recorder: events.NewFakeRecorder(10)}

	met, err := r.meetIsolatedNodes(context.Background(), cluster, state)
	if err != nil {
		t.Fatal(err)
	}
	if met != 1 || !slices.ContainsFunc(commands["10.0.0.9:6379"], func(c string) bool { return strings.HasPrefix(c, "CLUSTER MEET") }) {
		t.Fatalf("met %d nodes, commands %v; want the cut-off primary MEETed to the cluster", met, commands)
	}
}

// Slots given to a primary outside the cluster are owned in a cluster of its
// own, and the scale-out then waits forever for the two to know each other.
func TestAssignSlotsSkipsPendingPrimaryWhosePeersAllFail(t *testing.T) {
	state, nodes, commands := splitPendingPrimaryFixture(t)
	cluster := &valkeyiov1alpha1.ValkeyCluster{Spec: valkeyiov1alpha1.ValkeyClusterSpec{Shards: 3}}
	r := &ValkeyClusterReconciler{Recorder: events.NewFakeRecorder(10)}

	assigned, err := r.assignSlotsToPendingPrimaries(context.Background(), cluster, state, nodes)
	if err != nil {
		t.Fatal(err)
	}
	if assigned != 0 {
		t.Fatalf("assigned slots to %d primaries (%v); want none to a primary cut off from the cluster", assigned, commands)
	}
}
