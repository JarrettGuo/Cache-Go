package consistenthash

import (
	"hash/crc32"
	"strconv"
	"sync"
	"testing"
)

// TestBasicOperations 测试基本操作
func TestBasicOperations(t *testing.T) {
	hash := New()

	// 测试空哈希环
	if !hash.IsEmpty() {
		t.Error("New hash ring should be empty")
	}

	if hash.Size() != 0 {
		t.Error("Empty hash ring size should be 0")
	}

	// 添加节点
	err := hash.Add("node1", "node2", "node3")
	if err != nil {
		t.Fatalf("Failed to add nodes: %v", err)
	}

	// 验证节点数量
	nodes := hash.GetNodes()
	if len(nodes) != 3 {
		t.Errorf("Expected 3 nodes, got %d", len(nodes))
	}

	// 验证虚拟节点数量
	expectedSize := 3 * DefaultConfig.DefaultReplicas
	if hash.Size() != expectedSize {
		t.Errorf("Expected size %d, got %d", expectedSize, hash.Size())
	}

	// 移除节点
	err = hash.Remove("node2")
	if err != nil {
		t.Fatalf("Failed to remove node: %v", err)
	}

	nodes = hash.GetNodes()
	if len(nodes) != 2 {
		t.Errorf("Expected 2 nodes after removal, got %d", len(nodes))
	}
}

// TestConsistentHashing 测试一致性哈希的一致性
func TestConsistentHashing(t *testing.T) {
	// 创建两个相同配置的哈希环
	hash1 := New()
	hash2 := New()

	nodes := []string{"node1", "node2", "node3", "node4"}

	// 以相同顺序添加节点
	hash1.Add(nodes...)
	hash2.Add(nodes...)

	// 测试大量键的分布是否一致
	testKeys := make([]string, 1000)
	for i := 0; i < 1000; i++ {
		testKeys[i] = "key" + strconv.Itoa(i)
	}

	for _, key := range testKeys {
		node1 := hash1.Get(key)
		node2 := hash2.Get(key)

		if node1 != node2 {
			t.Errorf("Inconsistent hashing for key %s: hash1=%s, hash2=%s", key, node1, node2)
		}
	}

	// 验证哈希环结构完全相同
	ring1 := hash1.GetHashRing()
	ring2 := hash2.GetHashRing()

	if len(ring1) != len(ring2) {
		t.Errorf("Hash ring sizes differ: %d vs %d", len(ring1), len(ring2))
	}

	for hash, node1 := range ring1 {
		if node2, exists := ring2[hash]; !exists || node1 != node2 {
			t.Errorf("Hash ring structures differ at hash %d: %s vs %s", hash, node1, node2)
		}
	}
}

// TestHashDistribution 测试哈希分布的均匀性
func TestHashDistribution(t *testing.T) {
	hash := New()
	nodes := []string{"node1", "node2", "node3"}
	hash.Add(nodes...)

	// 生成大量测试键
	keyCount := 10000
	distribution := make(map[string]int)

	for i := 0; i < keyCount; i++ {
		key := "key" + strconv.Itoa(i)
		node := hash.Get(key)
		distribution[node]++
	}

	// 验证分布相对均匀（允许30%的偏差）
	expectedCount := keyCount / len(nodes)
	tolerance := float64(expectedCount) * 0.3

	for node, count := range distribution {
		diff := float64(count - expectedCount)
		if diff < 0 {
			diff = -diff
		}

		if diff > tolerance {
			t.Errorf("Distribution too uneven for node %s: expected ~%d, got %d",
				node, expectedCount, count)
		}
	}
}

// TestConcurrentOperations 测试并发操作的安全性
func TestConcurrentOperations(t *testing.T) {
	hash := New()

	// 初始添加一些节点
	hash.Add("node1", "node2", "node3")

	var wg sync.WaitGroup
	concurrency := 100

	// 并发读取操作
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func(id int) {
			defer wg.Done()
			key := "key" + strconv.Itoa(id)
			node := hash.Get(key)
			if node == "" {
				t.Errorf("Got empty node for key %s", key)
			}
		}(i)
	}

	// 并发添加/移除操作
	wg.Add(10)
	for i := 0; i < 10; i++ {
		go func(id int) {
			defer wg.Done()
			nodeName := "temp_node" + strconv.Itoa(id)
			hash.Add(nodeName)
			hash.Remove(nodeName)
		}(i)
	}

	wg.Wait()

	// 验证最终状态
	nodes := hash.GetNodes()
	if len(nodes) != 3 {
		t.Errorf("Expected 3 nodes after concurrent operations, got %d", len(nodes))
	}
}

// TestCustomConfig 测试自定义配置
func TestCustomConfig(t *testing.T) {
	customConfig := &Config{
		DefaultReplicas: 100,
		HashFunc:        crc32.ChecksumIEEE,
	}

	hash := New(WithConfig(customConfig))
	hash.Add("node1", "node2")

	// 验证虚拟节点数量
	expectedSize := 2 * 100
	if hash.Size() != expectedSize {
		t.Errorf("Expected size %d with custom config, got %d", expectedSize, hash.Size())
	}

	// 验证每个节点的虚拟节点数
	for _, node := range []string{"node1", "node2"} {
		count := hash.GetVirtualNodeCount(node)
		if count != 100 {
			t.Errorf("Expected 100 virtual nodes for %s, got %d", node, count)
		}
	}
}

// TestHashRingStability 测试哈希环添加节点后的稳定性
func TestHashRingStability(t *testing.T) {
	hash := New()

	// 初始添加两个节点
	hash.Add("node1", "node2")

	// 记录一些键的初始映射
	testKeys := []string{"key1", "key2", "key3", "key4", "key5"}
	initialMapping := make(map[string]string)

	for _, key := range testKeys {
		initialMapping[key] = hash.Get(key)
	}

	// 添加第三个节点
	hash.Add("node3")

	// 检查键重新分布的情况
	changedKeys := 0
	for _, key := range testKeys {
		newNode := hash.Get(key)
		if newNode != initialMapping[key] {
			changedKeys++
		}
	}

	// 在一致性哈希中，添加节点后应该只有部分键重新分布
	// 理想情况下，重新分布的键应该少于总键数的一半
	if changedKeys > len(testKeys)/2 {
		t.Errorf("Too many keys redistributed: %d out of %d", changedKeys, len(testKeys))
	}
}

// TestEdgeCases 测试边界情况
func TestEdgeCases(t *testing.T) {
	hash := New()

	// 测试空键
	node := hash.Get("")
	if node != "" {
		t.Error("Empty key should return empty node")
	}

	// 测试添加空节点列表
	err := hash.Add()
	if err == nil {
		t.Error("Adding empty node list should return error")
	}

	// 测试添加包含空字符串的节点
	hash.Add("node1", "", "node2")
	nodes := hash.GetNodes()
	if len(nodes) != 2 {
		t.Errorf("Expected 2 nodes (empty strings should be ignored), got %d", len(nodes))
	}

	// 测试移除不存在的节点
	err = hash.Remove("nonexistent")
	if err == nil {
		t.Error("Removing nonexistent node should return error")
	}

	// 测试移除空字符串
	err = hash.Remove("")
	if err == nil {
		t.Error("Removing empty string should return error")
	}
}

// TestMultipleInstancesConsistency 测试多个实例间的一致性
func TestMultipleInstancesConsistency(t *testing.T) {
	instances := make([]*Map, 5)

	// 创建5个哈希环实例
	for i := range instances {
		instances[i] = New()
	}

	// 所有实例添加相同的节点
	nodes := []string{"node1", "node2", "node3", "node4"}
	for _, hash := range instances {
		hash.Add(nodes...)
	}

	// 测试1000个键在所有实例中的映射是否一致
	for i := 0; i < 1000; i++ {
		key := "test_key_" + strconv.Itoa(i)

		// 获取第一个实例的映射结果作为基准
		expectedNode := instances[0].Get(key)

		// 验证其他实例的结果是否一致
		for j := 1; j < len(instances); j++ {
			actualNode := instances[j].Get(key)
			if actualNode != expectedNode {
				t.Errorf("Inconsistent mapping for key %s: instance0=%s, instance%d=%s",
					key, expectedNode, j, actualNode)
			}
		}
	}
}

// BenchmarkGet 性能测试
func BenchmarkGet(b *testing.B) {
	hash := New()
	hash.Add("node1", "node2", "node3", "node4", "node5")

	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = "benchmark_key_" + strconv.Itoa(i)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			hash.Get(keys[i%len(keys)])
			i++
		}
	})
}

// BenchmarkAddRemove 添加移除操作的性能测试
func BenchmarkAddRemove(b *testing.B) {
	hash := New()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		nodeName := "node" + strconv.Itoa(i)
		hash.Add(nodeName)
		if i%2 == 0 { // 偶数次迭代时移除节点
			hash.Remove(nodeName)
		}
	}
}
