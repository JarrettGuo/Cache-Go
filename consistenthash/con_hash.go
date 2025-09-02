package consistenthash

import (
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Map 一致性哈希实现
type Map struct {
	mu sync.RWMutex
	// 配置信息
	config *Config
	// 哈希环
	keys []int
	// 哈希环到节点的映射
	hashMap map[int]string
	// 节点到虚拟节点数量的映射
	nodeReplicas map[string]int
}

// New 创建一致性哈希实例
func New(opts ...Option) *Map {
	m := &Map{
		config:       DefaultConfig,
		hashMap:      make(map[int]string),
		nodeReplicas: make(map[string]int),
	}

	for _, opt := range opts {
		opt(m)
	}

	return m
}

// Option 配置选项
type Option func(*Map)

// WithConfig 设置配置
func WithConfig(config *Config) Option {
	return func(m *Map) {
		m.config = config
	}
}

// WithReplicas 设置虚拟节点数量
func WithReplicas(replicas int) Option {
	return func(m *Map) {
		m.config.DefaultReplicas = replicas
	}
}

// Add 添加节点
func (m *Map) Add(nodes ...string) error {
	if len(nodes) == 0 {
		return errors.New("no nodes provided")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	for _, node := range nodes {
		if node == "" {
			continue
		}

		// 为节点添加虚拟节点
		m.addNode(node, m.config.DefaultReplicas)
	}

	// 重新排序
	sort.Ints(m.keys)
	return nil
}

// Remove 移除节点
func (m *Map) Remove(node string) error {
	if node == "" {
		return errors.New("invalid node")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	replicas := m.nodeReplicas[node]
	if replicas == 0 {
		return fmt.Errorf("node %s not found", node)
	}

	// 移除节点的所有虚拟节点
	for i := 0; i < replicas; i++ {
		hash := int(m.config.HashFunc([]byte(fmt.Sprintf("%s-%d", node, i))))
		delete(m.hashMap, hash)
		for j := 0; j < len(m.keys); j++ {
			if m.keys[j] == hash {
				m.keys = append(m.keys[:j], m.keys[j+1:]...)
				break
			}
		}
	}

	delete(m.nodeReplicas, node)

	// 重新排序
	sort.Ints(m.keys)
	return nil
}

// Get 获取节点 - 移除了访问计数和动态调整逻辑
func (m *Map) Get(key string) string {
	if key == "" {
		return ""
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if len(m.keys) == 0 {
		return ""
	}

	hash := int(m.config.HashFunc([]byte(key)))
	// 二分查找
	idx := sort.Search(len(m.keys), func(i int) bool {
		return m.keys[i] >= hash
	})

	// 处理边界情况
	if idx == len(m.keys) {
		idx = 0
	}

	return m.hashMap[m.keys[idx]]
}

// addNode 添加节点的虚拟节点
func (m *Map) addNode(node string, replicas int) {
	for i := 0; i < replicas; i++ {
		hash := int(m.config.HashFunc([]byte(fmt.Sprintf("%s-%d", node, i))))
		m.keys = append(m.keys, hash)
		m.hashMap[hash] = node
	}
	m.nodeReplicas[node] = replicas
}

// GetNodes 获取所有节点列表
func (m *Map) GetNodes() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	nodes := make([]string, 0, len(m.nodeReplicas))
	for node := range m.nodeReplicas {
		nodes = append(nodes, node)
	}
	return nodes
}

// GetVirtualNodeCount 获取节点的虚拟节点数量
func (m *Map) GetVirtualNodeCount(node string) int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.nodeReplicas[node]
}

// IsEmpty 检查哈希环是否为空
func (m *Map) IsEmpty() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.keys) == 0
}

// Size 返回哈希环中虚拟节点的总数
func (m *Map) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.keys)
}

// GetHashRing 获取哈希环的快照（用于测试和调试）
func (m *Map) GetHashRing() map[int]string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ring := make(map[int]string, len(m.hashMap))
	for k, v := range m.hashMap {
		ring[k] = v
	}
	return ring
}
