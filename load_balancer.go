package cache

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JarrettGuo/Cache-Go/consistenthash"
	"github.com/sirupsen/logrus"
)

// LoadBalancer 应用层负载均衡器
type LoadBalancer struct {
	mu          sync.RWMutex
	hashRing    *consistenthash.Map
	nodeStats   map[string]*NodeStats // 节点统计信息
	clients     map[string]Peer       // 节点客户端映射
	config      *LoadBalancerConfig   // 负载均衡配置
	lastBalance time.Time             // 上次负载均衡时间
}

// NodeStats 节点统计信息
type NodeStats struct {
	RequestCount int64     // 请求总数
	ErrorCount   int64     // 错误数
	ResponseTime int64     // 平均响应时间(纳秒)
	LastUpdate   time.Time // 最后更新时间
	Weight       float64   // 节点权重(0-1)
}

// LoadBalancerConfig 负载均衡配置
type LoadBalancerConfig struct {
	EnableWeightedRouting bool          // 是否启用权重路由
	BalanceInterval       time.Duration // 负载均衡间隔
	ErrorThreshold        float64       // 错误率阈值
	WeightAdjustFactor    float64       // 权重调整因子
	MinWeight             float64       // 最小权重
	MaxWeight             float64       // 最大权重
}

// DefaultLoadBalancerConfig 默认配置
var DefaultLoadBalancerConfig = &LoadBalancerConfig{
	EnableWeightedRouting: true,
	BalanceInterval:       30 * time.Second,
	ErrorThreshold:        0.1, // 10%错误率
	WeightAdjustFactor:    0.1,
	MinWeight:             0.1,
	MaxWeight:             1.0,
}

// NewLoadBalancer 创建负载均衡器
func NewLoadBalancer(config *LoadBalancerConfig) *LoadBalancer {
	if config == nil {
		config = DefaultLoadBalancerConfig
	}

	lb := &LoadBalancer{
		hashRing:  consistenthash.New(),
		nodeStats: make(map[string]*NodeStats),
		clients:   make(map[string]Peer),
		config:    config,
	}

	// 启动定期负载均衡
	if config.EnableWeightedRouting {
		go lb.balanceLoop()
	}

	return lb
}

// AddNode 添加节点
func (lb *LoadBalancer) AddNode(addr string, client Peer) error {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	// 添加到哈希环
	if err := lb.hashRing.Add(addr); err != nil {
		return err
	}

	// 初始化统计信息
	lb.nodeStats[addr] = &NodeStats{
		Weight:     1.0, // 初始权重为1
		LastUpdate: time.Now(),
	}

	// 保存客户端
	lb.clients[addr] = client

	logrus.Infof("LoadBalancer: Added node %s", addr)
	return nil
}

// RemoveNode 移除节点
func (lb *LoadBalancer) RemoveNode(addr string) error {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	// 从哈希环移除
	if err := lb.hashRing.Remove(addr); err != nil {
		return err
	}

	// 清理统计信息和客户端
	delete(lb.nodeStats, addr)
	if client, exists := lb.clients[addr]; exists {
		client.Close()
		delete(lb.clients, addr)
	}

	logrus.Infof("LoadBalancer: Removed node %s", addr)
	return nil
}

// SelectNode 选择节点 - 带权重的负载均衡
func (lb *LoadBalancer) SelectNode(key string) (Peer, bool) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if !lb.config.EnableWeightedRouting {
		// 标准一致性哈希
		addr := lb.hashRing.Get(key)
		if addr == "" {
			return nil, false
		}

		if client, exists := lb.clients[addr]; exists {
			return client, true
		}
		return nil, false
	}

	// 权重路由：尝试多个候选节点
	candidates := lb.getCandidateNodes(key, 3)
	if len(candidates) == 0 {
		return nil, false
	}

	// 根据权重选择最优节点
	bestAddr := lb.selectByWeight(candidates)
	if client, exists := lb.clients[bestAddr]; exists {
		return client, true
	}

	return nil, false
}

// RecordRequest 记录请求统计
func (lb *LoadBalancer) RecordRequest(addr string, responseTime time.Duration, success bool) {
	lb.mu.RLock()
	stats, exists := lb.nodeStats[addr]
	lb.mu.RUnlock()

	if !exists {
		return
	}

	// 原子更新统计信息
	atomic.AddInt64(&stats.RequestCount, 1)
	if !success {
		atomic.AddInt64(&stats.ErrorCount, 1)
	}

	// 更新平均响应时间
	oldTime := atomic.LoadInt64(&stats.ResponseTime)
	newTime := int64(responseTime.Nanoseconds())
	avgTime := (oldTime + newTime) / 2
	atomic.StoreInt64(&stats.ResponseTime, avgTime)

	stats.LastUpdate = time.Now()
}

// getCandidateNodes 获取候选节点
func (lb *LoadBalancer) getCandidateNodes(key string, count int) []string {
	var candidates []string

	// 从一致性哈希起始点开始获取多个候选
	startAddr := lb.hashRing.Get(key)
	if startAddr == "" {
		return candidates
	}

	candidates = append(candidates, startAddr)

	// 获取环上的其他节点作为候选
	allNodes := lb.hashRing.GetNodes()
	for _, node := range allNodes {
		if node != startAddr && len(candidates) < count {
			candidates = append(candidates, node)
		}
	}

	return candidates
}

// selectByWeight 根据权重选择节点
func (lb *LoadBalancer) selectByWeight(candidates []string) string {
	if len(candidates) == 0 {
		return ""
	}

	if len(candidates) == 1 {
		return candidates[0]
	}

	bestAddr := candidates[0]
	bestScore := lb.calculateNodeScore(bestAddr)

	for _, addr := range candidates[1:] {
		score := lb.calculateNodeScore(addr)
		if score > bestScore {
			bestScore = score
			bestAddr = addr
		}
	}

	return bestAddr
}

// calculateNodeScore 计算节点评分
func (lb *LoadBalancer) calculateNodeScore(addr string) float64 {
	stats, exists := lb.nodeStats[addr]
	if !exists {
		return 0.0
	}

	weight := stats.Weight
	requestCount := atomic.LoadInt64(&stats.RequestCount)
	errorCount := atomic.LoadInt64(&stats.ErrorCount)
	responseTime := atomic.LoadInt64(&stats.ResponseTime)

	// 计算错误率
	errorRate := 0.0
	if requestCount > 0 {
		errorRate = float64(errorCount) / float64(requestCount)
	}

	// 计算响应时间分数 (响应时间越短分数越高)
	responseScore := 1.0
	if responseTime > 0 {
		responseScore = 1.0 / (1.0 + float64(responseTime)/float64(time.Millisecond))
	}

	// 综合评分：权重 * (1 - 错误率) * 响应时间分数
	score := weight * (1.0 - errorRate) * responseScore

	return math.Max(0, score)
}

// balanceLoop 负载均衡循环
func (lb *LoadBalancer) balanceLoop() {
	ticker := time.NewTicker(lb.config.BalanceInterval)
	defer ticker.Stop()

	for range ticker.C {
		lb.rebalanceWeights()
	}
}

// rebalanceWeights 重新平衡权重
func (lb *LoadBalancer) rebalanceWeights() {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	now := time.Now()
	if now.Sub(lb.lastBalance) < lb.config.BalanceInterval {
		return
	}

	lb.lastBalance = now

	for addr, stats := range lb.nodeStats {
		requestCount := atomic.LoadInt64(&stats.RequestCount)
		errorCount := atomic.LoadInt64(&stats.ErrorCount)

		if requestCount == 0 {
			continue // 没有请求数据，保持当前权重
		}

		// 计算错误率
		errorRate := float64(errorCount) / float64(requestCount)

		// 根据错误率调整权重
		if errorRate > lb.config.ErrorThreshold {
			// 错误率高，降低权重
			newWeight := stats.Weight * (1 - lb.config.WeightAdjustFactor)
			stats.Weight = math.Max(lb.config.MinWeight, newWeight)

			logrus.Warnf("LoadBalancer: Reduced weight for node %s due to high error rate %.2f, new weight: %.2f",
				addr, errorRate, stats.Weight)
		} else {
			// 错误率低，逐步恢复权重
			newWeight := stats.Weight * (1 + lb.config.WeightAdjustFactor*0.5)
			stats.Weight = math.Min(lb.config.MaxWeight, newWeight)
		}

		// 重置计数器
		atomic.StoreInt64(&stats.RequestCount, 0)
		atomic.StoreInt64(&stats.ErrorCount, 0)
	}
}

// GetNodeStats 获取节点统计信息
func (lb *LoadBalancer) GetNodeStats() map[string]*NodeStats {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	stats := make(map[string]*NodeStats)
	for addr, stat := range lb.nodeStats {
		stats[addr] = &NodeStats{
			RequestCount: atomic.LoadInt64(&stat.RequestCount),
			ErrorCount:   atomic.LoadInt64(&stat.ErrorCount),
			ResponseTime: atomic.LoadInt64(&stat.ResponseTime),
			Weight:       stat.Weight,
			LastUpdate:   stat.LastUpdate,
		}
	}

	return stats
}

// Close 关闭负载均衡器
func (lb *LoadBalancer) Close() error {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	for addr, client := range lb.clients {
		if err := client.Close(); err != nil {
			logrus.Errorf("Failed to close client for %s: %v", addr, err)
		}
	}

	lb.clients = make(map[string]Peer)
	lb.nodeStats = make(map[string]*NodeStats)

	return nil
}
