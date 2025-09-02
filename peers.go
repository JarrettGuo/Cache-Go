package cache

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/JarrettGuo/Cache-Go/consistenthash"
	"github.com/JarrettGuo/Cache-Go/registry"
	"github.com/sirupsen/logrus"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const defaultSvcName = "cache"

// PeerPicker 定义了peer选择器的接口
type PeerPicker interface {
	PickPeer(key string) (peer Peer, ok bool, self bool)
	Close() error
}

// Peer 定义了缓存节点的接口
type Peer interface {
	Get(group string, key string) ([]byte, error)
	Set(ctx context.Context, group string, key string, value []byte) error
	Delete(group string, key string) (bool, error)
	Close() error
}

// ClientPicker 实现了PeerPicker接口
type ClientPicker struct {
	selfAddr        string
	svcName         string
	mu              sync.RWMutex
	consHash        *consistenthash.Map
	clients         map[string]*Client
	etcdCli         *clientv3.Client
	ctx             context.Context
	cancel          context.CancelFunc
	useLoadBalancer bool
	loadBalancer    *LoadBalancer
}

// PickerOption 定义配置选项
type PickerOption func(*ClientPicker)

// WithServiceName 设置服务名称
func WithServiceName(name string) PickerOption {
	return func(p *ClientPicker) {
		p.svcName = name
	}
}

// WithLoadBalancer 启用负载均衡器
func WithLoadBalancer(config *LoadBalancerConfig) PickerOption {
	return func(p *ClientPicker) {
		p.useLoadBalancer = true
		p.loadBalancer = NewLoadBalancer(config)
	}
}

// PrintPeers 打印当前已发现的节点（仅用于调试）
func (p *ClientPicker) PrintPeers() {
	p.mu.RLock()
	defer p.mu.RUnlock()

	log.Printf("当前已发现的节点:")
	for addr := range p.clients {
		log.Printf("- %s", addr)
	}
}

// NewClientPicker 创建新的ClientPicker实例
func NewClientPicker(addr string, opts ...PickerOption) (*ClientPicker, error) {
	ctx, cancel := context.WithCancel(context.Background())
	picker := &ClientPicker{
		selfAddr:        addr,
		svcName:         defaultSvcName,
		clients:         make(map[string]*Client),
		consHash:        consistenthash.New(),
		ctx:             ctx,
		cancel:          cancel,
		useLoadBalancer: false,
		loadBalancer:    nil,
	}

	for _, opt := range opts {
		opt(picker)
	}

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   registry.DefaultConfig.Endpoints,
		DialTimeout: registry.DefaultConfig.DialTimeout,
	})
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to create etcd client: %v", err)
	}
	picker.etcdCli = cli

	// 启动服务发现
	if err := picker.startServiceDiscovery(); err != nil {
		cancel()
		cli.Close()
		return nil, err
	}

	return picker, nil
}

// startServiceDiscovery 启动服务发现
func (p *ClientPicker) startServiceDiscovery() error {
	// 先进行全量更新
	if err := p.fetchAllServices(); err != nil {
		return err
	}

	// 启动增量更新
	go p.watchServiceChanges()
	return nil
}

// watchServiceChanges 监听服务实例变化
func (p *ClientPicker) watchServiceChanges() {
	watcher := clientv3.NewWatcher(p.etcdCli)
	watchChan := watcher.Watch(p.ctx, "/services/"+p.svcName, clientv3.WithPrefix())

	for {
		select {
		case <-p.ctx.Done():
			watcher.Close()
			return
		case resp := <-watchChan:
			p.handleWatchEvents(resp.Events)
		}
	}
}

// handleWatchEvents 处理监听到的事件
func (p *ClientPicker) handleWatchEvents(events []*clientv3.Event) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, event := range events {
		addr := string(event.Kv.Value)
		if addr == p.selfAddr {
			continue
		}

		switch event.Type {
		case clientv3.EventTypePut:
			if _, exists := p.clients[addr]; !exists {
				p.set(addr)
				logrus.Infof("New service discovered at %s", addr)
			}
		case clientv3.EventTypeDelete:
			if client, exists := p.clients[addr]; exists {
				client.Close()
				p.remove(addr)
				logrus.Infof("Service removed at %s", addr)
			}
		}
	}
}

// fetchAllServices 获取所有服务实例
func (p *ClientPicker) fetchAllServices() error {
	ctx, cancel := context.WithTimeout(p.ctx, 3*time.Second)
	defer cancel()

	resp, err := p.etcdCli.Get(ctx, "/services/"+p.svcName, clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("failed to get all services: %v", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	for _, kv := range resp.Kvs {
		addr := string(kv.Value)
		if addr != "" && addr != p.selfAddr {
			p.set(addr)
			logrus.Infof("Discovered service at %s", addr)
		}
	}
	return nil
}

// set 添加服务实例
func (p *ClientPicker) set(addr string) {
	if client, err := NewClient(addr, p.svcName, p.etcdCli); err == nil {
		// 添加到一致性哈希
		if err := p.consHash.Add(addr); err != nil {
			logrus.Errorf("Failed to add node to hash ring: %v", err)
			client.Close()
			return
		}

		p.clients[addr] = client

		// 如果启用负载均衡器，也添加到负载均衡器
		if p.useLoadBalancer && p.loadBalancer != nil {
			if err := p.loadBalancer.AddNode(addr, client); err != nil {
				logrus.Errorf("Failed to add node to load balancer: %v", err)
			}
		}

		logrus.Infof("Successfully created client for %s", addr)
	} else {
		logrus.Errorf("Failed to create client for %s: %v", addr, err)
	}
}

// remove 移除服务实例
func (p *ClientPicker) remove(addr string) {
	if err := p.consHash.Remove(addr); err != nil {
		logrus.Errorf("Failed to remove node from hash ring: %v", err)
	}

	// 如果启用负载均衡器，也从负载均衡器移除
	if p.useLoadBalancer && p.loadBalancer != nil {
		if err := p.loadBalancer.RemoveNode(addr); err != nil {
			logrus.Errorf("Failed to remove node from load balancer: %v", err)
		}
	}

	delete(p.clients, addr)
}

// PickPeer 选择peer节点
func (p *ClientPicker) PickPeer(key string) (Peer, bool, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	// 如果启用负载均衡器
	if p.useLoadBalancer && p.loadBalancer != nil {
		if client, ok := p.loadBalancer.SelectNode(key); ok {
			// 检查是否是自己
			for addr, c := range p.clients {
				if c == client {
					return client, true, addr == p.selfAddr
				}
			}
		}
		return nil, false, false
	}

	// 标准一致性哈希
	if addr := p.consHash.Get(key); addr != "" {
		if client, ok := p.clients[addr]; ok {
			return client, true, addr == p.selfAddr
		}
	}
	return nil, false, false
}

// Close 关闭所有资源
func (p *ClientPicker) Close() error {
	p.cancel()
	p.mu.Lock()
	defer p.mu.Unlock()

	var errs []error

	// 关闭负载均衡器
	if p.useLoadBalancer && p.loadBalancer != nil {
		if err := p.loadBalancer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close load balancer: %v", err))
		}
	}

	// 关闭客户端连接
	for addr, client := range p.clients {
		if err := client.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close client %s: %v", addr, err))
		}
	}

	if err := p.etcdCli.Close(); err != nil {
		errs = append(errs, fmt.Errorf("failed to close etcd client: %v", err))
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors while closing: %v", errs)
	}
	return nil
}

// GetLoadBalancerStats 获取负载均衡统计信息（如果启用）
func (p *ClientPicker) GetLoadBalancerStats() map[string]*NodeStats {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.useLoadBalancer && p.loadBalancer != nil {
		return p.loadBalancer.GetNodeStats()
	}
	return nil
}

// RecordRequest 记录请求统计（用于负载均衡）
func (p *ClientPicker) RecordRequest(addr string, responseTime time.Duration, success bool) {
	if p.useLoadBalancer && p.loadBalancer != nil {
		p.loadBalancer.RecordRequest(addr, responseTime, success)
	}
}

// parseAddrFromKey 从etcd key中解析地址
func parseAddrFromKey(key, svcName string) string {
	prefix := fmt.Sprintf("/services/%s/", svcName)
	if strings.HasPrefix(key, prefix) {
		return strings.TrimPrefix(key, prefix)
	}
	return ""
}
