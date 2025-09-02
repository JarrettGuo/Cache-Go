# Cache

一个高性能的分布式缓存系统，基于 Go 语言开发。

## 核心特性

### 1. 分布式架构
- 基于 etcd 的服务注册与发现
- 一致性哈希实现数据分片
- 可选的应用层负载均衡
- 节点自动发现和同步
- 支持动态扩缩容

### 2. 缓存功能
- 支持 LRU 和 LRU2 缓存策略
- 可配置过期时间
- 支持批量操作
- 防止缓存击穿（SingleFlight 机制）
- 支持按组划分缓存空间

### 3. 高性能设计
- 并发安全
- 异步数据同步
- 多级缓存架构
- gRPC 通信
- TLS 安全连接支持

### 4. 监控与运维
- 详细的统计信息
- 健康检查支持
- 负载均衡统计
- 可观测性设计

## 快速开始

### 1. 安装
```bash
go get github.com/JarrettGuo/Cache-Go
```

### 2. 启动 etcd
使用提供的 docker-compose 文件启动 etcd：

```bash
docker-compose up -d etcd
```

或者手动启动：
```bash
docker run -d --name etcd \
  -p 2379:2379 -p 2380:2380 \
  quay.io/coreos/etcd:v3.5.0 \
  etcd --advertise-client-urls http://0.0.0.0:2379 \
  --listen-client-urls http://0.0.0.0:2379 \
  --initial-advertise-peer-urls http://0.0.0.0:2380 \
  --listen-peer-urls http://0.0.0.0:2380 \
  --initial-cluster etcd=http://0.0.0.0:2380 \
  --initial-cluster-state new
```

### 3. 运行实例

#### 基础示例
详情见测试 demo：[example/test.go](example/test.go)

#### TLS 安全示例
支持 TLS 安全连接：[example/tls_example.go](example/tls_example.go)

### 4. 多节点部署
```bash
# 启动节点 A
go run example/test.go -port 8001 -node A

# 启动节点 B
go run example/test.go -port 8002 -node B

# 启动节点 C
go run example/test.go -port 8003 -node C
```

### 5. 高级配置

#### 启用负载均衡
```go
lbConfig := &cache.LoadBalancerConfig{
    EnableWeightedRouting: true,
    BalanceInterval:       30 * time.Second,
    ErrorThreshold:        0.1,
}

picker, err := cache.NewClientPicker(addr, 
    cache.WithLoadBalancer(lbConfig))
```

#### TLS 配置
```bash
# 生成自签名证书（仅用于测试）
openssl req -x509 -newkey rsa:4096 -keyout key.pem -out cert.pem -days 365 -nodes

# 启动带 TLS 的服务器
go run example/tls_example.go -port 8001 -tls -cert cert.pem -key key.pem
```

## 配置说明

### 服务器配置
```go
type ServerOptions struct {
    EtcdEndpoints []string      // etcd 端点
    DialTimeout   time.Duration // 连接超时
    MaxMsgSize    int          // 最大消息大小
    EnableTLS     bool          // 是否启用TLS
    TLSConfig     *TLSConfig    // TLS配置
}
```

### 缓存组配置
```go
group := cache.NewGroup("users", 2<<20, getter,
    cache.WithExpiration(time.Hour),    // 设置过期时间
    cache.WithCacheOptions(cacheOpts),  // 自定义缓存选项
)
```

### 负载均衡配置
```go
type LoadBalancerConfig struct {
    EnableWeightedRouting bool          // 是否启用权重路由
    BalanceInterval       time.Duration // 负载均衡间隔
    ErrorThreshold        float64       // 错误率阈值
    WeightAdjustFactor    float64       // 权重调整因子
    MinWeight             float64       // 最小权重
    MaxWeight             float64       // 最大权重
}
```

## 使用示例

### 1. 基础操作
```go
// 设置缓存
err := group.Set(ctx, "key", []byte("value"))

// 获取缓存
value, err := group.Get(ctx, "key")

// 删除缓存
err := group.Delete(ctx, "key")
```

### 2. 高级功能
```go
// 创建带过期时间的缓存组
group := cache.NewGroup("session", 1<<30, getter,
    cache.WithExpiration(30*time.Minute),
)

// 获取统计信息
stats := group.Stats()
fmt.Printf("缓存命中率: %.2f%%", stats["hit_rate"].(float64)*100)

// 负载均衡统计
if lbStats := picker.GetLoadBalancerStats(); lbStats != nil {
    for node, stat := range lbStats {
        fmt.Printf("节点 %s: 权重=%.2f, 请求数=%d\n", 
            node, stat.Weight, stat.RequestCount)
    }
}
```

## 架构特点

### 一致性哈希
- 使用静态虚拟节点配置，确保所有节点哈希环一致
- 支持自定义哈希函数和虚拟节点数量
- 提供完整的单元测试验证一致性

### 负载均衡（可选）
- 应用层负载均衡，基于错误率和响应时间
- 动态权重调整
- 支持多候选节点选择

### 缓存策略
- **LRU**: 基于标准库 container/list 的传统 LRU
- **LRU2**: 高性能两级 LRU 实现，支持多桶分片

## 性能优化

1. **多级缓存**: LRU2 提供一级和二级缓存
2. **分桶设计**: 减少锁竞争，提高并发性能
3. **一致性哈希**: 最小化数据重新分布
4. **SingleFlight**: 防止缓存击穿
5. **异步同步**: 非阻塞的节点间数据同步
6. **连接池**: 复用 gRPC 连接

## 监控指标

系统提供丰富的监控指标：

- 缓存命中率
- 请求响应时间
- 节点负载分布
- 错误率统计
- 内存使用情况

## 注意事项

1. **etcd 可用性**: 确保 etcd 集群稳定运行
2. **网络配置**: 节点间需要网络互通
3. **时间同步**: 各节点时间需要同步（用于过期时间）
4. **资源规划**: 合理配置缓存容量和过期时间
5. **TLS 证书**: 生产环境建议使用 CA 签署的证书

## 故障排除

### 常见问题
- **节点发现失败**: 检查 etcd 连接和网络配置
- **数据不一致**: 验证一致性哈希配置是否相同
- **性能问题**: 调整缓存分桶数量和容量
- **内存使用过高**: 检查过期时间设置和数据大小

## 贡献指南

欢迎提交 Issue 和 Pull Request。

### 开发环境
```bash
# 运行测试
go test ./...

# 运行一致性哈希测试
go test ./consistenthash -v

# 运行存储层测试
go test ./store -v
```

## 许可证

MIT License
