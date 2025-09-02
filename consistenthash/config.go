package consistenthash

import "hash/crc32"

// Config 一致性哈希配置
type Config struct {
	// 每个真实节点对应的虚拟节点数
	DefaultReplicas int
	// 哈希函数
	HashFunc func(data []byte) uint32
}

// DefaultConfig 默认配置
var DefaultConfig = &Config{
	DefaultReplicas: 50, // 固定虚拟节点数，确保所有节点一致
	HashFunc:        crc32.ChecksumIEEE,
}

// NewConfig 创建新的配置
func NewConfig(replicas int, hashFunc func(data []byte) uint32) *Config {
	if replicas <= 0 {
		replicas = DefaultConfig.DefaultReplicas
	}
	if hashFunc == nil {
		hashFunc = DefaultConfig.HashFunc
	}

	return &Config{
		DefaultReplicas: replicas,
		HashFunc:        hashFunc,
	}
}
