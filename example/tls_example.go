package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	cache "github.com/JarrettGuo/Cache-Go"
)

func main() {
	// 命令行参数
	port := flag.Int("port", 8001, "服务端口")
	certFile := flag.String("cert", "", "TLS证书文件路径")
	keyFile := flag.String("key", "", "TLS密钥文件路径")
	enableTLS := flag.Bool("tls", false, "是否启用TLS")
	flag.Parse()

	addr := fmt.Sprintf(":%d", *port)

	// 服务器选项
	var serverOpts []cache.ServerOption
	serverOpts = append(serverOpts,
		cache.WithEtcdEndpoints([]string{"localhost:2379"}),
		cache.WithDialTimeout(5*time.Second),
	)

	// 如果启用TLS，添加TLS配置
	if *enableTLS {
		if *certFile == "" || *keyFile == "" {
			log.Fatal("启用TLS时必须提供证书文件和密钥文件")
		}
		serverOpts = append(serverOpts, cache.WithTLS(*certFile, *keyFile))
		log.Printf("TLS已启用，证书文件: %s, 密钥文件: %s", *certFile, *keyFile)
	}

	// 创建服务器
	server, err := cache.NewServer(addr, "kama-cache", serverOpts...)
	if err != nil {
		log.Fatal("创建服务器失败:", err)
	}

	// 创建缓存组
	group := cache.NewGroup("secure-test", 2<<20, cache.GetterFunc(
		func(ctx context.Context, key string) ([]byte, error) {
			return []byte("安全数据: " + key), nil
		}),
	)

	// 创建客户端选择器 (如果需要TLS，客户端也需要相应配置)
	picker, err := cache.NewClientPicker(addr)
	if err != nil {
		log.Fatal("创建客户端选择器失败:", err)
	}

	// 注册节点选择器
	group.RegisterPeers(picker)

	log.Printf("启动安全缓存服务器在 %s", addr)
	if err := server.Start(); err != nil {
		log.Fatal("启动服务器失败:", err)
	}
}

/*
使用方法:

1. 生成自签名证书（仅用于测试）:
   openssl req -x509 -newkey rsa:4096 -keyout key.pem -out cert.pem -days 365 -nodes

2. 启动不带TLS的服务器:
   go run examples/tls_example.go -port 8001

3. 启动带TLS的服务器:
   go run examples/tls_example.go -port 8001 -tls -cert cert.pem -key key.pem

注意事项:
- 在生产环境中，请使用由可信CA签署的证书
- 客户端连接TLS服务器时也需要相应的TLS配置
- 确保证书文件和密钥文件的权限设置正确
*/
