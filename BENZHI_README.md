# indexmesh

indexmesh 是一个自建搜索引擎索引服务，负责文档摄取、分词与词项字典、倒排索引段
写入、段表可见性、多段查询合并、段合并、删除墓碑与快照恢复，并提供一个确定性的
命令行演示入口。

## 构建

amd64 / arm64 构建命令：

```bash
./build_benzhi_docker.sh indexmesh linux/amd64
./build_benzhi_docker.sh indexmesh linux/arm64
```

## 运行

```bash
go run ./cmd/indexmesh -data /tmp/index-data
```

## 容器内验证

```bash
go build -mod=vendor ./...
go test -mod=vendor ./...
go vet -mod=vendor ./...
go run ./cmd/indexmesh -data /tmp/index-data
```

## 功能

- 文档批量摄取（含取消语义）与内容指纹
- 分词与版本化词项字典（热更新不重排词项编号）
- 倒排索引段：写入、密封、引用计数与延迟回收
- 段表发布与可见视图（新代际优先）
- 多段查询合并与删除墓碑过滤
- 段合并（两阶段写入，保留在途写入）与快照恢复
