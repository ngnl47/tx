// Package server 提供 L3 进程装配与统一的 L4 服务声明。
//
// Project.CMods 登记项目可用的模组定义，Build 只预检清单。
// 选中服务通过 Spec.Requires 声明直接依赖。整批预检通过后按图启动，Init 前注入 CMods。
// 存储、事务、任务与 Cluster 按实例创建。现行发现身份、发号和 RPC 监听由进程协调。
package server
