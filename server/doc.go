// Package server 提供 L3 进程装配与统一的 L4 服务声明。
//
// 各服务声明直接需要的 CMod，进程清单登记并选择服务。共享能力按依赖图
// 创建一次；CModNode 按服务分别创建。服务通过 Context 借用执行入口，
// 生命周期由进程统一管理。
package server
